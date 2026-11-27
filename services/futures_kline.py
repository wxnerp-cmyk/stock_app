# -*- coding: utf-8 -*-
"""
期货K线模块

功能:
- 期货品种列表(复用短线量化的品种目录)
- K线详情页: ECharts 蜡烛图 + MA线 + 成交量副图 + 周期切换(1分~月)
- K线 JSON 接口: 返回 OHLCV + MA5/10/20/60 + 实时报价
- 自定义算法下拉(预留位), 后续接入 底背离/顶背离/支撑压力位

数据: 全部来自天勤 TqSdk (经 stock_app 的 AccountSlot 单一连接, 不新建连接)
"""
import os
import time
import html
import json
import traceback
import threading
from datetime import datetime, timedelta

import pandas as pd
import numpy as np
from flask import request, jsonify, send_from_directory, make_response
from services import futures_db
from services import option_rate  # 2026-11-02: 监控合约列 IVP(隐波百分位), 读其 _RATE_CACHE 实时 IV
from services import short_term_quant  # 复用期货品种列表
from services import indicators  # 技术指标库 (MA/MACD/BOLL/RSI/KDJ/ATR/CCI/OBV/VR/VROC/WVAD/PVT/AD/量比/持仓量)
from services import ta_patterns  # 形态识别 (支撑/压力位, 顶/底背离)
from services import scan_engine  # 全市场扫描引擎
from services import scan_history_db  # 扫描信号历史入库/查询
from services import scan_template_db  # 用户保存的扫描模板
from services import scan_schedule_db  # 定时爬取任务

try:
    from services.opt_special_pages import _OPT_SPECIAL_STYLE
except Exception:
    _OPT_SPECIAL_STYLE = ''

_SLOTS = None
_DEFAULT_KEY = None
_GET_SLOT = None  # 请求感知的账号解析器（来自 main.py 的 _resolve_slot）


_LAST_SLOT = None  # 后台线程回落用的"最近一次请求解析到的账号 Slot"(见 _get_slot)
_MONITOR_SLOT = None  # 2026-09-28 隔离: 监控/补扫专用账户(role='monitor')的 Slot, 与技术分析账户物理隔离

# 2026-09-24 问题④: 自动监控的账号要与"当前对接账号"解耦 —— 库里(tq_accounts)只要还有
# 未到期的有效账号, 后台就自动挑一个开槽取数入库(数据入全局库, 所有用户可见);
# 系统里一个有效账号都没有 -> no_valid_account 闸门, 不给看监控数据。
_MAKE_SLOT = None  # main.get_slot(user, pwd) 注入, 第⑤级自动挑号开槽用
_AUTO_SLOT = {     # 自动挑号的节流/冷却状态
    "tried_at": 0.0,        # 全局节流: 距上次尝试挑号的时刻(60s 内不重试)
    "failed": {},           # tq_user -> 冷却截止时刻(单账号失败冷却 10min)
    "last_ok_user": None,
}
# 🔴 [2026-10-20 20:45] monitor 槽冷启动等待时长(见 _get_auto_slot 路径②注释):
#   天勤会话由专属线程异步连接, 启动头几分钟普遍偏慢; 原来只等 8s, 一上线失败就把
#   账户标 10min 冷却 -> 每次重启固定空转 10 分钟。冷启动等 30s / 稳态 8s。
SLOT_ONLINE_WAIT_FIRST = float(os.environ.get("SLOT_ONLINE_WAIT_FIRST", "30") or 30)
SLOT_ONLINE_WAIT = float(os.environ.get("SLOT_ONLINE_WAIT", "8") or 8)
_APP_BOOT_TS = time.time()      # 进程启动时刻(冷启动判定: 5min 内)
_BACKFILL_LOCK = threading.Lock()
_BACKFILL = {      # 今日补扫的幂等状态(每交易日最多主动补扫一次)
    "checked_at": 0.0,      # 库查询节流(60s)
    "date": None,           # 正在补扫的交易日
    "running": False,
    "started_at": 0.0,
    "done_date": None,      # 已完成补扫(或确认无需补)的交易日
    "error": "",
    "progress": "",
}
_ACCT_CHECK_LOCK = threading.Lock()
_ACCT_CHECK = {"at": 0.0, "val": False}   # "库中是否存在有效账号"的 60s 缓存
# 2026-09-24 16:55 用户需求: 实时优先, 补扫用独立会话慢慢拉 ——
# 周期顺序日线/小时线在前(进页面先看到今日最关键的信号), 周/月/季垫后;
# 周期之间歇 _BACKFILL_PERIOD_GAP 秒, 不抢账号的行情推送带宽。
_BACKFILL_PERIOD_GAP = 3   # 2026-10-19 提速: 周期间歇 10->3s(独立会话, 不抢实时带宽)
_BACKFILL_PERIOD_ORDER = ["day", "60m", "30m", "15m", "5m", "1m", "week", "month", "quarter"]

# 2026-09-24 17:15 需求人: 「今天中午如果开启的服务, 早上的数据就不用管了, 只要下午的」
# —— 补扫窗口下界 = 本进程(服务)启动时刻, 不再回溯交易日起点(昨夜盘/今晨)。
_BOOT_AT = time.time()   # 模块加载时刻 = 服务启动时刻(epoch 秒)
# 2026-09-24 19:1x 实锤: 安装启动后立刻开技术分析页, startup 预热(30 对象) + 补扫独立会话
# 同时抢天勤免费账号(限流) -> 页面 api/data 30s 超时, 整页"no quote data"(用户 19:11 报障)。
# 补扫延迟 _BACKFILL_DELAY_SEC 秒再启动, 让预热先独占天勤把页面数据建起来。
_BACKFILL_DELAY_SEC = 180
# 2026-10-15 修复: 实时监控摄入活跃(覆盖率表最近刷新)的判定窗口(秒)。交易时段内若
# 覆盖率表在此时长内被刷新过, 认为实时链路活着 -> 不触发补扫(避免误判"日盘无落库")。
_BACKFILL_INGEST_ALIVE_SEC = 900

# ---- 技术分析页优先(2026-09-24 19:1x 用户需求: 「访问技术分析的时候, 优先技术分析调用天勤」) ----
# 页面 api/data 每拍调 mark_tech_active() 打活跃标; 后台补扫(每标的间)与监控新起(每拍)看到
# 活跃标就让路: 补扫拉长间隔、监控暂不新建周期订阅 —— 页面预热/取数独占天勤会话带宽。
_TECH_ACTIVE_UNTIL = 0.0    # 活跃截止(epoch 秒)
_TECH_ACTIVE_WINDOW = 12.0  # 活跃窗宽(页面最快 0.5s 一拍, 12s 覆盖漏拍)
_TECH_YIELD_SLEEP = 10.0    # 让路间隔: 页面活跃期间补扫每标的间多等 10s(慢速不饿死)


def mark_tech_active():
    """技术分析页请求入口打活跃标(每次调用续 12s 窗口)。"""
    global _TECH_ACTIVE_UNTIL
    _TECH_ACTIVE_UNTIL = time.time() + _TECH_ACTIVE_WINDOW


def tech_active():
    """技术分析页当前是否活跃(近 _TECH_ACTIVE_WINDOW 秒内有请求)。"""
    return time.time() < _TECH_ACTIVE_UNTIL


def _tech_yield():
    """补扫标的级让路点: 页面活跃时等待 _TECH_YIELD_SLEEP 秒再继续(慢速推进, 不饿死)。"""
    if tech_active():
        time.sleep(_TECH_YIELD_SLEEP)


def _get_slot():
    """解析当前应选用的账户 Slot。

    关键修正(2026-09-24, 同 future_monitor._slot 修法): _auto_tick 是后台线程,
    没有 Flask 请求上下文 -> _GET_SLOT()(_resolve_slot 请求感知)返回 None;
    而旧回落只认 _DEFAULT_KEY(2026-09-08 改版后"不再回落默认账户"基本为 None)
    -> 自动监控永远停在"等待有效天勤账户", 行情订阅 0、信号 0。
    回落顺序: ① 请求上下文解析 -> ② 最近一次请求缓存的 Slot
    -> ③ 全局任意一个 ONLINE 的 Slot -> ④ 默认键。
    ②/③ 保证"用户打开过页面(任一接口被网关注入账号调过)"后, 后台线程也能接管监控。
    """
    global _LAST_SLOT
    s = None
    if _GET_SLOT is not None:
        try:
            s = _GET_SLOT()
        except Exception:
            s = None
    if s is None:
        s = _LAST_SLOT
    if s is None and _SLOTS:
        for _sl in _SLOTS.values():
            if getattr(_sl, "status", "") == "online":
                s = _sl
                break
    if s is None and _SLOTS and _DEFAULT_KEY:
        s = _SLOTS.get(_DEFAULT_KEY)
    if s is not None:
        _LAST_SLOT = s
    return s


def _pick_valid_tq_accounts(role=None):
    """从 tq_accounts 挑出【有效】账号(启用且未到期), 解密后返回 [(user, pwd_plain), ...]。

    口径与用户需求一致: 「监控是直接取的有权限的账号去取...如果用户有未到期的天勤账号,
    无论是否是当前对接的账号, 都可以看到这些数据」。expiry 为 NULL 视为有效(尚未探测, 不误伤)。
    2026-09-28 隔离: role='monitor' 时只挑监控专用账户(与技术分析账户分两条独立连接);
    role=None 挑全部有效账户(兜底用)。
    """
    try:
        from services import futures_db, stock_kline
        conn = futures_db.get_connection()
        try:
            cur = conn.cursor()
            if role:
                cur.execute(
                    "SELECT tq_username, tq_password FROM tq_accounts "
                    "WHERE status=1 AND (expiry IS NULL OR expiry > NOW()) "
                    "AND role=%s ORDER BY id", (role,))
            else:
                cur.execute(
                    "SELECT tq_username, tq_password FROM tq_accounts "
                    "WHERE status=1 AND (expiry IS NULL OR expiry > NOW()) ORDER BY id")
            rows = cur.fetchall() or []
        finally:
            conn.close()
    except Exception as e:
        print(f"[自动挑号] 读 tq_accounts 失败: {e}")
        return []
    out = []
    for row in rows:
        user, cipher = row[0], (row[1] if len(row) > 1 else None)
        if not user:
            continue
        try:
            pwd = stock_kline._decrypt_tq(cipher) or ""
        except Exception:
            pwd = ""
        if pwd:
            out.append((str(user), str(pwd)))
    return out


def _pick_role_tq_account(role, exclude_user=None):
    """返回某个角色下第一个能解密的【有效】账号 (user, pwd_plain); 无则 None。"""
    try:
        from services import futures_db, stock_kline
        conn = futures_db.get_connection()
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT tq_username, tq_password FROM tq_accounts "
                "WHERE status=1 AND (expiry IS NULL OR expiry > NOW()) "
                "AND role=%s ORDER BY id", (role,))
            rows = cur.fetchall() or []
        finally:
            conn.close()
        for user, cipher in rows:
            if not user or (exclude_user and user == exclude_user):
                continue
            try:
                pwd = stock_kline._decrypt_tq(cipher) or ""
            except Exception:
                pwd = ""
            if pwd:
                return (str(user), str(pwd))
    except Exception as e:
        print(f"[角色选账号] 读 tq_accounts 失败: {e}")
    return None


def _ensure_account_roles():
    """2026-09-28 隔离(幂等, 启动期跑一次): 自动给账户指派 role。

    - 幂等加列: tq_accounts 增加 role 列(默认 'shared');
    - 自动指派: 若库里还没有任何 'monitor' 账户, 把【首个免费账户】设为 'monitor',
      其余有效账户设为 'primary'(技术分析/主连接用)。
      这样监控走免费账户独立连接, 技术分析走专业版账户, 物理隔离、互不抢占。
    - 可用环境变量 MONITOR_ACCT_USER 强制指定监控账户(覆盖自动指派)。
    """
    import os as _os
    env_mon = (_os.environ.get("MONITOR_ACCT_USER") or "").strip()
    try:
        from services import futures_db
        conn = futures_db.get_connection()
        try:
            cur = conn.cursor()
            # 1) 幂等加列
            try:
                cur.execute(
                    "ALTER TABLE tq_accounts ADD COLUMN role VARCHAR(16) "
                    "NOT NULL DEFAULT 'shared'")
                conn.commit()
                print("[角色] 已为 tq_accounts 增加 role 列")
            except Exception as _e:
                # 1060=列已存在, 其它也忽略(列可能已存在)
                conn.rollback()
            # 2) 若已存在 monitor 指派, 直接用(除非 env 强制覆盖)
            cur.execute("SELECT COUNT(*) FROM tq_accounts WHERE role='monitor'")
            _r = cur.fetchone()
            has_mon = bool(_r and _r[0])
            if env_mon:
                cur.execute("UPDATE tq_accounts SET role='monitor' WHERE tq_username=%s", (env_mon,))
                cur.execute(
                    "UPDATE tq_accounts SET role='primary' "
                    "WHERE role='shared' AND tq_username<>%s AND status=1", (env_mon,))
                conn.commit()
                print(f"[角色] 监控账户已指定为环境变量 MONITOR_ACCT_USER={env_mon}")
                return
            if has_mon:
                return
            # 3) 自动指派: 首个免费账户 -> monitor, 其余 -> primary
            cur.execute(
                "SELECT tq_username FROM tq_accounts "
                "WHERE status=1 AND (expiry IS NULL OR expiry > NOW()) "
                "AND product_type='free' AND role='shared' ORDER BY id")
            free = cur.fetchone()
            if free:
                mon = free[0]
                cur.execute("UPDATE tq_accounts SET role='monitor' WHERE tq_username=%s", (mon,))
                cur.execute(
                    "UPDATE tq_accounts SET role='primary' "
                    "WHERE role='shared' AND tq_username<>%s AND status=1", (mon,))
                conn.commit()
                print(f"[角色] 自动指派: 监控={mon}(免费账户, 独立连接); 其余有效账户=primary(技术分析)")
            else:
                # 没有免费账户时, 把首个有效账户(非 trial 优先)设为 monitor, 其余 primary
                cur.execute(
                    "SELECT tq_username FROM tq_accounts "
                    "WHERE status=1 AND (expiry IS NULL OR expiry > NOW()) "
                    "AND role='shared' ORDER BY id")
                any_ = cur.fetchone()
                if any_:
                    mon = any_[0]
                    cur.execute("UPDATE tq_accounts SET role='monitor' WHERE tq_username=%s", (mon,))
                    cur.execute(
                        "UPDATE tq_accounts SET role='primary' "
                        "WHERE role='shared' AND tq_username<>%s AND status=1", (mon,))
                    conn.commit()
                    print(f"[角色] 无免费账户, 默认把 {mon} 设为监控专用(monitor)")
        finally:
            conn.close()
    except Exception as e:
        print(f"[角色] 自动指派失败(可忽略, 监控将回退任意有效账户): {e}")


def _any_valid_account_in_db():
    """库里是否存在【未到期】的有效账号(只看资格, 不看密码能否解开)。"""
    try:
        from services import futures_db
        conn = futures_db.get_connection()
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT COUNT(*) FROM tq_accounts "
                "WHERE status=1 AND (expiry IS NULL OR expiry > NOW())")
            row = cur.fetchone()
            return bool(row and row[0])
        finally:
            conn.close()
    except Exception:
        return False


def _any_valid_account_cached():
    """_any_valid_account_in_db 的 60s 缓存版(auto_monitor_state 被前端 2s 轮询, 不打库)。"""
    now_t = time.time()
    with _ACCT_CHECK_LOCK:
        if now_t - float(_ACCT_CHECK.get("at") or 0) < 60:
            return bool(_ACCT_CHECK.get("val"))
    val = _any_valid_account_in_db()
    with _ACCT_CHECK_LOCK:
        _ACCT_CHECK["at"] = now_t
        _ACCT_CHECK["val"] = val
    return val


def _get_auto_slot():
    """2026-09-28 隔离版: 监控/补扫专用槽, 只解析 role='monitor' 的账户,
    与技术分析(网关注入的 primary 账户)走【两条独立连接】, 物理隔离、互不抢占。

    只有后台线程调用(auto_tick / 周期线程 / 补扫线程)。绝不使用 _get_slot()(那会返回
    技术分析的账户槽, 导致监控与分析抢同一条连接)。账号选取顺序:
      ① 已有的 monitor 角色 Slot 且 online -> 直接用;
      ② 否则用 monitor 角色账户开新槽(节流 60s / 单账号冷却 10min);
      ③ 若库里没有任何 monitor 账户(极端): 回退任意有效账户(此时靠 tech_active 让路保护分析)。
    """
    global _MONITOR_SLOT
    if _MAKE_SLOT is None:
        return None
    # ① 已有 monitor slot(按用户名匹配, 与 _SLOTS 的 key 格式解耦)
    # 2026-10-15 修复: 属性名是 tq_user(AccountSlot 定义), 原写 sl.user 永远匹配不上 ->
    # 路径①是死代码, 每拍都走②重建会话(还被 60s 节流白白吞掉整拍)。
    for u, pw in _pick_valid_tq_accounts("monitor"):
        for sl in (_SLOTS or {}).values():
            if getattr(sl, "tq_user", None) == u and getattr(sl, "status", "") == "online":
                _MONITOR_SLOT = sl
                return sl
    # ② 开新 monitor slot(节流 + 冷却 + 🔴 [2026-10-20 20:45] 建槽互斥)
    #   🔴 修复"每次重启固定空转 10 分钟"(用户实锤: 19:20 重启后前台整段无数据):
    #     启动时 8 个周期线程同时通过下面的节流检查 -> 同时 _MAKE_SLOT、同时等 online、
    #     同时把账户标进 10min 冷却。slot 连接由专属线程异步驱动, 启动头几分钟天勤
    #     本身就慢, 8s 内上不了线 -> 一次启动全部冷却 -> 19:30:32 解禁才自愈。
    #   现在: 整个建槽段(节流检查+建槽+等上线+标冷却)都在 _AUTO_LOCK 内,
    #      同一时刻只有一个线程在建槽; 锁内双重检查路径①(等锁期间别人可能已建好)。
    #   回滚: 把本段 with _AUTO_LOCK 的缩进去掉、恢复原来的短锁即可。
    now_t = time.time()
    if now_t - float(_AUTO_SLOT.get("tried_at") or 0) < 60:
        return None                      # 锁外快速失败(热点路径不拿锁)
    with _AUTO_LOCK:
        # 锁内双重检查: 等锁期间别的线程可能已把 monitor slot 建好(路径①)
        for u, pw in _pick_valid_tq_accounts("monitor"):
            for sl in (_SLOTS or {}).values():
                if getattr(sl, "tq_user", None) == u and getattr(sl, "status", "") == "online":
                    _MONITOR_SLOT = sl
                    return sl
        if time.time() - float(_AUTO_SLOT.get("tried_at") or 0) < 60:
            return None
        _AUTO_SLOT["tried_at"] = time.time()
        cands = _pick_valid_tq_accounts("monitor")
        if not cands:
            cands = _pick_valid_tq_accounts()   # 兜底: 库里无 monitor 账户
            if not cands:
                return None
        # 冷启动(进程起来 5min 内)首次等待加长到 30s, 避免误标 10min 冷却
        _cold = (time.time() - _APP_BOOT_TS) < 300
        _wait_sec = SLOT_ONLINE_WAIT_FIRST if _cold else SLOT_ONLINE_WAIT
        cooldown = _AUTO_SLOT.get("failed") or {}
        for u, pw in cands:
            if time.time() < float(cooldown.get(u) or 0):
                continue
            try:
                slot = _MAKE_SLOT(u, pw)
            except Exception as e:
                print(f"[监控隔离] {u} 开槽失败: {e}")
                _AUTO_SLOT["failed"][u] = time.time() + 600
                continue
            if slot is None:
                _AUTO_SLOT["failed"][u] = time.time() + 600
                continue
            ok = False
            try:
                # 最多等 _wait_sec: TqApi 连接由槽线程异步进行(冷启动 30s / 稳态 8s)
                for _ in range(int(_wait_sec / 0.5)):
                    st = getattr(slot, "status", "")
                    if st == "online":
                        ok = True
                        break
                    if st in ("expired", "error"):
                        break
                    time.sleep(0.5)
            except Exception:
                pass
            if ok:
                _MONITOR_SLOT = slot
                _AUTO_SLOT["last_ok_user"] = u
                print(f"[监控隔离] 已用 monitor 账户 {u} 建立监控会话(独立于技术分析连接)")
                return slot
            _AUTO_SLOT["failed"][u] = time.time() + 600
            print(f"[监控隔离] 账号 {u} {_wait_sec:.0f}s 内未在线, 冷却 10min")
    return None


def _ensure_today_backfill():
    """今天(交易日)库里还没有任何落库信号 && 有可用账号 -> 后台补扫一遍"开盘->当前"并落库。

    2026-09-24 用户需求: 「如果数据库没有, 你需要去获取今天的数据」——自动监控靠交易时段
    轮询落库, 但服务重启/新装机/账号中途生效会错过前面时段, 库里当天整段空白。
    幂等: 每交易日最多主动补扫一次(done_date); 运行中不重入(running); 库里当天已有信号
    直接跳过(实时轮询已在负责, save_scan_signals 无去重, 重复补扫会写重复行)。
    轻量: 状态检查走内存, 库查询 60s 节流; 由 auto_monitor_state(前端轮询)驱动。
    """
    now_t = time.time()
    with _BACKFILL_LOCK:
        if _BACKFILL.get("running"):
            return
        if now_t - float(_BACKFILL.get("checked_at") or 0) < 60:
            return
        _BACKFILL["checked_at"] = now_t
        if _BACKFILL.get("done_date"):
            return
    # 启动窗口让路: 服务刚起的头几分钟, startup 预热对象还在天勤会话上排队就绪,
    # 此时并行开补扫独立会话会触发免费账号限流, 把预热一起拖死(页面 30s 超时全空)。
    if now_t - _BOOT_AT < _BACKFILL_DELAY_SEC:
        return
    import datetime as _dt
    try:
        today = _dt.date.today()
        if today.weekday() >= 5:      # 周末不补(非交易日, 避免无谓重复落库)
            return
        tday = scan_engine.trading_day_of()
    except Exception:
        return
    tday_s = str(tday)
    # 判断口径: 今天日盘(09:00)以来库中是否有过落库(按 scan_time)。昨夜盘的旧落库
    # scan_time 落在 [昨21:00, 昨24:00], 用整个交易日范围判断会误判成"今天已有数据"。
    try:
        from services import scan_history_db as _shdb
        # 2026-10-09 性能: 这里只需判"今天有没有落库", 不需要排序取回整行。
        # 原 query_range_signals(limit=1) 仍带 `ORDER BY trigger_time,id` -> filesort
        # 排序当天近 20 万行, 补扫判定被拖到十几秒。这里改成 EXISTS 语义走 idx_scan_time。
        _end_s = _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        rows = _shdb.query_range_signals(
            start=today.strftime("%Y-%m-%d") + " 09:00",
            end=_end_s, limit=1, need_order=False) or []
        # 🔴 [2026-10-29 修复] 闸门按周期组拆分: 原来只查"今天有没有任何落库"——盘中分钟
        #   信号几乎必有, 导致 day/week/month/quarter 的补扫自本闸门上线(10-20)起实际从未
        #   执行, 收盘确认完全依赖自动监控存活。10-29 实锤漏报 6 个日线交叉(IH/PK/bz/i/jd/y)
        #   而 day 落库=0。现在高周期组单独逐周期查, 缺哪个补哪个(_BACKFILL["force_periods"])。
        _higher_missing = []
        for _hp in ("day", "week", "month", "quarter"):
            _hr = _shdb.query_range_signals(
                start=today.strftime("%Y-%m-%d") + " 09:00",
                end=_end_s, period=_hp, limit=1, need_order=False) or []
            if not _hr:
                _higher_missing.append(_hp)
        # 🔴 [2026-10-29 三次修复] 分钟组盘后兜底: 之前试过"MAX(trigger_time) 覆盖性判定",
        #   但被 60m 骗过——60m 恰有 15:00 收盘 bar 的信号把组内 MAX 撑到 15:00, 而 5m/15m/30m
        #   盘中全天空缺(10-29 实测: 进程 15:03 回收 17:39 重启, 5m 仅剩 14:55 一根 bar 的 3 条,
        #   正常日 164 条)。MAX 无法区分"中间 bar 漏判"和"本来无交叉"。
        #   改为最可靠口径: 收盘后(15:15+)首次触发无条件补全天分钟——落库层
        #   uk_sig(period,symbol,rule_id,signal_type,trigger_time)+INSERT IGNORE 幂等,
        #   已落库的自动挡掉, 只补缺的; done_date 保证每天只跑一次, 成本=盘后闲置时段
        #   多花几分钟扫描, 收益=盘中任何进程中断的信号缺口都被兜住。
        _min_missing = []
        if _dt.datetime.now().time() >= _dt.time(15, 15):
            _min_missing = ["5m", "15m", "30m", "60m"]
    except Exception as e:
        print(f"[补扫] 查当天库信号失败: {e}")
        return
    if rows and not _higher_missing and not _min_missing:
        with _BACKFILL_LOCK:
            _BACKFILL["done_date"] = tday_s   # 今天分钟+高周期都已有落库且覆盖到位, 无需补
        return
    if rows and (_higher_missing or _min_missing):
        # 部分已在(实时路径负责), 只补缺的周期组 —— 覆盖 _today_backfill_work 的周期集
        # 重复落库由 uk_sig(period,symbol,rule_id,signal_type,trigger_time)+INSERT IGNORE 幂等挡住
        with _BACKFILL_LOCK:
            _BACKFILL["force_periods"] = list(_higher_missing) + list(_min_missing)
    # 2026-10-15 修复: 若实时监控链路此刻仍在活跃摄入(bar 仓库表最近被刷新), 则日内信号本应由
    # 实时路径产出, 不必补扫 —— 避免开盘实时信号滞后落库时, 被误判"日盘无落库"而触发补扫
    # (09:39 T2706 假金叉事故同源)。仅在交易时段启用该抑制, 收盘后实时不产信号仍照补。
    # 注: 不能用 t_kline_coverage.updated_at(实时 ingest 不刷新它), 必须用实时 ingest 真正写入的
    # t_kline_bar.bar_time 作为"实时活跃"判定信号。
    try:
        if getattr(scan_engine, "is_trading_now", None) and scan_engine.is_trading_now():
            from services import futures_db as _fdb
            _conn = _fdb.get_connection()
            try:
                with _conn.cursor() as _cur:
                    _cur.execute("SELECT MAX(bar_time) FROM t_kline_bar")
                    _row = _cur.fetchone()
                _max_upd = _row[0] if _row else None
                if _max_upd is not None:
                    if isinstance(_max_upd, str):
                        _max_upd = _dt.datetime.strptime(_max_upd, "%Y-%m-%d %H:%M:%S")
                    _idle = (_dt.datetime.now() - _max_upd).total_seconds()
                    if _idle <= _BACKFILL_INGEST_ALIVE_SEC:
                        print(f"[补扫] 实时摄入活跃(bar仓库 {_idle:.0f}s 前刷新), 跳过本次补扫")
                        return
            finally:
                try: _conn.close()
                except Exception: pass
    except Exception as _e:
        print(f"[补扫] 查实时摄入状态失败(放行补扫): {_e}")
    # 2026-09-24 16:55 改版: 补扫走【独立会话】, 不再要求实时槽就位 ——
    # 服务启动/页面打开即补, 与实时监控(共享槽)零竞争
    if not _pick_valid_tq_accounts():
        return                                # 无可解密的有效账号, 等下个检查窗口
    with _BACKFILL_LOCK:
        if _BACKFILL.get("running"):
            return
        _BACKFILL.update({"date": tday_s, "running": True, "started_at": now_t,
                          "error": "", "progress": "准备补扫"})
    threading.Thread(target=_today_backfill_work, args=(tday,),
                     daemon=True, name="fk-today-backfill").start()
    # 🔴 [2026-10-20 用户要求] 补根数/补扫必须带【时间戳】—— 之前只有 "已启动后台补扫",
    #   事后无法复盘"什么时候补的、补了多久"。现在起止都打时间。
    _bf_human = _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[补扫] {_bf_human} 交易日 {tday_s} 日盘无落库, 已启动后台补扫(独立会话)")


def _today_backfill_work(tday):
    """补扫线程体(2026-09-24 16:55 改版): 用【独立的一次性 TqApi 会话】拉今日历史并落库。

    独立会话的理由: 实时监控的槽是共享会话, K 线缓存 key 含 count(补扫 400/500 != 实时 300),
    补扫 9 周期 x 60 标的走共享槽会新建 ~540 个订阅对象挤爆实时会话 —— 用户明确要求
    「不要影响到实时抓取效率」。独立会话在本线程创建(get_kline_serial/get_quote 均在
    TqApi 创建线程调用, 合规), 用完 api.close() 全部释放, 零残留。
    慢速: 周期顺序 _BACKFILL_PERIOD_ORDER(日线/小时线先落库先可见), 周期间歇
    _BACKFILL_PERIOD_GAP 秒, 整体十几分钟拉完 —— 「今日的历史数据可以慢慢拉取」。
    tday: trading_day_of() 的 date 对象(trading_day_range 内部要做日期减法)。
    """
    tday_s = str(tday)
    client = None
    user = None
    try:
        import datetime as _dt
        from core.tqsdk_client import TqSdkClient
        start, end = scan_engine.trading_day_range(tday)
        now_ns = int(_dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).timestamp() * 1e9)
        # 2026-09-24 17:15 需求人: 补扫只补「服务启动之后」的盘中信号(中午开服务就只补
        # 下午的, 早上的盘中历史不管); 日线及以上周期没有"盘中历史"概念 —— 今天的信号
        # trigger=今日00:00/本周一/本月1号/季初, 用户已裁定"今天扫到的就算今天的", 仍照补。
        boot_ns = int(_BOOT_AT * 1e9)
        tday00 = _dt.datetime.combine(tday, _dt.time.min)
        _LO_DT = {
            "day": tday00,
            "week": tday00 - _dt.timedelta(days=tday.weekday()),
            "month": tday00.replace(day=1),
            "quarter": tday00.replace(month=((tday.month - 1) // 3) * 3 + 1, day=1),
        }
        # [2026-10-19 修复] 分钟线(1m/5m/15m/30m/60m)下界不再用 boot_ns(服务启动时刻):
        # 收盘后重启的服务启动时刻在收盘后 -> 分钟线补 0 根 -> 当天盘中分钟线信号
        # (如 ps 11:15 金叉)永远补不到。改为"今日开盘 09:00"作下界,
        # 非交易时段启动也能补齐当天盘中分钟线(日盘品种全覆盖, ps 属日盘)。
        for _m in ("1m", "5m", "15m", "30m", "60m"):
            _LO_DT[_m] = tday00 + _dt.timedelta(hours=9)
        symbols = _auto_symbols()
        # 🔴 [2026-10-20] 补扫周期不再读模板并集(后台口径已改为固定全集 AUTO_MONITOR_PERIODS)。
        #   原来这里读 monitor_periods() 只用于下方 _bf_periods 的过滤与日志文案,
        #   现在过滤统一走 AUTO_MONITOR_PERIODS, 故这段读库一并去掉(省一次查库 + 消除
        #   "模板改了会不会影响补扫"的误解)。
        rules = _monitor_rules()
        symbol_rules = _monitor_rules_by_symbol(symbols)
        if not symbols:
            with _BACKFILL_LOCK:
                _BACKFILL.update({"running": False, "error": "监控池为空", "progress": ""})
            return
        from services import scan_history_db as _shdb
        # 挑号(冷却中的跳过), 在本线程内逐个尝试建立独立会话
        now_t = time.time()
        cooldown = _AUTO_SLOT.get("failed") or {}
        cands = [(u, pw) for u, pw in _pick_valid_tq_accounts("monitor")
                 if now_t >= float(cooldown.get(u) or 0)]
        last_err = None
        for u, pw in cands:
            try:
                client = TqSdkClient(u, pw)
                user = u
                break
            except Exception as e:
                last_err = e
                with _AUTO_LOCK:
                    _AUTO_SLOT["failed"][u] = time.time() + 600
                client = None
        if client is None:
            with _BACKFILL_LOCK:
                _BACKFILL.update({"running": False,
                                  "error": "无可用有效账号: %s" % str(last_err)[:120], "progress": ""})
            return
        print(f"[补扫] 独立会话已建立(账号 {user}), 与实时监控互不占用")
        api = client.api
        total = 0
        # 🔴 [2026-10-20 用户裁定] 补扫周期口径 = 后台监控固定全集(去 1m), 不再跟模板勾选走。
        #   改造前是 [2026-10-09] 的"模板并集 ∩ ..." + 临时加的 `p != "1m"`。
        #   现在模板并集已不决定后台周期(见 AUTO_MONITOR_PERIODS), 补扫跟着统一口径走,
        #   否则会补出"后台根本不监控的周期"(孤立信号, T2706 5m 假金叉事故同源)。
        #   1m 不补扫的原因不变: 它比 5m 更细无法派生, 且不产生任何增量信号。
        _bf_periods = [p for p in _BACKFILL_PERIOD_ORDER if p in set(AUTO_MONITOR_PERIODS)]
        # 🔴 [2026-10-29] 闸门拆分配套: 只补缺的高周期(分钟信号已有, 实时路径负责),
        #   避免为补 day/week/month 把全部分钟周期重判一遍(INSERT IGNORE 虽幂等但费时)。
        with _BACKFILL_LOCK:
            _force = _BACKFILL.pop("force_periods", None)
        if _force:
            _want = set(_force)
            _bf_periods = [p for p in _bf_periods if p in _want]
            print(f"[补扫] 闸门拆分: 今天缺 {_force} -> 只补高周期 {','.join(_bf_periods) or '(空)'}")
        if not _bf_periods:      # 防御: 全集被清空时至少补 5m/day 两个源
            _bf_periods = [p for p in _BACKFILL_PERIOD_ORDER if p != "1m"]
        # [2026-10-09] 补扫顺序同样按"重→轻"排: _BACKFILL_PERIOD_ORDER 把 month/quarter
        # 放在最后两位, 而补扫每周期之间要歇 _BACKFILL_PERIOD_GAP 秒, 等到月/季往往已十几分钟,
        # 甚至中途跨交易日被放弃(:522 日期翻页直接 return) -> 月/季线永远补不上。
        # 月/季复用日线对象零额外成本, 提到最前先落库, 用户能尽快看到。
        _bf_periods = _auto_period_priority(_bf_periods)
        print(f"[补扫] 本次补扫周期 = {','.join(_bf_periods)} (后台监控口径全集, 去 1m)")
        # 🔴 [2026-10-19 派生制] 补扫也走"源周期取数 + 本地派生", 否则每个派生周期都会
        #   各订一个 K 线对象(独立会话 9 周期 x N 标的 也会被顶爆, 且与实时口径不一致)。
        #   _bf_cache: (sym, 源周期) -> df, 同一次补扫内复用(源序列是推送模型, 读内存零成本)。
        _bf_cache = {}
        for p in _bf_periods:
            with _BACKFILL_LOCK:
                if _BACKFILL.get("date") != tday_s:
                    return                    # 交易日已翻页, 放弃剩余
                _BACKFILL["progress"] = "扫描 %s 周期" % p
            cfg = PERIODS.get(p, PERIODS["day"])
            # 该周期的数据源(15m/30m/60m <- 5m; 周/月/季 <- day; 1m/5m/day 自身)
            _src = _SOURCE_OF_PERIOD.get(p, p)
            _src_cfg = PERIODS.get(_src, cfg)
            # 源根数与实时 ingest 严格同源(scan_store.SRC_FETCH_COUNT): 补扫判定的窗口
            # 长度必须与实时一致, 否则同一天同一根 bar 会出现"补扫判出/实时不判"的口径差。
            try:
                from services import scan_store as _sst_mod
                count = int(_sst_mod.SRC_FETCH_COUNT.get(_src) or _src_cfg.get("count") or 500)
            except Exception:
                count = int(_src_cfg.get("count") or 500)
            # 2026-10-15 修复: 已收盘闸门用的周期时长(传给 _intraday_bar_closed)。
            _period_dur = int(cfg.get("duration") or 86400)
            # 本周期补扫下界: 分钟/小时=服务启动时刻; day/week/month/quarter=当前 bar 起点
            _lo_dt = _LO_DT.get(p)
            lo_ns = boot_ns if _lo_dt is None else int(
                _lo_dt.replace(tzinfo=_dt.timezone(_dt.timedelta(hours=8))).timestamp() * 1e9)
            long_items, short_items = [], []
            try:
                for sym in symbols:
                    try:
                        if p not in _periods_for_symbol(sym):
                            continue          # 对齐混合档: 主连/子合约都只扫【设置里勾选的周期】
                        # 2026-10-19 提速: 删除 _tech_yield() 让路 —— 补扫是独立 TqApi 会话
                        # (源码注释明确"与实时监控互不占用, 不抢账号推送带宽"), 页面活跃时
                        # 无需为其让路; 原每标的 sleep 10s, 87 只纯让路即 14+ 分钟, 是"慢"的元凶。
                        q = api.get_quote(sym)     # 同步等首包; 同 symbol 跨周期复用缓存
                        ck = (sym, _src)
                        sdf = _bf_cache.get(ck)
                        if sdf is None:
                            sdf = api.get_kline_serial(sym, int(_src_cfg["duration"]),
                                                       data_length=count)
                            _bf_cache[ck] = sdf
                        df = _derive_period_df(sdf, p) if _src != p else sdf
                        if df is None or len(df) == 0:
                            continue
                    except Exception:
                        continue
                    real = (getattr(q, "underlying_symbol", None) or sym)
                    r = scan_engine._scan_one(sym, None, period=p, rules=rules, count=count,
                                              live_only=False, df=df, quote=q, real=real,
                                              symbol_rules=symbol_rules, symbol_tpl=symbol_rules)
                    if not r or not (r.get("signals") or []):
                        continue
                    for side, sink in (("long", long_items), ("short", short_items)):
                        ss = [x for x in r["signals"] if x.get("side") == side]
                        if ss:
                            sink.append({"symbol": r["symbol"], "real_symbol": r["real_symbol"],
                                         "display_name": r.get("display_name", ""),
                                         "close": r.get("close"), "change": r.get("change"),
                                         "change_pct": r.get("change_pct"),
                                         "ma60": r.get("ma60"), "ma20": r.get("ma20"),
                                         "signals": ss})
            except Exception as e:
                print(f"[补扫] {p} 周期异常: {e}")
                continue
            filtered = {"ok": True, "period": p,
                        "scan_time": _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        "long": [], "short": []}
            for side in ("long", "short"):
                for item in (long_items if side == "long" else short_items):
                    sigs = [sg for sg in (item.get("signals") or [])
                            if isinstance(sg, dict) and sg.get("trigger_time_ns") is not None
                            and lo_ns <= int(sg.get("trigger_time_ns")) <= now_ns
                            # 2026-10-15 修复: 日内周期要求触发 bar 已收盘(bar_time+duration<=now),
                            # 否则会拿"正在形成 bar"的半截数据判出次日消失的假信号(TL2612 30m 09:30 事故)。
                            and _intraday_bar_closed(int(sg.get("trigger_time_ns")), _period_dur, now_ns)]
                    if sigs:
                        it = dict(item)
                        it["signals"] = sigs
                        filtered[side].append(it)
            if filtered["long"] or filtered["short"]:
                try:
                    total += _shdb.save_scan_signals(filtered) or 0
                except Exception as e:
                    print(f"[补扫] {p} 落库失败: {e}")
            with _BACKFILL_LOCK:
                _BACKFILL["progress"] = "%s 完成, 累计落库 %d 条" % (p, total)
            time.sleep(_BACKFILL_PERIOD_GAP)      # 慢速: 周期间歇, 不抢账号推送带宽
        with _BACKFILL_LOCK:
            _BACKFILL["done_date"] = tday_s
            _BACKFILL["progress"] = "补扫完成, 落库 %d 条" % total
            _BACKFILL["running"] = False
        print(f"[补扫] {_dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"交易日 {tday_s} 补扫完成(独立会话), 落库 {total} 条信号")
    except Exception as e:
        with _BACKFILL_LOCK:
            _BACKFILL["running"] = False
            _BACKFILL["error"] = str(e)[:200]
            _BACKFILL["progress"] = ""
        print(f"[补扫] {_dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')} 异常: {e}")
    finally:
        try:
            if client is not None:
                client.close()                    # 用完即弃, 全部订阅随会话释放
                print(f"[补扫] 独立会话已关闭(账号 {user})")
        except Exception:
            pass

_STATIC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static")

# 周期配置: duration(秒) / count(根数) / freq(重采样, None=直接取) / fmt(横轴格式)
PERIODS = {
    # 2026-10-16 升级: 调大取数根数, 让天勤返回完整(含夜盘)历史, MACD 才不因历史短/缺bar而偏移。
    # 5m 2200根≈26交易日(含夜盘)连续序列, 覆盖 rr2611 全段(09-23起)且留足 EMA 预热; 其余按"≈30天"等比。
    "1m":   {"label": "1分",  "duration": 60,    "count": 2000, "freq": None, "fmt": "%m-%d %H:%M"},
    "5m":   {"label": "5分",  "duration": 300,   "count": 2200, "freq": None, "fmt": "%m-%d %H:%M"},
    "15m":  {"label": "15分", "duration": 900,   "count": 1500, "freq": None, "fmt": "%m-%d %H:%M"},
    "30m":  {"label": "30分", "duration": 1800,  "count": 1000, "freq": None, "fmt": "%m-%d %H:%M"},
    "60m":  {"label": "60分", "duration": 3600,  "count": 800,  "freq": None, "fmt": "%m-%d %H:%M"},
    "day":  {"label": "日",   "duration": 86400, "count": 500, "freq": None, "fmt": "%Y-%m-%d"},
    "week": {"label": "周",   "duration": 86400, "count": 300, "freq": "W",  "fmt": "%Y-%m-%d"},
    "month":{"label": "月",   "duration": 86400, "count": 500, "freq": "MS", "fmt": "%Y-%m"},
    "quarter":{"label": "季", "duration": 86400, "count": 300, "freq": "QS", "fmt": "%Y-Q"},
}
DEFAULT_PERIOD = "5m"
MAX_KLINE_COUNT = 1500  # "加载更早" 单次最大历史根数(免费账户数据范围上限保护)

# 主连合约缓存: {symbol: {"exchange":..., "code":..., "name":...}}
_MAIN_SYMBOLS_CACHE = None
_MAIN_SYMBOLS_LOCK = threading.Lock()

# 品种-月份合约缓存: {(exchange, product_code): [{symbol, name, contract_month, expire_date}, ...]}
_PRODUCT_CONTRACTS_CACHE = {}
_PRODUCT_CONTRACTS_LOCK = threading.Lock()


def _get_main_contracts():
    """从 t_futures_expiry 读取 distinct 品种, 生成连续主力合约 KQ.m@EX.PC 列表。
    返回 [(symbol, exchange, code, name), ...], 按交易所固定顺序 + 品种名排序。"""
    global _MAIN_SYMBOLS_CACHE
    if _MAIN_SYMBOLS_CACHE is not None:
        return _MAIN_SYMBOLS_CACHE
    try:
        conn = futures_db.get_connection()
    except Exception as e:
        print(f"[期货列表] 数据库连接失败: {e}")
        return []
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT exchange, exchange_name, product_code, product_name "
                "FROM t_futures_expiry "
                "GROUP BY exchange, exchange_name, product_code, product_name "
                "ORDER BY exchange, product_code"
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    order = ["SHFE", "INE", "DCE", "CZCE", "GFEX", "CFFEX"]
    grouped = {}
    for exchange, ex_name, pc, pname in rows:
        # 过滤异常品种代码: 只保留 1~3 位纯字母, 允许全大写(CFFEX: IF/IC/IH/IM/T/TF/TL/TS)
        # 或全小写(其他交易所); 排除 DCE 月均连续合约(lF/vF/ppF 等混合大小写)以及名称含"月均"
        if not pc or not pc.isalpha() or len(pc) > 3 or len(pc) < 1:
            continue
        if not (pc.islower() or pc.isupper()):
            continue
        if "月均" in (pname or ""):
            continue
        g = grouped.setdefault(exchange, {"ex_name": ex_name or exchange, "items": {}})
        if pc not in g["items"]:
            g["items"][pc] = short_term_quant._clean_prod_name(exchange, pc, pname)

    out = []
    for ex in order:
        if ex in grouped:
            items = sorted(grouped[ex]["items"].items(), key=lambda kv: kv[1])
            for pc, name in items:
                out.append((f"KQ.m@{ex}.{pc}", ex, pc, name))
    for ex in grouped:
        if ex not in order:
            items = sorted(grouped[ex]["items"].items(), key=lambda kv: kv[1])
            for pc, name in items:
                out.append((f"KQ.m@{ex}.{pc}", ex, pc, name))
    with _MAIN_SYMBOLS_LOCK:
        _MAIN_SYMBOLS_CACHE = out
    return out


def _filter_symbols_by_products(symbols, products):
    """按品种白名单过滤主力连续合约列表。

    symbols: KQ.m@EX.PC 格式（如 KQ.m@CZCE.MA）
    products: EX.PC 格式（如 CZCE.MA），空列表表示不过滤。
    """
    if not products:
        return symbols
    prod_set = set(products)
    out = []
    for sym in symbols:
        if sym.startswith("KQ.m@") and sym[5:] in prod_set:
            out.append(sym)
        else:
            parts = sym.split(".")
            if len(parts) >= 2:
                code = parts[-2] + "." + parts[-1]
                if code in prod_set:
                    out.append(sym)
    return out


def _get_product_contracts(exchange, product_code, from_today=True):
    """从 t_futures_expiry 读取某品种下所有月份合约, 返回 [{symbol, name, contract_month, expire_date}, ...]。
    symbol 直接是 `EXCHANGE.PCYYMM` 格式, 可用于天勤订阅和 K线详情跳转。"""
    key = (exchange, product_code, from_today)
    with _PRODUCT_CONTRACTS_LOCK:
        if key in _PRODUCT_CONTRACTS_CACHE:
            return _PRODUCT_CONTRACTS_CACHE[key]
    try:
        conn = futures_db.get_connection()
    except Exception as e:
        print(f"[期货列表] 读取月份合约失败: {e}")
        return []
    today_str = datetime.now().strftime("%Y-%m-%d")
    try:
        with conn.cursor() as cur:
            if from_today:
                cur.execute(
                    "SELECT symbol, product_name, contract_month, expire_date "
                    "FROM t_futures_expiry "
                    "WHERE exchange=%s AND product_code=%s AND expire_date >= %s "
                    "ORDER BY expire_date",
                    (exchange, product_code, today_str),
                )
            else:
                cur.execute(
                    "SELECT symbol, product_name, contract_month, expire_date "
                    "FROM t_futures_expiry "
                    "WHERE exchange=%s AND product_code=%s "
                    "ORDER BY expire_date",
                    (exchange, product_code),
                )
            rows = cur.fetchall()
    finally:
        conn.close()
    out = []
    for sym, pname, cm, ed in rows:
        out.append({
            "symbol": sym,
            "name": (pname or sym).replace(str(cm) or "", "").strip() or sym.split(".")[-1],
            "contract_month": cm,
            "expire_date": ed.strftime("%Y-%m-%d") if ed else "",
        })
    with _PRODUCT_CONTRACTS_LOCK:
        _PRODUCT_CONTRACTS_CACHE[key] = out
    return out


# ==================== K 线数据获取 ====================

def _dt_local(ns_series):
    """把天勤返回的 UTC 纳秒时间戳转成北京时间(用于前端显示)。

    天勤所有 datetime 字段都是 UTC 时间(纳秒)。直接 pd.to_datetime(unit='ns')
    会被解析为 naive-local 导致显示慢 8 小时, 必须显式 utc=True 再转 Asia/Shanghai。
    """
    return pd.to_datetime(ns_series, unit="ns", utc=True).dt.tz_convert("Asia/Shanghai")


def _kcol(k, name):
    """从天勤 KlineData 安全取列: 先字典式再属性式(持仓量等字段常仅支持属性访问)。"""
    try:
        return list(k[name])
    except Exception:
        try:
            return list(getattr(k, name))
        except Exception:
            return None


# ===== A股/指数 60 分钟「标准口径」声明 (2026-09-15) =====
# 背景: 天勤 60m 柱按【自然小时】切 —— 早盘被拆成 09:30-10:00 / 10:00-11:00 / 11:00-11:30,
#   一天 5 根; 而国内看盘软件(东财/同花顺/通达信/文华 WH6)按【交易时段】切 ——
#   10:30 / 11:30 / 14:00 / 15:00, 一天 4 根。
#   KDJ(9)、MACD 等带回看窗口的指标因此会给出不同结果: 天勤口径的 9 根窗口只回溯约 1.8 天,
#   主流口径回溯约 2.25 天, 后者才装得下更早的低点/高点。实测同一根物理柱 KDJ 可一边
#   死叉、一边不死叉 (2026-09-15 中证1000/上证 60m 死叉争议, WH6 对照复现误差仅 0.5)。
# 方案(用户裁定 A): A股/指数 的 60m 不再直接取天勤 3600s, 改用天勤 30m(其柱边界与主流一致)
#   按交易时段【合成】标准柱, 标签取【结束边界】。实测与腾讯 m60 的 高/低/收 逐值一致(+0.00)。
# 期货口径: 股指期货已纳入(见下 _CFFEX_INDEX_FUT); 商品期货/国债期货时段含 10:15 / 15:15 等
#   非整点边界, 口径另议, 保持天勤原生 3600s 不变。
_STOCK_EXCH_PREFIX = ("SSE.", "SZSE.")

# 2026-09-15 扩展: 股指期货(CFFEX IF/IC/IH/IM) 的【日盘时段与 A 股完全相同】——
#   09:30-11:30 + 13:00-15:00, 主流看盘(新浪期货/文华/同花顺)的 60m 同样是 4 根/天。
#   用户实测 CFFEX.IM2610: 天勤原生 60m(5 根/天) 报 "09-15 14:00 KDJ 死叉(K-D=-5.72)",
#   而新浪期货 60m 与天勤 30m 标准合成【均无死叉】(末根 K-D = +5.59 / +5.60),
#   逐柱 H/L/C 差 ≤5 点 -> 分歧纯属切柱口径, 非数据源差异。故一并纳入标准口径。
# 仍【不】纳入: CFFEX 国债 T/TF/TS/TL(15:15 收盘) 与商品期货(日盘含 10:15/11:30 等非整点边界)。
_CFFEX_INDEX_FUT = ("IF", "IC", "IH", "IM")

# 标准 A 股 60 分钟分段: (段结束边界, 段起始) —— 均为当日本地时间的"分钟数"
_STD60_SEGMENTS = (
    (10 * 60 + 30,  9 * 60 + 30),   # 09:30-10:30 -> 标签 10:30
    (11 * 60 + 30, 10 * 60 + 30),   # 10:30-11:30 -> 标签 11:30
    (14 * 60,      13 * 60),        # 13:00-14:00 -> 标签 14:00
    (15 * 60,      14 * 60),        # 14:00-15:00 -> 标签 15:00
)

STD60_SRC_DURATION = 1800   # 合成源周期: 30 分钟(其 :00/:30 对齐与主流一致)
STD60_SRC_MULT = 2          # 每根标准 60m = 2 根 30m
STD60_SRC_MIN = 220         # 源最少根数(合成 90 根 60m 需 180 根, 留余量)


def is_stock_symbol(symbol):
    """A股/指数/ETF 的交易所前缀(SSE./SZSE.) —— 与期货(CFFEX./SHFE./DCE./CZCE./INE./GFEX.)区分。"""
    return str(symbol or "").upper().startswith(_STOCK_EXCH_PREFIX)


def uses_ashare_60m_sessions(symbol):
    """该标的的 60 分钟柱是否应按【A股交易时段】切(一天 4 根: 10:30/11:30/14:00/15:00)。

    SSE./SZSE.(A股/指数/ETF) 与 CFFEX 股指期货(IF/IC/IH/IM, 含主连 KQ.m@CFFEX.IM)
    同为 09:30-11:30 + 13:00-15:00。
    """
    s = str(symbol or "").upper()
    if s.startswith(_STOCK_EXCH_PREFIX):
        return True
    # 主连/指数合约 KQ.m@CFFEX.IM / KQ.i@CFFEX.IF: 产品码在最后一个 '.' 之后
    if "@CFFEX." in s:
        return s.rsplit(".", 1)[-1][:2] in _CFFEX_INDEX_FUT
    if s.startswith("CFFEX."):
        return s.split(".", 1)[-1][:2] in _CFFEX_INDEX_FUT
    return False


def kline_source_spec(symbol, duration, count):
    """(标的, 周期) -> 实际应订阅的 (源 duration, 源 count)。

    标准口径重采样(A股/指数/股指期货 60m) 在此声明其细周期来源, 供【预热】与【取数】共用
    同一个 key —— 天勤 K 线对象按 (symbol, duration, count) 缓存, 两边写法不一致会建出两份源序列。
    """
    if duration == 3600 and uses_ashare_60m_sessions(symbol):
        return STD60_SRC_DURATION, max(STD60_SRC_MIN, int(count) * STD60_SRC_MULT + 8)
    return duration, count


def _fetch_kline_df(slot, symbol, duration, count, end_dt=None, deadline_sec=6.0,
                    allow_short_history=False, allow_unfinished=False):
    """取 K 线 DataFrame (最多 count 行, 不被 market_data 的 50 截断)。返回 (df, real_symbol)。
    end_dt: 翻页用, 传入时取该时间之前 count 根。
    deadline_sec: 就绪等待上限(秒)。默认 6s 是页面/同步取数的口径(页面要快);
      后台 ingest 传更大值 —— 派生制的源序列很长(5m 3600 根 / day 2000 根),
      冷启动首拍新建对象+下载可能超过 6s, 一旦返回 None 本轮就不写库,
      只能等下一拍重试(自愈但会让"首拍覆盖不全", 故 ingest 放宽到 15s)。
      实测(tmp/probe_kline_count_timing.py): 5m x 3600 根 3s 给满, 8 只并发也是瞬时;
      day x 2000 根瞬时给满(主连历史上限 2618 根, 2016 年起)。

    🔴 allow_short_history(仅 ingest 用, 默认 False —— 页面口径不许放宽):
       请求 count 根但该标的【历史就这么多】时(如 GFEX.ps 主连 2024-12 上市,
       日线只有 436 根而我们请求 2000 根), 天勤会把前 1564 行留成 NaN 且永远填不上,
       "首根有效(head_ok)"这一条就永远不成立 -> 死等 deadline 返回 None ->
       该品种的 day 源完全失效(week/month/quarter 随之全空)。
       放开后判据 = 【根数连续稳定】(head_ok 时 0.4s, 不 head_ok 时 1.5s), 即
       "下载已经停了"就放行。
       为什么对 ingest 安全:
         ① ingest 只写【已收盘】bar(cutoff 过滤), 短历史不会制造成型柱幻影
            —— 幻影的根因是"判了正在形成的 bar", 与历史长短无关;
         ② ingest 是增量的(只写 > coverage.max_time), 下一拍会继续补, 仓库逐步变深;
         ③ 判定侧还有 MIN_BARS=45 的 MACD 种子门槛, 不足 45 根直接不出信号。
       页面仍走严格判据(短序列页面可以显示"加载中", 后台不行 —— 后台不写就永远补不上)。

    🔴 allow_unfinished(仅幻影信号链路用, 默认 False —— 其它链路口径一字不变):
       天勤【进行中末根 datetime=0, 收盘后才推】(2026-10-21 实证), 而 _kline_ready
       要求"末根 datetime>0" -> 成型窗口内(如 14:40~14:45 的 5m)该对象永不就绪 ->
       幻影信号全天 0 条(实锤: t_scan_edge_signal 全表 0 条)。
       放开后新增一条【并列】就绪判据: 倒数第二根 datetime>0(历史已到位) 且
       末根 close>0(实时价有效) -> 视为就绪。末根即成型中那根, 由幻影链路自行
       用 floor(now,源周期) 推算桶起点并判"未闭合"; 正式链路不传此参, 完全不受影响。
    """
    if slot is None or slot.client is None or slot.client.api is None:
        return None, symbol
    k, real = slot._get_kline_obj(symbol, duration, count, end_dt=end_dt)
    if k is None:
        return None, real

    def _ready_chk(kk):
        """就绪判据: 默认与 _kline_ready 完全一致; allow_unfinished 时对
        【进行中末根 datetime=0】放行(倒数第二根有效 + 末根实时价>0)。"""
        if slot._kline_ready(kk):
            return True
        if not allow_unfinished:
            return False
        try:
            return (len(kk) >= 2
                    and float(kk["datetime"].iloc[-1]) <= 0
                    and float(kk["datetime"].iloc[-2]) > 0
                    and float(kk["close"].iloc[-1]) > 0)
        except Exception:
            return False
    deadline = time.time() + max(1.0, float(deadline_sec or 6.0))
    # 🔴 [2026-10-20 18:15 性能修复] 【空对象快速失败】: 天勤有些 kline 对象【建得出来但永远
    #   没有数据】(僵尸对象: 真实合约请求 2000 根日线, 但该合约历史不足, 天勤只填一部分,
    #   余下是永久 NaN 占位; 极端情况下连末根 datetime 都是 0)。
    #   实锤(2026-10-20 18:10, 用生产 API 探测, 不用重启):
    #     day 周期 -> 每次 API 往返 2.72~3.04 秒(对象是僵尸, 每次都要重新等)
    #     5m  周期 -> 每次 0.03~0.08 秒(对象正常, 立即返回)
    #   原行为: 这种对象会耗满 INGEST_WAIT_SEC(15 秒)才返回 None ->
    #     87 只 x 15 秒 = 22 分钟, 且【一根 bar 都写不进去】(纯白等)。
    #   现在: 空对象(末根无效且 len 未增长)连续超过 FAST_FAIL_SEC 立刻放弃,
    #     87 只 x 3 秒 = 4.4 秒 -> 补数一轮从 22 分钟降到约 4.5 分钟。
    #   正确性不变: 两种路径都返回 None(宁缺勿假), 只是不再空等。
    #   回滚: 环境变量 FAST_FAIL_SEC=0 即恢复旧的"等满 deadline"行为。
    _fast_fail = float(os.environ.get("FAST_FAIL_SEC", "3") or 3)
    _ff_start = time.time()
    # 2026-10-12 就绪判定加固(根因: PVC 主连 10-12 09:38 冷启动假金叉事故):
    # 旧逻辑只看"最后一根 bar 有效"(_kline_ready) —— 部分填充的序列末根总是有效,
    # 于是带病继续算, MACD 被种子 EMA 主导(DIF=42.23 vs 真实 27.64)产出假信号并落库。
    # 新判定: 末根有效 且 (首根也有效 且 (根数达到 count 或 根数连续 0.4s 不再增长))。
    #   - 首根有效: 防天勤 NaN 头部填充(未下载的历史行)被当成已就绪;
    #   - 根数达标/稳定: 防只下了最近几十根(短序列种子误差)被当成完整历史。
    # 未就绪 = 返回 None(宁缺勿假), 由调用方下轮重试 —— 冷启动前几轮跳过, 焐热后自然恢复。
    prev_len = -1
    stable_at = None
    ready = False
    _ff_base = -1          # 快速失败的基准根数(连续不增长则放弃)
    _ff_base_at = 0.0      # 基准根数的建立时刻
    # 🔴 [PM] 临时诊断: 就绪循环的退出原因(跑完必须拆)
    _pm_diag = {"rounds": 0, "ready_ever": 0, "last_len": 0, "last_head": None,
                "last_ready": None, "last_dt": None}
    while time.time() < deadline:
        if PM_PROBE_DIAG:
            _pm_diag["rounds"] += 1
            _pm_diag["last_len"] = len(k)
            try:
                _pm_diag["last_dt"] = float(k["datetime"].iloc[-1])
            except Exception:
                _pm_diag["last_dt"] = None
            try:
                _pm_diag["last_head"] = float(k["datetime"].iloc[0]) > 0
            except Exception:
                _pm_diag["last_head"] = None
        # 🔴 快速失败: 对象【一根数据都没有】(len<=0)且已超过 FAST_FAIL_SEC -> 立刻放弃
        #   (僵尸对象: 天勤建得出来但永远不填数据, 等满 15 秒只是白等)
        if _fast_fail > 0 and len(k) <= 0 and (time.time() - _ff_start) >= _fast_fail:
            if PM_PROBE_DIAG:
                print("[PMD] fast_fail_empty sym=%s dur=%s count=%s rounds=%d" % (
                    symbol, duration, count, _pm_diag["rounds"]), flush=True)
            return None, real
        # 🔴 快速失败(有数据但停滞): 根数【不再增长】且【末根已有效】且超过 FAST_FAIL_SEC
        #   -> 放弃。判据为什么要求"末根已有效":
        #     * 末根【无效】+ 根数停滞 = 可能在等"刚收盘的那一根"(天勤收盘后才推) ->
        #       这是合法等待(test_fetch_ready 场景 C 就是这种, 必须等满 deadline), 不能误伤;
        #     * 末根【已有效】+ 根数停滞 = 天勤该给的都给了, 继续等也不会变 -> 可以放弃。
        #   这样不会误伤真正在填充的冷启动对象(len 在涨 -> 基准持续刷新 -> 不触发)。
        if _fast_fail > 0 and _ff_base < 0 and len(k) > 0:
            _ff_base = len(k)
            _ff_base_at = time.time()
        elif _fast_fail > 0 and _ff_base > 0 and len(k) != _ff_base:
            _ff_base = len(k)
            _ff_base_at = time.time()
        elif (_fast_fail > 0 and _ff_base > 0
              and (time.time() - _ff_base_at) >= _fast_fail
              and (slot._kline_ready(k) or count >= 1000)):
            # 🔴 count>=1000 的额外放行: 大 count(生产 day 用 2000 根) + 末根长时间无效 ->
            #   日线不像分钟线那样"等收盘那根", 天勤该给的早给了 -> 继续等没有意义。
            #   阈值 1000 是为了不影响小 count 场景(test_fetch_ready 用 count=300,
            #   它的"末根无效=等收盘"是合法等待, 仍走满 deadline)。
            if PM_PROBE_DIAG:
                print("[PMD] fast_fail_stalled sym=%s dur=%s count=%s rounds=%d "
                      "len=%d ready=%s" % (symbol, duration, count, _pm_diag["rounds"],
                                           len(k), slot._kline_ready(k)), flush=True)
            return None, real
        if _ready_chk(k):
            if PM_PROBE_DIAG:
                _pm_diag["ready_ever"] += 1
                _pm_diag["last_ready"] = True
            cur = len(k)
            # 首根有效性: datetime 必须有; close 有则必须 >0, 取不到该列则不强求
            # (个别周期无 close 列, 不能因取不到就永久判"未就绪"把该标的饿死)
            try:
                head_ok = float(k["datetime"].iloc[0]) > 0
                try:
                    head_ok = head_ok and float(k["close"].iloc[0]) > 0
                except Exception:
                    pass
            except Exception:
                head_ok = False
            if cur >= count and head_ok:
                ready = True
                break
            # 🔴 [2026-10-20 18:25 关键修复] 【有效根数够种子】的替代就绪路径。
            #   问题: cur >= count 要求"对象里真的有 count 根数据", 但天勤对【历史天然不足】
            #     的合约只会填一部分, 其余是永久 NaN 占位 —— 实测真实合约 SHFE.ag2701 请求
            #     2000 根日线, 天勤只填 181 根(它上市才 181 个交易日), 剩下 1819 根 NaN。
            #     于是 `cur >= count` 恒 False(而 len 恒为 2000, 因为 NaN 也占位) ->
            #     老判据永远不成立 -> 每只干等 INGEST_WAIT_SEC(15 秒) -> 87 只 x 15 秒
            #     = 22 分钟且一根 bar 都写不进去(实锤 18:10 生产日志 49/87 只全是 ingest_none)。
            #   修法: 增加一条【并列】就绪路径, 判据 = 末根有效 且 【有效根数 >= 45】
            #     (45 = MACD(12,26,9) 种子纪律, 与 scan_store.MIN_BARS / kline_store.MACD_SEED_MIN 同源)
            #     且 【根数已稳定 1.5 秒】。
            #   为什么这不削弱 PVC 假金叉防护(2026-09-12 事故):
            #     * PVC 事故的根因是"序列【正在下载】, 末根有效但历史没下完" -> 根数在【增长】;
            #       本路径要求"根数已稳定 1.5 秒", 下载中的对象永远不满足 -> 防护完好。
            #     * 历史天然不足(根数恒定)与"下载中"(根数在涨)由此【可区分】——
            #       这正是原代码"稳定判定"分支的设计意图, 只是原来只作为
            #       `cur >= count` 失败后的兜底, 而 count 永不满足时它也被 head_ok 卡住。
            #   老判据一行未改, 两条路径并列; 老的先成立则走老的(行为完全不变)。
            _eff = _effective_rows(k)
            if _eff >= MACD_SEED_MIN and cur == prev_len:
                if stable_at is None:
                    stable_at = time.time()
                if time.time() - stable_at >= 1.5:
                    ready = True
                    if PM_PROBE_DIAG:
                        print("[PMD] ready_by_effective sym=%s dur=%s count=%s eff=%d "
                              "len=%d" % (symbol, duration, count, _eff, cur), flush=True)
                    break
            else:
                stable_at = None
            # 稳定判定: 根数连续不变 = 天勤下载已停。
            #   head_ok 时 0.4s(原行为, 不变); 否则仅 allow_short_history 走 1.5s
            #   (该标的历史就这么多, 首根永远填不上, 见函数 docstring 的说明)。
            stable_need = 0.4 if head_ok else (1.5 if allow_short_history else 0)
            if stable_need and cur == prev_len:
                if stable_at is None:
                    stable_at = time.time()
                if time.time() - stable_at >= stable_need:
                    ready = True
                    break
            else:
                stable_at = None
            prev_len = cur
        time.sleep(0.1)
    if not ready:
        # 🔴 [PM] 临时诊断: 为什么没就绪(跑完必须拆)
        if PM_PROBE_DIAG:
            print("[PMD] not_ready sym=%s dur=%s count=%s rounds=%d ready_ever=%d "
                  "last_len=%d last_head=%s last_ready=%s last_dt=%s" % (
                      symbol, duration, count, _pm_diag["rounds"],
                      _pm_diag["ready_ever"], _pm_diag["last_len"],
                      _pm_diag["last_head"], _pm_diag["last_ready"],
                      _pm_diag["last_dt"]), flush=True)
        return None, real
    df = _df_from_kline(k, count)
    if df is None:
        return None, real
    return df, real


def _df_from_kline(k, count):
    """天勤 Kline 对象 -> DataFrame(最多 count 行, 丢弃 close<=0 的行)。失败返回 None。

    抽自 _fetch_kline_df 原逻辑, 供「单发」与「批量」两条取数路径共用, 避免口径漂移。
    """
    try:
        # 天勤 K 线持仓量列名为 close_oi / open_oi(非 open_interest)
        oi = _kcol(k, "open_interest") or _kcol(k, "close_oi") or _kcol(k, "open_oi")
        data = {
            "datetime": _kcol(k, "datetime"),
            "open": _kcol(k, "open"),
            "high": _kcol(k, "high"),
            "low": _kcol(k, "low"),
            "close": _kcol(k, "close"),
            "volume": _kcol(k, "volume"),
        }
        if any(v is None for v in data.values()):
            raise ValueError("K线基础字段缺失")
        if oi is not None:
            data["open_interest"] = oi
        df = pd.DataFrame(data)
    except Exception:
        # 某些合约/周期不含 open_interest 列, 退化为无持仓量
        try:
            df = pd.DataFrame({
                "datetime": _kcol(k, "datetime"),
                "open": _kcol(k, "open"),
                "high": _kcol(k, "high"),
                "low": _kcol(k, "low"),
                "close": _kcol(k, "close"),
                "volume": _kcol(k, "volume"),
            })
        except Exception:
            return None
    try:
        df = df[df["close"] > 0].copy()
    except Exception:
        return None
    return df.tail(count).reset_index(drop=True)


def fetch_kline_df_batch(slot, symbols, duration, count, wait=25.0):
    """[2026-09-21 筛选提速] 批量取多标的 K 线 df(同一 duration/count)。

    返回 {symbol: df or None}。与 _fetch_kline_df 的差别只在"取":
    一次性批量登记 -> 主线程同一轮全部创建 -> 统一等就绪, 使天勤往返重叠。
    """
    syms = [str(s) for s in (symbols or [])]
    if not syms:
        return {}
    if slot is None or getattr(slot, "client", None) is None or slot.client.api is None:
        return {s: None for s in syms}
    specs = [(s, duration, count, None) for s in syms]
    try:
        objs = slot.request_kline_objs_batch(specs, wait=wait)
    except Exception as e:
        print("[批量K线] 批量登记失败:", str(e)[:120])
        return {s: None for s in syms}
    out = {}
    pending = []
    for sp in specs:
        obj = objs.get(sp)
        if obj is None:
            out[sp[0]] = None
        else:
            pending.append((sp, obj))
    deadline = time.time() + max(2.0, float(wait))
    while pending and time.time() < deadline:
        left = []
        for sp, obj in pending:
            try:
                if slot._kline_ready(obj):
                    out[sp[0]] = _df_from_kline(obj, count)
                else:
                    left.append((sp, obj))
            except Exception:
                out[sp[0]] = None
        pending = left
        if pending:
            time.sleep(0.08)
    for sp, obj in pending:      # 超时未就绪: 不阻塞整批, 该只记 None(下一轮/明天会补)
        out[sp[0]] = None
    return out


def _derive_period_df(src_df, period):
    """天勤 K 线序列 -> 派生周期 df(自然时钟 floor / 日历重采样), 与 scan_store 同口径。

    用于【补扫】独立会话: 那里拿不到仓库, 只能在天勤内存序列上本地派生。
    🔴 分钟线分桶规则 = 自然时钟向下取整(休市自然断桶, 末桶不足也成柱)——
       实测 au2612 15m/30m/60m 与天勤直取 bar_time+OHLC 逐根 100% 一致
       (tmp/probe_derive_v3.py); 周/月/季沿用 _resample_daily 的 resample 口径。
    输入/输出列与 _fetch_kline_df 一致(datetime = UTC 纳秒 int64)。
    """
    if src_df is None or len(src_df) == 0:
        return None
    try:
        d = src_df.copy()
        d = d[d["datetime"] > 0]
        if d.empty:
            return None
        loc = _dt_local(d["datetime"])
        agg_map = {"open": "first", "high": "max", "low": "min",
                   "close": "last", "volume": "sum"}
        if "open_interest" in d.columns:
            agg_map["open_interest"] = "last"
        secs = {"15m": 900, "30m": 1800, "60m": 3600}.get(period)
        if secs:
            # 自然时钟向下取整: 用本地墙钟的"日内时刻"做 floor, 跨日边界由日期部分保证
            step = pd.Timedelta(seconds=secs)
            d["_k"] = loc.dt.floor(step)
        else:
            freq = {"week": "W", "month": "MS", "quarter": "QS"}.get(period)
            if not freq:
                return d
            d["_k"] = loc.dt.floor(freq)
        agg = (d.set_index("_k").resample(pd.Timedelta(seconds=secs) if secs else
                                           {"week": "W", "month": "MS", "quarter": "QS"}[period])
                .agg(agg_map).dropna(subset=["close"]))
        if period == "week":
            # pandas 'W' = 周日结束, 减 6 天对齐到中国习惯的周一(同 _resample_daily)
            agg.index = agg.index - pd.Timedelta(days=6)
        agg = agg.reset_index()
        agg["datetime"] = agg["_k"].dt.tz_convert("UTC").astype("int64")
        cols = ["datetime", "open", "high", "low", "close", "volume"]
        if "open_interest" in agg.columns:
            cols.append("open_interest")
        return agg[cols].dropna(subset=["close"])
    except Exception as e:
        print(f"[派生] {period} 派生失败(退回源序列): {e}")
        return src_df


def _resample_daily(slot, symbol, freq, count, end_dt=None):
    """周/月线: 拉日线后重采样, 规避天勤 >86400 周期的限制。end_dt 用于历史翻页。"""
    _freq_mult = {"W": 7, "MS": 30, "QS": 90}
    daily_count = min(2000, count * _freq_mult.get(freq, 30))  # 提高到 2000 以支持周/月/季线"加载更早"
    df, real = _fetch_kline_df(slot, symbol, 86400, daily_count, end_dt=end_dt)
    if df is None or df.empty:
        return df, real
    try:
        # UTC -> 北京时间索引, 重采样按北京时间自然日历
        df["dt"] = _dt_local(df["datetime"])
        df = df.set_index("dt")
        agg_map = {
            "open": "first", "high": "max", "low": "min",
            "close": "last", "volume": "sum",
        }
        if "open_interest" in df.columns:
            agg_map["open_interest"] = "last"
        agg = df.resample(freq).agg(agg_map).dropna(subset=["close"])
        if freq.upper().startswith("W"):
            # pandas 'W' 默认按"周日=该周结束日"标记(美式): 本周(周一~周五)会被标成下一个周日,
            # 如 8/24~8/28 那周标成 2026-08-30(周日)。中国习惯以周一为一周起点:
            # 标签 -6 天对齐到该周周一 (2026-08-30周日 -> 2026-08-24周一)。
            agg.index = agg.index - pd.Timedelta(days=6)
        agg = agg.tail(count).reset_index()
        # 翻页需要 UTC 纳秒, 转回 UTC 后取 int64
        agg["datetime"] = agg["dt"].dt.tz_convert("UTC").astype("int64")
        return agg, real
    except Exception:
        # 2026-10-12: 重采样失败 = 返回 None, 绝不回退原始日线 df!
        # 事故实锤: 冷启动部分填充序列让 resample 抛异常, 旧兜底把"日线短序列"当月/季线用,
        # month/quarter 扫描 MACD 全错且与 day 扫描 DIF 逐位相同(同源垃圾) -> 25 条假信号落库。
        return None, real


def _resample_60m_std(df):
    """把 30 分钟 df 合成为标准 A 股 60 分钟柱(一天 4 根)。

    归并规则(与主流看盘一致): 细 bar 的【起始时刻】落在某段 [start, end) 内 → 归入该 end 柱。
        09:30 / 10:00 -> 10:30      10:30 / 11:00 -> 11:30
        13:00 / 13:30 -> 14:00      14:00 / 14:30 -> 15:00
    边界必须用严格小于(<): 写成 <= 会把下一段的头一根并进来(实测差 2.5 点)。

    输出列与 _fetch_kline_df 完全一致(datetime = UTC 纳秒 int64), 上层可无差别使用。
    """
    if df is None or df.empty:
        return df
    d = df.copy()
    try:
        loc = _dt_local(d["datetime"])
        mins = loc.dt.hour * 60 + loc.dt.minute
        day = loc.dt.strftime("%Y-%m-%d")
        seg = pd.Series(-1, index=d.index, dtype="int64")
        for end_min, start_min in _STD60_SEGMENTS:
            seg[(mins >= start_min) & (mins < end_min)] = end_min
        d = d.assign(_seg=seg.values, _day=day.values)
        d = d[d["_seg"] > 0]
        if d.empty:
            return d
        agg_map = {"open": "first", "high": "max", "low": "min",
                   "close": "last", "volume": "sum"}
        if "open_interest" in d.columns:
            agg_map["open_interest"] = "last"
        g = d.groupby(["_day", "_seg"], sort=True).agg(agg_map).reset_index()
        # 柱标签 = 该段结束边界(北京时间) -> 转回 UTC 纳秒
        labstr = (g["_day"] + " " + (g["_seg"] // 60).astype(int).astype(str).str.zfill(2)
                  + ":" + (g["_seg"] % 60).astype(int).astype(str).str.zfill(2))
        lab = pd.to_datetime(labstr, format="%Y-%m-%d %H:%M").dt.tz_localize("Asia/Shanghai")
        g["datetime"] = lab.dt.tz_convert("UTC").astype("int64")
        cols = ["datetime", "open", "high", "low", "close", "volume"]
        if "open_interest" in g.columns:
            cols.append("open_interest")
        return g[cols]
    except Exception:
        return df


def _fetch_kline_60m_std(slot, symbol, count, end_dt=None):
    """A股/指数/股指期货 60 分钟【标准交易时段口径】(4 根/天): 取 30 分钟源后重采样。

    与 _fetch_kline_df 同签名、同返回结构, 供 stock_tech / stock_kline 直接替换调用。
    end_dt(历史翻页) 暂不支持合成 —— 传了就退回天勤原生 3600s, 保持旧行为不变。
    """
    if end_dt is not None:
        return _fetch_kline_df(slot, symbol, 3600, count, end_dt=end_dt)
    src_dur, src_cnt = kline_source_spec(symbol, 3600, count)
    sdf, real = _fetch_kline_df(slot, symbol, src_dur, src_cnt)
    if sdf is None or sdf.empty:
        return sdf, real
    agg = _resample_60m_std(sdf)
    if agg is None or getattr(agg, "empty", True):
        return sdf, real
    return agg.tail(count).reset_index(drop=True), real


def _ma(series, n):
    if len(series) < n:
        return [None] * len(series)
    vals = series.rolling(n, min_periods=n).mean().round(4)
    return [None if pd.isna(v) else float(v) for v in vals]


def _build_kline_payload(slot, symbol, period, req_count=None, end_dt=None):
    cfg = PERIODS.get(period, PERIODS[DEFAULT_PERIOD])
    count = int(req_count) if req_count else cfg["count"]
    if cfg["freq"]:
        df, real = _resample_daily(slot, symbol, cfg["freq"], count, end_dt=end_dt)
    elif cfg["duration"] == 3600 and uses_ashare_60m_sessions(symbol):
        # 60m 标准交易时段口径(4 根/天): A股/指数/股指期货统一走 30m 合成,
        # 与 stock_tech / stock_kline 同一口径(2026-09-15 用户裁定)。
        df, real = _fetch_kline_60m_std(slot, symbol, count, end_dt=end_dt)
    else:
        df, real = _fetch_kline_df(slot, symbol, cfg["duration"], count, end_dt=end_dt)
    if df is None or df.empty:
        return {"ok": False, "error": "暂无K线数据(可能该周期无行情或未订阅)", "symbol": symbol, "period": period}

    # 实时报价(先取最新价, 用于拼接最后一根 K 线)
    quote = {"last": None, "pre_close": None, "change": None, "change_pct": None}
    try:
        q = slot.client.get_quote(symbol)
        last = _r(getattr(q, "last_price", None))
        pre = _r(getattr(q, "pre_close", None))
        if last is not None:
            quote["last"] = last
            if pre and pre > 0:
                quote["pre_close"] = pre
                quote["change"] = round(last - pre, 4)
                quote["change_pct"] = round((last - pre) / pre * 100, 2)
    except Exception:
        last = None
        pass

    # 把最新 tick 价拼到最后一根 forming bar, 实现"图表最右侧随行情跳动"
    if last is not None and len(df) > 0:
        try:
            last_close = float(df["close"].iloc[-1])
            if last_close > 0:
                df.at[df.index[-1], "close"] = last
                df.at[df.index[-1], "high"] = max(float(df["high"].iloc[-1]), last)
                df.at[df.index[-1], "low"] = min(float(df["low"].iloc[-1]), last)
        except Exception as e:
            print(f"[K线实时拼接] {symbol} 更新尾柱失败: {e}")

    # 时区转换: UTC -> 北京时间显示
    df["dt"] = _dt_local(df["datetime"])
    categories = [d.strftime(cfg["fmt"]) for d in df["dt"]]
    kline = [[
        _r(o), _r(c), _r(l), _r(h)
    ] for o, c, l, h in zip(df["open"], df["close"], df["low"], df["high"])]
    volume = [_r(v) for v in df["volume"]]
    close = df["close"].astype(float)
    ma5 = _ma(close, 5)
    ma10 = _ma(close, 10)
    ma20 = _ma(close, 20)
    ma60 = _ma(close, 60) if len(close) >= 60 else [None] * len(close)

    # 全部技术指标 (纯 numpy/pandas, 毫秒级)
    ind = indicators.compute_all(df)

    # 形态识别: 支撑/压力位 + 顶/底背离 (基于 K 线 + 指标序列)
    try:
        analysis = ta_patterns.analyze(df, ind, order=3, lookback=150)
    except Exception as e:
        analysis = {"support": [], "resistance": [], "divergences": [], "macd_crosses": [], "error": str(e)}

    return {
        "ok": True,
        "symbol": symbol,
        "real_symbol": real,
        "period": period,
        "period_label": cfg["label"],
        "loaded_count": len(df),  # 实际加载的历史根数(供前端"加载更早"判断)
        "categories": categories,
        "kline": kline,
        "volume": volume,
        "ma5": ma5, "ma10": ma10, "ma20": ma20, "ma60": ma60,
        **ind,   # 注入 Bollinger/MACD/RSI/KDJ/ATR/CCI/OBV/VR/VROC/WVAD/PVT/AD/量比/持仓量/日增仓
        "quote": quote,
        "analysis": analysis,   # 支撑/压力位 + 顶/底背离
        # 翻页拼接用: 原始 datetime(纳秒) + 当前窗口最早一根时间 + 是否还有更早数据
        "datetimes": [int(x) for x in df["datetime"].tolist()],
        "earliest_dt": int(df["datetime"].iloc[0]) if len(df) else None,
        "has_more": len(df) >= count,   # 返回满 count 根 => 大概率还有更早(可继续翻)
        "note": "",
    }


def _r(v):
    try:
        if v is None:
            return None
        v = float(v)
        if np.isnan(v) or np.isinf(v):
            return None
        return round(v, 4)
    except Exception:
        return None


# ==================== 实时行情列表 ====================

def _quote_payload(symbols, slot, wait_ready=True):
    """批量获取主连合约实时行情。先登记订阅, 等待轮询线程 push 数据后从缓存读取。
    返回 {ok, updated_at, count, quotes:[...]}。"""
    if slot is None or slot.client is None or slot.client.api is None:
        return {"ok": False, "error": "未分配有效账户", "quotes": []}
    if not symbols:
        return {"ok": True, "updated_at": datetime.now().strftime("%H:%M:%S"), "count": 0, "quotes": []}

    # 登记订阅(真正 get_quote 由主线程订阅注册循环执行)
    slot.ensure_subscribed(symbols)

    quotes = []
    # warm=1 首次加载: 耐心等数据到达(HTTP 30s 超时内); warm=0 定时刷新: 直接读缓存
    deadline = time.time() + (8.0 if wait_ready else 0.3)
    min_ready = max(10, len(symbols) * 2 // 3) if wait_ready else 1
    got_set = set()
    _ready_since = None   # 达到 min_ready 的时刻(用于"达标后再等一个短收敛窗口即返回")
    while time.time() < deadline:
        try:
            # 请求线程不能自己调 wait_update, 直接读轮询线程已写入的缓存
            cached = slot.get_quotes()
            cached_map = {q.get("symbol"): q for q in cached if q.get("symbol")}
            for sym in symbols:
                if sym in cached_map and sym not in got_set:
                    q = cached_map[sym]
                    if q.get("last_price", 0) > 0:
                        got_set.add(sym)
                        quotes.append(q)
            # 非 warm 模式直接返回; warm 模式拿到全部或足够数量再提前退出
            if not wait_ready:
                break
            if len(got_set) >= len(symbols):
                break
            # 2026-09-20 修复(首屏卡顿实锤): 旧逻辑只在【全部就绪】或【达标且已熬到
            # deadline-1s】才退出, 而主连里总有"无权限/休市无快照"的合约永远拿不到
            # last_price>0, 于是 len(got_set) 永远 < len(symbols) -> 首屏恒定干等约 7s。
            # 实测: 缓存已有 82 条时 quotes?warm=1 耗时 7.18s, 同一时刻 warm=0 仅 0.05s。
            # 现改为: 达到 min_ready(2/3) 后再等 0.4s 收敛窗口即返回, 剩余由前端 300ms 轮询补齐。
            if len(got_set) >= min_ready:
                if _ready_since is None:
                    _ready_since = time.time()
                elif time.time() - _ready_since >= 0.4:
                    break
        except Exception:
            pass
        time.sleep(0.2)

    # 补全未取到的合约(占位, 前端显示 "—")
    missing = [sym for sym in symbols if sym not in got_set]
    return {
        "ok": True,
        "updated_at": datetime.now().strftime("%H:%M:%S"),
        "count": len(quotes),
        "total": len(symbols),
        "missing": missing,
        "quotes": quotes,
    }


def _enrich_change(q):
    """给 quote 补上 change / change_pct / amplitude, 统一字段名方便前端渲染。"""
    last = float(q.get("last_price") or 0)
    pre_settlement = float(q.get("pre_settlement") or 0)
    if last > 0 and pre_settlement > 0:
        q["change"] = round(last - pre_settlement, 4)
        q["change_pct"] = q.get("pct_change") if q.get("pct_change") is not None else round((last - pre_settlement) / pre_settlement * 100, 2)
    else:
        q["change"] = None
        q["change_pct"] = None
    high = float(q.get("high") or 0)
    low = float(q.get("low") or 0)
    if high > 0 and low > 0 and pre_settlement > 0:
        q["amplitude"] = round((high - low) / pre_settlement * 100, 2)
    else:
        q["amplitude"] = None
    return q


# ==================== HTML / CSS ====================

_FK_STYLE = '''
<style>
.period-bar{display:flex;gap:6px;align-items:center;flex-wrap:wrap;margin:10px 0}
.period-bar button{padding:6px 14px;background:var(--surface);border:1px solid var(--border);color:var(--muted);border-radius:6px;cursor:pointer;font-size:13px}
.period-bar button.active{background:var(--accent);color:#05101c;border-color:var(--accent);font-weight:700}
.algo-sel{margin-left:auto;padding:6px 10px;background:#0d1424;border:1px solid var(--border);color:var(--text);border-radius:6px;font-size:13px}
.quote-bar{display:flex;gap:18px;flex-wrap:wrap;align-items:center;padding:10px 14px;background:var(--surface2);border:1px solid var(--border);border-radius:8px;margin-bottom:12px}
.quote-bar .q-item{font-size:13px;color:var(--muted)}
.quote-bar .q-val{font-size:18px;font-weight:700;margin-left:6px}
.up{color:var(--up)} .down{color:var(--down)}
#fkChartWrap{width:100%;background:var(--surface);border:1px solid var(--border);border-radius:8px;overflow:hidden;position:relative}
#fkChartWrap > #fkChart{width:100%;border:none;border-radius:0}
#fkDrawCanvas{position:absolute;left:0;top:0;width:100%;height:100%;pointer-events:none;z-index:6}
.placeholder-note{margin-top:12px;padding:10px 14px;background:rgba(45,212,255,.08);border:1px solid rgba(45,212,255,.3);border-radius:8px;color:var(--muted);font-size:13px}
.fk-draw-btn{margin-left:10px;padding:6px 14px;background:#13202f;border:1px solid #2a3a4d;color:#9fb3c8;border-radius:6px;cursor:pointer;font-size:13px}
.fk-draw-btn:hover{border-color:var(--accent)}
.fk-tipchk{display:inline-flex;align-items:center;gap:6px;margin-left:10px;padding:5px 10px;background:#13202f;border:1px solid #2a3a4d;border-radius:6px;color:#9fb3c8;font-size:12px;cursor:pointer;user-select:none;white-space:nowrap}
.fk-tipchk:hover{border-color:var(--accent)}
.fk-tipchk input{margin:0;accent-color:var(--accent);cursor:pointer}
.fk-tipchk input:checked + span{color:var(--accent)}
.fk-draw-panel{position:absolute;z-index:30;right:14px;top:54px;width:232px;background:rgba(13,22,38,.97);border:1px solid var(--border);border-radius:10px;box-shadow:0 10px 30px rgba(0,0,0,.5);padding:10px;display:none}
.fk-draw-panel.show{display:block}
.fk-draw-panel h4{margin:0 0 6px;font-size:13px;color:var(--accent)}
.fk-draw-tools{display:grid;grid-template-columns:repeat(4,1fr);gap:6px;margin-bottom:8px}
.fk-draw-tool{background:#13202f;border:1px solid #2a3a4d;color:#cfe3f5;border-radius:5px;padding:6px 0;text-align:center;font-size:12px;cursor:pointer}
.fk-draw-tool:hover{border-color:var(--accent)}
.fk-draw-tool.active{background:var(--accent);color:#06121f;border-color:var(--accent)}
.fk-draw-colors{display:flex;gap:6px;margin-bottom:8px}
.fk-draw-color{width:18px;height:18px;border-radius:50%;cursor:pointer;border:2px solid transparent}
.fk-draw-color.active{border-color:#fff}
.fk-draw-actions{display:flex;gap:6px}
.fk-draw-actions button{flex:1;padding:5px 0;background:#13202f;border:1px solid #2a3a4d;color:#cfe3f5;border-radius:5px;cursor:pointer;font-size:12px}
.fk-draw-actions button:hover{border-color:var(--accent)}
/* ===== 全市场监控悬浮面板（底部抽屉） ===== */
/* ===== 全市场监控底部抽屉 ===== */
#fkScanFloat{position:fixed;right:16px;bottom:16px;z-index:40;max-width:520px;min-width:64px;transition:all .25s ease}
#fkScanFloat .fk-scan-toggle{padding:10px 18px;background:var(--accent);color:#05101c;border-radius:50px;font-weight:700;font-size:13px;cursor:pointer;box-shadow:0 4px 14px rgba(0,0,0,.4);border:none}
#fkScanFloat .fk-scan-panel{position:fixed;left:0;right:0;bottom:0;height:0;background:#0b1220;border-top:1px solid var(--border);box-shadow:0 -8px 30px rgba(0,0,0,.55);display:flex;flex-direction:column;overflow:hidden;transition:height .28s cubic-bezier(.25,.8,.25,1);z-index:60}
#fkScanFloat.expanded .fk-scan-panel{height:70vh}
#fkScanFloat.expanded .fk-scan-toggle{display:none}
#fkScanFloat .fk-scan-resizer{height:8px;background:#13202f;border-top:1px solid var(--border);border-bottom:1px solid #0b1220;cursor:row-resize;display:flex;align-items:center;justify-content:center;flex-shrink:0;transition:background .15s}
#fkScanFloat .fk-scan-resizer:hover{background:#1a2a3b}
#fkScanFloat .fk-scan-resizer::before{content:"";width:40px;height:3px;background:#2a3a4d;border-radius:2px}
#fkScanFloat .fk-scan-body{display:flex;flex:1;overflow:hidden}
#fkScanFloat .fk-scan-half{flex:1;min-width:0;display:flex;flex-direction:column;border-right:1px solid var(--border)}
#fkScanFloat .fk-scan-half:last-child{border-right:none}
#fkScanFloat .fk-scan-half .fk-scan-section-title{flex-shrink:0}
#fkScanFloat .fk-scan-half .fk-scan-result{flex:1;overflow:auto}
.fk-scan-head{display:flex;justify-content:space-between;align-items:center;gap:8px 12px;flex-wrap:wrap;padding:10px 18px;background:#0d1524;border-bottom:1px solid var(--border)}
.fk-scan-head h4{margin:0;font-size:15px;color:var(--text);display:flex;align-items:center;gap:8px;white-space:nowrap;flex-shrink:0}
.fk-scan-head .fk-scan-head-right{display:flex;align-items:center;gap:12px;flex-shrink:0}
.fk-scan-head .fk-scan-close{padding:5px 14px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:5px;font-size:12px;cursor:pointer;white-space:nowrap}
.fk-scan-head .fk-scan-close:hover{background:#1a2a3b;border-color:var(--accent);color:var(--accent)}
.fk-scan-head .fk-scan-count{font-size:12px;color:var(--muted)}
.fk-scan-head .fk-scan-count b{color:var(--text);font-weight:600;margin:0 4px}
/* [2026-11-16] 头部窄屏防挤压: 模式按钮/开关强制不换行不收缩, 提示文字省略号; 放不下时整块换行而非把中文压成竖排 */
.fk-scan-mode{display:inline-flex;gap:0;border:1px solid #2a3a4d;border-radius:6px;overflow:hidden;flex-shrink:0;white-space:nowrap}
.fk-scan-mode .fk-mode-btn{padding:5px 14px;font-size:12px;line-height:1.5;background:#0d1524;color:var(--muted);border:none;cursor:pointer;font-weight:600;white-space:nowrap;flex-shrink:0}
.fk-scan-mode .fk-mode-btn.active{background:var(--accent);color:#05101c}
/* [2026-11-16] 标注优先排序开关: 未选=灰星弱显, 选中=红星+高亮底 */
.fk-marksort-toggle{display:inline-flex;align-items:center;gap:4px;margin-left:10px;padding:5px 10px;font-size:12px;font-weight:600;color:var(--muted);border:1px solid #2a3a4d;border-radius:6px;cursor:pointer;white-space:nowrap;user-select:none;background:#0d1524;flex-shrink:0}
.fk-marksort-toggle .star{color:#44506b}
.fk-marksort-toggle.on{color:var(--up);border-color:var(--up);background:rgba(239,68,68,.1)}
.fk-marksort-toggle.on .star{color:var(--up);text-shadow:0 0 7px rgba(239,68,68,.55)}
.fk-marksort-toggle input{accent-color:var(--up);cursor:pointer;margin:0}
/* [2026-10-15] 工具栏周期多选(下拉折叠): 勾选即过滤下方信号表(只影响显示, 后台仍全量抓取) */
.fk-toolbar-periods{position:relative;display:inline-block;margin:0 8px;vertical-align:middle}
.fk-toolbar-periods .fk-tp-trigger{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;background:#0d1524;border:1px solid #2a3a4d;border-radius:6px;color:var(--text);cursor:pointer;font-size:12px;line-height:1.6;white-space:nowrap}
.fk-toolbar-periods .fk-tp-trigger:hover{border-color:var(--accent)}
.fk-toolbar-periods.open .fk-tp-trigger{border-color:var(--accent);color:var(--accent)}
.fk-toolbar-periods .fk-tp-label{color:var(--muted);font-size:11px}
.fk-toolbar-periods .fk-tp-summary{max-width:220px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-weight:600}
.fk-toolbar-periods .fk-tp-arrow{font-size:10px;color:var(--muted)}
.fk-toolbar-periods .fk-tp-drop{position:absolute;z-index:60;top:calc(100% + 4px);left:0;min-width:230px;max-width:320px;padding:7px;background:#101a2b;border:1px solid #2a3a4d;border-radius:6px;box-shadow:0 8px 22px rgba(0,0,0,.5)}
.fk-toolbar-periods .fk-tp-list{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:4px}
.fk-toolbar-periods .fk-tp-chk{display:inline-flex;align-items:center;justify-content:center;gap:3px;padding:4px 6px;background:#13202f;border:1px solid #2a3a4d;border-radius:4px;font-size:11px;color:var(--muted);cursor:pointer;user-select:none;white-space:nowrap}
.fk-toolbar-periods .fk-tp-chk input{width:12px;height:12px;cursor:pointer;margin:0}
.fk-toolbar-periods .fk-tp-chk.on{border-color:var(--accent);color:var(--accent)}
.fk-toolbar-periods .fk-tp-acts{display:flex;gap:6px;margin-top:6px;padding-top:6px;border-top:1px solid #223247}
.fk-toolbar-periods .fk-tp-all,.fk-toolbar-periods .fk-tp-none{flex:1;padding:3px 8px;font-size:11px;background:#13202f;border:1px solid #2a3a4d;border-radius:4px;color:var(--muted);cursor:pointer}
.fk-toolbar-periods .fk-tp-all:hover,.fk-toolbar-periods .fk-tp-none:hover{border-color:var(--accent);color:var(--accent)}
.fk-scan-hist{display:flex;align-items:center;gap:8px;font-size:12px;color:var(--muted)}
.fk-scan-hist label{display:inline-flex;align-items:center;gap:4px}
.fk-scan-hist input[type=date]{font-size:12px;padding:3px 6px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:4px}
.fk-scan-modehint{padding:5px 18px;font-size:11px;color:var(--muted);background:#0b1220;border-bottom:1px solid var(--border)}
.fk-scan-modehint.history{color:#f0a020}
.fk-scan-empty.hist{color:#f0a020}
.fk-bt-summary{padding:6px 10px;font-size:12px;color:#f0a020;background:rgba(240,160,32,.08);border-bottom:1px solid #2a3a4d;white-space:nowrap;overflow-x:auto}
.fk-scan-ctrl{display:flex;gap:10px;align-items:center;padding:8px 18px;background:#0b1220;border-bottom:1px solid var(--border);flex-wrap:wrap}
.fk-scan-ctrl select,.fk-scan-ctrl input,.fk-scan-ctrl button{font-size:13px;padding:5px 10px;border-radius:5px;background:#13202f;border:1px solid #2a3a4d;color:var(--text)}
.fk-scan-ctrl button{cursor:pointer;background:var(--accent);color:#05101c;border-color:var(--accent);font-weight:600}
.fk-scan-ctrl button.running{background:#ef4444;color:#fff;border-color:#ef4444}
.fk-scan-ctrl .fk-scan-history{display:inline-flex;align-items:center;padding:5px 10px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:5px;text-decoration:none;font-size:13px;cursor:pointer}
.fk-scan-ctrl .fk-scan-history:hover{border-color:var(--accent);color:var(--accent)}
.fk-scan-tplbar,.fk-scan-toolbar{display:flex;align-items:center;gap:8px;padding:6px 18px;background:#0b1220;border-bottom:1px solid var(--border);flex-wrap:wrap}
.fk-scan-toolbar .fk-tpl-chips{flex:1;min-width:120px}
.fk-scan-toolbar select,.fk-scan-toolbar input,.fk-scan-toolbar button,.fk-scan-toolbar .fk-scan-history{padding:5px 10px;border-radius:5px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);font-size:13px}
.fk-scan-toolbar button{cursor:pointer;background:var(--accent);color:#05101c;border-color:var(--accent);font-weight:600}
.fk-scan-toolbar button.running{background:#ef4444;color:#fff;border-color:#ef4444}
.fk-tpl-chips{display:flex;gap:6px;flex:1;overflow-x:auto;min-width:0}
.fk-tpl-chip{padding:4px 12px;background:#13202f;border:1px solid #2a3a4d;color:var(--muted);border-radius:14px;font-size:12px;cursor:pointer;white-space:nowrap;user-select:none}
.fk-tpl-chip:hover{color:var(--text);border-color:var(--accent)}
.fk-tpl-chip.active{background:var(--accent);color:#05101c;border-color:var(--accent);font-weight:600}
.fk-tpl-hint{color:var(--muted);font-size:12px}
.fk-tpl-settings{padding:5px 12px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:14px;font-size:12px;text-decoration:none;white-space:nowrap}
.fk-tpl-settings:hover{border-color:var(--accent);color:var(--accent)}
.fk-tpl-select{padding:5px 10px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:5px;font-size:12px;cursor:pointer;max-width:200px}
.fk-tpl-select:hover{border-color:var(--accent)}
/* [2026-10-09] 非当前模板有数据 -> 左上角聚合提示 */
.fk-tpl-toast-wrap{position:fixed;left:14px;top:14px;z-index:9999;display:flex;flex-direction:column;gap:8px;max-width:300px}
.fk-tpl-toast{display:flex;align-items:center;gap:10px;padding:9px 13px;background:linear-gradient(135deg,#1e3a5f,#14263f);border:1px solid var(--accent);border-radius:8px;color:var(--text);font-size:13px;box-shadow:0 6px 20px rgba(0,0,0,.5);cursor:pointer;animation:fkTplToastIn .25s ease}
.fk-tpl-toast:hover{border-color:var(--violet)}
.fk-tpl-toast .t-ico{font-size:16px}
.fk-tpl-toast .t-msg b{color:var(--accent)}
@keyframes fkTplToastIn{from{opacity:0;transform:translateX(-12px)}to{opacity:1;transform:translateX(0)}}
.fk-cfg-toggle{padding:5px 10px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:5px;font-size:12px;cursor:pointer;white-space:nowrap}
.fk-cfg-toggle:hover{border-color:var(--accent);color:var(--accent)}
.fk-cfg-toggle.open{border-color:var(--accent);color:var(--accent)}
.fk-scan-config{background:#0b1220;border-bottom:1px solid var(--border)}
.fk-scan-config summary{display:none}
.fk-scan-config[open] .fk-scan-rules{border-bottom:1px solid var(--border)}
.fk-scan-rules{padding:8px 18px;max-height:150px;overflow:auto;border-bottom:1px solid var(--border)}
.fk-scan-rule{display:inline-flex;align-items:center;gap:8px;margin:0 14px 6px 0;font-size:13px;color:var(--text);white-space:nowrap}
.fk-scan-rule input[type=checkbox]{width:15px;height:15px;cursor:pointer}
.fk-scan-rule .fk-rule-name{min-width:auto}
.fk-scan-rule .fk-rule-params{display:flex;gap:6px;align-items:center;flex-wrap:wrap}
.fk-scan-rule .fk-rule-params label{color:var(--muted);font-size:11px}
.fk-scan-rule .fk-rule-params input{width:56px;padding:3px 5px;background:#0d1424;border:1px solid #2a3a4d;color:var(--text);border-radius:4px;font-size:11px}
.fk-scan-result{flex:1;overflow:auto;padding:0}
.fk-scan-table{width:100%;border-collapse:collapse;font-size:12px;color:var(--text)}
.fk-scan-table thead{position:sticky;top:0;z-index:2}
.fk-scan-table th{padding:6px 8px;background:#0d1524;border-bottom:1px solid var(--border);color:var(--muted);font-weight:600;text-align:left;white-space:nowrap}
.fk-scan-table td{padding:5px 8px;border-bottom:1px solid #16202e;vertical-align:middle}
/* 紧凑密度：进一步收紧行距与标题/工具栏内边距, 一屏显示更多行 */
#fkScanFloat.fk-compact .fk-scan-section-title{padding:4px 18px}
#fkScanFloat.fk-compact .fk-scan-toolbar{padding-top:4px;padding-bottom:4px}
#fkScanFloat.fk-compact .fk-scan-table th{padding:4px 8px;font-size:11px}
#fkScanFloat.fk-compact .fk-scan-table td{padding:3px 8px;font-size:11px}
#fkScanFloat.fk-compact .fk-scan-table .col-time{width:78px}
.fk-scan-table tbody tr:hover{background:#111d2b}
.fk-scan-table .col-num{width:40px;text-align:center;color:var(--muted)}
.fk-scan-table .col-time{width:90px;font-variant-numeric:tabular-nums;white-space:nowrap}
.fk-scan-table .col-sym{font-weight:600;color:var(--text);cursor:pointer}
/* [2026-11-05] 隐波百分位只显示在合约列 sub(天数后面), 不再单开一列占宽度 */
.fk-scan-table .col-sym .sub span{font-variant-numeric:tabular-nums;white-space:nowrap}
.fk-scan-table .col-sym:hover{color:var(--accent)}
.fk-scan-table .col-sym .sub{display:block;font-size:11px;color:var(--muted);font-weight:400}
/* [2026-10-12] 合约列: 交易所短码胶囊, 悬浮提示双代码, 点击复制(WH6 直接可敲的码) */
/* [2026-10-12] 合约代码悬浮提示: 平时不占版面, 悬停合约列浮现, 移开消失(用户裁定, 取代常驻胶囊) */
.fk-code-tip{position:fixed;left:0;top:0;z-index:99998;display:none;padding:6px 10px;border-radius:6px;background:#20242e;color:#e8e8e8;font-size:12px;line-height:1.7;box-shadow:0 4px 14px rgba(0,0,0,.45);white-space:nowrap}
.fk-code-tip b{color:var(--gold,#e8b339)}
.fk-code-tip .fk-tip-copy{margin-left:8px;padding:1px 8px;border-radius:4px;font-size:11px;font-weight:600;color:var(--gold,#e8b339);background:rgba(232,179,57,.12);border:1px solid rgba(232,179,57,.4);cursor:copy;user-select:none}
.fk-code-tip .fk-tip-copy:hover{background:rgba(232,179,57,.25)}
.fk-code-toast{position:fixed;left:50%;bottom:64px;transform:translateX(-50%);z-index:99999;padding:8px 18px;border-radius:8px;background:#2a2f3a;color:#fff;font-size:13px;box-shadow:0 4px 16px rgba(0,0,0,.4);pointer-events:none;transition:opacity .25s;opacity:0}
.fk-code-toast.show{opacity:1}
.fk-scan-table .col-dir{font-weight:700}
.fk-scan-table .col-dir.long{color:var(--up)}
.fk-scan-table .col-dir.short{color:var(--down)}
.fk-scan-table .col-price{font-variant-numeric:tabular-nums}
.fk-scan-table .col-change.up{color:#ff4d4f}
.fk-scan-table .col-change.down{color:#19c37d}
.fk-scan-table .col-signals{max-width:260px}
.fk-scan-table .col-signals .fk-scan-tag{display:inline-block;padding:2px 6px;border-radius:4px;font-size:11px;font-weight:600;margin:0 4px 3px 0;white-space:nowrap}
.fk-scan-table .col-signals .fk-scan-tag.long{background:rgba(239,68,68,.12);color:var(--up);border:1px solid rgba(239,68,68,.25)}
.fk-scan-table .col-signals .fk-scan-tag.short{background:rgba(25,195,125,.12);color:var(--down);border:1px solid rgba(25,195,125,.25)}
/* [2026-10-21] 幻影信号(未闭合 bar 上成立, 实时放行): 虚线紫橙标签 + 整行淡紫底,
   与正式信号(实线红/绿)一眼可分。用户可自行判断是否采信。 */
.fk-scan-table .col-signals .fk-scan-tag.edge{background:rgba(168,85,247,.14);color:#a855f7;border:1px dashed rgba(168,85,247,.75);font-weight:700}
.fk-scan-table .col-signals .fk-scan-tag.edge.short{background:rgba(249,115,22,.14);color:#f97316;border:1px dashed rgba(249,115,22,.75)}
.fk-scan-table .col-signals .fk-scan-tag.edge-unconfirmed{background:rgba(148,163,184,.12);color:#94a3b8;border:1px dashed rgba(148,163,184,.6);font-weight:600}
.fk-scan-table .col-signals .fk-scan-tag.edge-unconfirmed.short{background:rgba(148,163,184,.12);color:#94a3b8;border:1px dashed rgba(148,163,184,.6)}
/* [2026-11-18] KDJ 幻影叉: 琥珀/橙色虚线框 + 标签前"幻"字, 与正常KDJ叉(实线红绿)及 MACD 幻影(紫色虚线)一眼可分 */
.fk-scan-table .col-signals .fk-scan-tag.kdj-phantom{background:rgba(245,158,11,.14);color:#f59e0b;border:1px dashed rgba(245,158,11,.8);font-weight:700}
.fk-scan-table .col-signals .fk-scan-tag.kdj-phantom.short{background:rgba(249,115,22,.14);color:#fb923c;border:1px dashed rgba(249,115,22,.8)}
.fk-scan-table tr.fk-edge-row{background:rgba(168,85,247,.07)}
.fk-scan-table tr.fk-edge-row td{opacity:.92}
/* [2026-10-16] MA60/MA20 标签(涨跌幅旁): 均线高于现价=绿↓, 低于现价=红↑(对齐参考端口径) */
.fk-scan-table .col-ma{width:76px;white-space:nowrap}
/* [2026-10-27] 日MA20/60 数值列 + 日BOLL 方向列(合并价格列腾出的宽度) */
.fk-scan-table .col-dma{white-space:nowrap;font-variant-numeric:tabular-nums;color:var(--muted)}
.fk-scan-table .col-boll{white-space:nowrap;color:var(--muted)}
.fk-ma-tag{display:inline-block;margin-right:5px;font-size:11px;font-weight:700;font-variant-numeric:tabular-nums;white-space:nowrap;cursor:help}
.fk-ma-tag.ma-g{color:#19c37d}
.fk-ma-tag.ma-r{color:#ff4d4f}
.fk-ma-tag.ma-f{color:var(--muted)}
/* [2026-11-19 用户需求] BOLL 三轨出现"上下下"(上↑中↓下↓)或"上上下"(上↑中↑下↓)时,
   三个箭头突出显示(布林张口/多头排列形态)。11-20 终版: 用户裁定同字号看不出来, 放大 50%
   (11px→16.5px) + text-stroke 1px 描边加粗, 命中组一眼可辨。line-height:1 防止撑高表格行。 */
.fk-ma-tag.fk-boll-hot{font-weight:900;font-size:16.5px;-webkit-text-stroke:1px currentColor;line-height:1}
.fk-scan-table .col-desc{color:var(--muted);font-size:11px;max-width:220px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.fk-scan-periods{display:flex;gap:6px;align-items:center;flex-wrap:wrap}
.fk-scan-periods .fk-scan-pchk{display:inline-flex;align-items:center;gap:3px;padding:3px 8px;background:#13202f;border:1px solid #2a3a4d;border-radius:5px;font-size:12px;color:var(--text);cursor:pointer;user-select:none}
.fk-scan-periods .fk-scan-pchk input{width:13px;height:13px;cursor:pointer;margin:0}
.fk-scan-periods .fk-scan-pchk.on{border-color:var(--accent);color:var(--accent)}
.fk-scan-table .col-period{width:42px;text-align:center;color:var(--accent);font-weight:600;white-space:nowrap}
.fk-scan-empty{text-align:center;color:var(--muted);padding:40px 0;font-size:13px}
.fk-scan-section-title{display:flex;align-items:center;gap:8px;padding:6px 18px;background:#0b1220;border-bottom:1px solid var(--border);font-size:12px;color:var(--muted)}
.fk-scan-section-title .dot{width:6px;height:6px;border-radius:50%}
.fk-scan-section-title .dot.long{background:var(--up)}
.fk-scan-section-title .dot.short{background:var(--down)}
#fkScanAlerts{position:fixed;left:16px;top:16px;z-index:70;display:flex;flex-direction:column;gap:8px;max-width:320px}
.fk-scan-alert{padding:10px 14px;background:rgba(11,19,33,.98);border:1px solid var(--border);border-left:4px solid var(--accent);border-radius:8px;box-shadow:0 6px 20px rgba(0,0,0,.45);font-size:12px;color:var(--text);animation:fkAlertIn .25s ease}
.fk-scan-alert.long{border-left-color:var(--up)}
.fk-scan-alert.short{border-left-color:var(--down)}
.fk-scan-alert .fk-alert-title{font-weight:700;margin-bottom:2px}
.fk-scan-alert .fk-alert-body{color:var(--muted);font-size:11px}
@keyframes fkAlertIn{from{transform:translateX(-30px);opacity:0}to{transform:translateX(0);opacity:1}}
.fk-scan-alert{cursor:pointer;transition:opacity .25s}
.fk-scan-alert:hover{border-color:var(--accent)}
#fkNotifyCenter{display:flex;flex-direction:column;gap:6px;max-width:340px}
.fk-notify-pill{display:flex;align-items:center;gap:8px;padding:8px 12px;background:rgba(11,19,33,.98);border:1px solid var(--border);border-left:4px solid var(--accent);border-radius:8px;box-shadow:0 6px 20px rgba(0,0,0,.45);font-size:12px;color:var(--text);cursor:pointer;user-select:none}
.fk-notify-pill:hover{border-color:var(--accent)}
.fk-notify-pill .fk-nb-count{font-weight:700;color:var(--accent)}
.fk-notify-pill .fk-nb-txt{flex:1}
.fk-notify-pill .fk-nb-arrow{color:var(--muted);font-size:10px}
/* [2026-11-16] 通知徽标手动关闭: pill 内 × 按钮, 关闭后左上角留极小铃铛恢复入口 */
.fk-notify-pill .fk-nb-close{margin-left:2px;padding:1px 6px;font-size:14px;line-height:1;color:var(--muted);border:1px solid transparent;border-radius:4px;cursor:pointer;user-select:none;flex-shrink:0}
.fk-notify-pill .fk-nb-close:hover{color:var(--text);background:rgba(255,255,255,.08);border-color:var(--border)}
.fk-notify-restore{display:flex;align-items:center;gap:5px;width:max-content;padding:5px 9px;background:rgba(11,19,33,.92);border:1px solid var(--border);border-radius:20px;box-shadow:0 4px 14px rgba(0,0,0,.4);font-size:12px;color:var(--muted);cursor:pointer;user-select:none;opacity:.8}
.fk-notify-restore:hover{opacity:1;border-color:var(--accent);color:var(--text)}
.fk-notify-restore .fk-nr-bell{font-size:13px;line-height:1}
.fk-notify-restore .fk-nr-n{font-weight:700;color:var(--accent)}
.fk-notify-list{max-height:46vh;max-width:300px;overflow-y:auto;background:rgba(11,19,33,.98);border:1px solid var(--border);border-radius:8px;box-shadow:0 6px 20px rgba(0,0,0,.45);padding:6px}
.fk-notify-group-title{padding:6px 8px;font-size:11px;color:var(--muted);border-bottom:1px solid var(--border);display:flex;justify-content:space-between}
.fk-notify-item{padding:8px 10px;border-radius:6px;margin-bottom:6px;background:#0b1220;border:1px solid var(--border);border-left:3px solid var(--accent);cursor:pointer;font-size:12px}
.fk-notify-item:hover{background:#13202f;border-color:var(--accent)}
.fk-notify-item.long{border-left-color:var(--up)}
.fk-notify-item.short{border-left-color:var(--down)}
.fk-notify-item .fk-ni-head{display:flex;align-items:center;gap:6px;margin-bottom:2px}
.fk-notify-item .fk-ni-name{font-weight:600}
.fk-notify-item.long .fk-ni-name{color:var(--up)}
.fk-notify-item.short .fk-ni-name{color:var(--down)}
.fk-notify-item .fk-ni-desc{color:var(--muted);font-size:11px;word-break:break-all}
.fk-notify-foot{display:flex;gap:6px;padding:4px 2px 0}
.fk-notify-foot button{flex:1;background:#13202f;color:#9fb3c8;border:1px solid #2a3a4d;border-radius:4px;padding:4px 6px;font-size:11px;cursor:pointer}
.fk-notify-foot button:hover{border-color:var(--accent);color:var(--text)}
.fk-notify-empty{padding:14px 10px;text-align:center;color:var(--muted);font-size:12px}
.fk-scan-sched{padding:6px 18px 10px;border-bottom:1px solid var(--border)}
.fk-scan-sched .fk-sched-title{cursor:pointer;color:var(--muted);font-size:12px;display:flex;align-items:center;gap:8px;user-select:none}
.fk-scan-sched .fk-sched-title .dot.sched{background:#f0b90b}
.fk-scan-sched .fk-sched-list{margin:6px 0}
.fk-scan-sched .fk-sched-row{display:flex;align-items:center;gap:8px;padding:6px 8px;background:#0b1220;border:1px solid var(--border);border-radius:6px;margin-bottom:6px;font-size:12px}
.fk-scan-sched .fk-sched-row .fk-sched-name{flex:1;font-weight:600}
.fk-scan-sched .fk-sched-row .fk-sched-meta{color:var(--muted);font-size:11px}
.fk-scan-sched .fk-sched-row.on{border-left:3px solid #19c37d}
.fk-scan-sched .fk-sched-row.off{border-left:3px solid #555;opacity:.7}
.fk-scan-sched .fk-sched-now{font-size:11px;color:var(--muted);margin-bottom:6px}
.fk-scan-sched .fk-sched-form{margin-top:8px;display:flex;flex-direction:column;gap:6px;background:#0b1220;padding:10px;border:1px solid var(--border);border-radius:8px}
.fk-scan-sched .fk-sched-form label{font-size:11px;color:var(--muted)}
.fk-scan-sched .fk-sched-form input,.fk-scan-sched .fk-sched-form select{background:#0f1830;border:1px solid var(--border);color:var(--text);border-radius:6px;padding:5px 8px;font-size:12px}
.fk-scan-sched .fk-sched-days{display:flex;gap:4px;flex-wrap:wrap}
.fk-scan-sched .fk-sched-days label{display:flex;align-items:center;gap:2px;background:#0f1830;border:1px solid var(--border);border-radius:4px;padding:2px 5px;cursor:pointer}
.fk-scan-sched .fk-sched-btns{display:flex;gap:8px;margin-top:4px}
.fk-scan-sched .fk-sched-btns button{flex:1}
/* [2026-11-16] 短线量化多空标注星号: 看多金叉=红★, 看空死叉=绿★ */
.fk-view-mark{font-size:15px;line-height:1;margin-right:3px;vertical-align:middle;cursor:help}
.fk-view-mark.bull{color:var(--up);text-shadow:0 0 6px rgba(255,77,79,.55)}
.fk-view-mark.bear{color:var(--down);text-shadow:0 0 6px rgba(25,195,125,.55)}
/* [2026-11-16] 标注同向信号整行浅色背景: 看多金叉=浅红, 看空死叉=浅绿(深色主题低透明度, td 兜底) */
tr.fk-vm-row-bull>td,tr.fk-vm-row-bull{background:rgba(239,68,68,.13)!important}
tr.fk-vm-row-bear>td,tr.fk-vm-row-bear{background:rgba(25,195,125,.12)!important}
tr.fk-vm-row-bull>td:hover,tr.fk-vm-row-bear>td:hover{filter:brightness(1.22)}
/* [2026-11-24] 标注矛盾标黄: 短线量化标注看空却出多头信号 / 标注看多却出空头信号 -> 整行浅黄底 */
tr.fk-vm-conflict>td,tr.fk-vm-conflict{background:rgba(245,197,24,.20)!important}
tr.fk-vm-conflict>td:hover{filter:brightness(1.18)}
.fk-vm-warn{color:#f5c518;font-size:13px;line-height:1;margin-right:3px;vertical-align:middle;cursor:help;text-shadow:0 0 6px rgba(245,197,24,.5)}
/* [2026-11-20] 列显示设置: 表头末尾齿轮按钮 + 勾选面板; 按 body.hide-col-<key> 隐藏对应列 */
.fk-colset-btn{cursor:pointer;user-select:none;color:var(--muted);font-size:13px;padding:0 4px;border-radius:4px}
.fk-colset-btn:hover{color:var(--accent);background:rgba(64,158,255,.1)}
.fk-colvis-panel{display:none;position:fixed;z-index:130;background:var(--surface);border:1px solid var(--border);border-radius:10px;padding:12px 14px;box-shadow:0 8px 28px rgba(0,0,0,.45);min-width:210px}
.fk-colvis-panel .fk-cv-title{font-size:13px;font-weight:700;color:var(--accent);margin-bottom:10px;display:flex;justify-content:space-between;align-items:center}
.fk-colvis-panel .fk-cv-x{cursor:pointer;color:var(--muted);font-size:17px;line-height:1;padding:0 3px}
.fk-colvis-panel .fk-cv-x:hover{color:var(--text)}
.fk-colvis-panel label{display:flex;align-items:center;gap:7px;font-size:12px;color:var(--text);padding:4px 2px;cursor:pointer}
.fk-colvis-panel label:hover{color:var(--accent)}
.fk-colvis-panel input[type=checkbox]{cursor:pointer;accent-color:var(--accent)}
.fk-colvis-panel .fk-cv-tip{font-size:11px;color:var(--muted);margin-top:8px;border-top:1px solid var(--border);padding-top:7px}
.fk-scan-table .col-colset{width:26px;text-align:center}
/* 隐藏列规则: 仅作用于实时监控主表(.fk-rt-table), 不影响历史区间表; body 带 class 即生效, 表格重建自动应用 */
body.fk-hide-num .fk-rt-table .col-num,body.fk-hide-period .fk-rt-table .col-period,
body.fk-hide-sym .fk-rt-table .col-sym,body.fk-hide-time .fk-rt-table .col-time,
body.fk-hide-price .fk-rt-table .col-price,body.fk-hide-ma .fk-rt-table .col-ma,
body.fk-hide-dma .fk-rt-table .col-dma,body.fk-hide-boll .fk-rt-table .col-boll,
body.fk-hide-signals .fk-rt-table .col-signals{display:none!important}
</style>
'''


def _build_list_html():
    """期货品种列表页：实时行情表格 + 交易所/主连筛选 + 搜索。"""
    main_contracts = _get_main_contracts()
    # 筛选标签: 主连(全部) + 各交易所
    ex_order = [("", "主连"), ("SHFE", "上期所"), ("INE", "上期能源"),
                ("DCE", "大商所"), ("CZCE", "郑商所"), ("GFEX", "广期所"), ("CFFEX", "中金所")]
    ex_tabs = ""
    for ex, label in ex_order:
        active = " active" if ex == "" else ""
        ex_tabs += f'<button data-ex="{html.escape(ex)}" onclick="fkFilterEx(\'{ex}\')" class="{active.strip()}">{html.escape(label)}</button>'
    # 其他交易所(若有)
    known = {ex for ex, _ in ex_order}
    other_ex = sorted({ex for _, ex, _, _ in main_contracts if ex not in known})
    for ex in other_ex:
        ex_tabs += f'<button data-ex="{html.escape(ex)}" onclick="fkFilterEx(\'{ex}\')">{html.escape(ex)}</button>'

    # 表格骨架
    headers = ["名称", "最新", "涨跌", "涨幅%", "买价", "买量", "卖价", "卖量",
               "成交量", "持仓量", "日增仓", "开盘", "最高", "最低", "昨结", "动态%"]
    thead = "".join(f'<th>{h}</th>' for h in headers)

    doc = '<!DOCTYPE html><html lang="zh"><head><meta charset="UTF-8"><title>期货监控 - 主连列表</title></head><body>'
    doc += _OPT_SPECIAL_STYLE + short_term_quant._SQ_STYLE + _FK_STYLE
    doc += '<div class="opt-page">'
    doc += '<div class="fk-sticky-header">'
    doc += '<div class="page-title">期货监控</div>'
    doc += '<div class="page-sub">连续主力合约实时行情，点击 ▶ 展开旗下月份合约（与主表同列、含实时行情）</div>'
    doc += '<div class="sq-search"><input id="fkSearch" placeholder="搜索品种名称或代码，如 沪铜 / cu" oninput="fkTextFilter()"></div>'
    doc += f'<div class="sq-ex-tabs" id="fkExTabs">{ex_tabs}</div>'
    doc += '<div class="quote-status" id="fkStatus">正在连接行情…</div>'
    doc += '</div>'
    doc += '<div class="fk-table-wrap"><table class="fk-table" id="fkTable"><thead><tr><th style="width:20px"></th>' + thead + '</tr></thead><tbody id="fkTbody"><tr><td colspan="17">加载中…</td></tr></tbody></table></div>'
    doc += '</div>'
    doc += '<div class="opt-tabbar"><a class="active" href="?">期货列表</a></div>'
    doc += '''
    <script>
    var FK_DATA = [];
    var FK_FILTER_EX = "";
    var FK_FILTER_TEXT = "";
    var FK_EXPANDED = {};
    var FK_CONTRACTS_CACHE = {};
    var FK_CHILDREN_SIG = {};
    function fmtNum(n, d){
      if(n===null || n===undefined || n==="" || isNaN(n)) return "—";
      d = (d===undefined || d===null || isNaN(d) || d<0 || d>10) ? 0 : Math.floor(Number(d));
      return Number(n).toFixed(d);
    }
    function priceDec(p){ return (p!==null && p!==undefined && !isNaN(p) && p>=0 && p<10) ? 3 : 2; }
    function clsDir(change){ return change>0?"up":(change<0?"down":""); }
    function sign(v){ return v>0?"+":""; }
    function fkChildrenHtml(key, contracts){
      var html = '';
      for(var i=0;i<contracts.length;i++){
        var c = contracts[i];
        if(!c || !c.symbol) continue;
        var sym = c.symbol;
        var nm = (c.name || '') + ' ' + (c.contract_month || '');
        html += '<tr class="fk-child-row" data-parent="'+htmlEscape(key)+'" data-symbol="'+encodeURIComponent(sym)+'">'+
          '<td class="toggle child-toggle"></td>'+
          '<td class="name">'+htmlEscape(nm.trim())+'<div class="sub">'+htmlEscape(sym)+'</div></td>'+
          fkCells(c)+
        '</tr>';
      }
      return html;
    }
    function fkInsertChildren(key){
      var parent = document.querySelector('tr[data-expand-key="'+key+'"]');
      if(!parent) return;
      var olds = document.querySelectorAll('tr.fk-child-row[data-parent="'+key+'"]');
      for(var i=0;i<olds.length;i++){ if(olds[i].parentNode) olds[i].parentNode.removeChild(olds[i]); }
      var contracts = FK_CONTRACTS_CACHE[key] || [];
      if(contracts.length){
        parent.insertAdjacentHTML('afterend', fkChildrenHtml(key, contracts));
      } else {
        parent.insertAdjacentHTML('afterend', '<tr class="fk-child-row fk-child-loading-row" data-parent="'+htmlEscape(key)+'"><td class="toggle"></td><td class="name" colspan="16">加载 '+htmlEscape(key.split('-')[1])+' 月份合约行情…</td></tr>');
      }
    }
    function fkToggle(ex, code, el){
      var key = ex + '-' + code;
      var tr = el.closest('tr');
      if(FK_EXPANDED[key]){
        FK_EXPANDED[key] = false;
        var olds = document.querySelectorAll('tr.fk-child-row[data-parent="'+key+'"]');
        for(var i=0;i<olds.length;i++){ if(olds[i].parentNode) olds[i].parentNode.removeChild(olds[i]); }
        el.innerText = '▶';
        return;
      }
      FK_EXPANDED[key] = true;
      el.innerText = '▼';
      fkLoadContracts(ex, code);
    }
    function fkLoadContracts(ex, code){
      var key = ex + '-' + code;
      var url = 'api/contracts?exchange='+encodeURIComponent(ex)+'&code='+encodeURIComponent(code)+'&quotes=1';
      fetch(url).then(function(r){return r.json();}).then(function(d){
        if(!d.ok || !d.contracts || d.contracts.length===0){ return; }
        FK_CONTRACTS_CACHE[key] = d.contracts;
        fkInsertChildren(key);
      }).catch(function(e){
        var parent = document.querySelector('tr[data-expand-key="'+key+'"]');
        if(parent) parent.insertAdjacentHTML('afterend', '<tr class="fk-child-row fk-child-loading-row" data-parent="'+htmlEscape(key)+'"><td class="toggle"></td><td class="name" colspan="16">加载失败: '+htmlEscape(''+e)+'</td></tr>');
      });
    }
    function fkChildrenSig(contracts){
      var s = "";
      for(var i=0;i<contracts.length;i++){ s += contracts[i].symbol + ":" + contracts[i].last_price + ":" + contracts[i].change + ";"; }
      return s;
    }
    function fkRefreshChildren(){
      Object.keys(FK_EXPANDED).forEach(function(key){
        if(!FK_EXPANDED[key]) return;
        var parts = key.split('-');
        var ex = parts[0], code = parts[1];
        var url = 'api/contracts?exchange='+encodeURIComponent(ex)+'&code='+encodeURIComponent(code)+'&quotes=1';
        fetch(url).then(function(r){return r.json();}).then(function(d){
          if(d.ok && d.contracts && d.contracts.length){
            var sig = fkChildrenSig(d.contracts);
            if(sig === FK_CHILDREN_SIG[key]) return;
            FK_CHILDREN_SIG[key] = sig;
            FK_CONTRACTS_CACHE[key] = d.contracts;
            fkInsertChildren(key);
          }
        }).catch(function(e){});
      });
    }
    function htmlEscape(s){ return (s || '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }
    function fkCells(q){
      var pc = q.change;
      var pct = q.change_pct;
      var amp = q.amplitude;
      var c = clsDir(pc);
      var di = clsDir(q.day_increase);
      return '<td class="num '+c+'">'+fmtNum(q.last_price, priceDec(q.last_price))+'</td>'+
        '<td class="num '+c+'">'+sign(pc)+fmtNum(pc, (Math.abs(pc||0)<10?2:1))+'</td>'+
        '<td class="num '+c+'">'+sign(pct)+fmtNum(pct,2)+'%</td>'+
        '<td class="num">'+fmtNum(q.bid_price1, priceDec(q.bid_price1))+'</td>'+
        '<td class="num">'+fmtNum(q.bid_volume1,0)+'</td>'+
        '<td class="num">'+fmtNum(q.ask_price1, priceDec(q.ask_price1))+'</td>'+
        '<td class="num">'+fmtNum(q.ask_volume1,0)+'</td>'+
        '<td class="num">'+fmtNum(q.volume,0)+'</td>'+
        '<td class="num">'+fmtNum(q.open_interest,0)+'</td>'+
        '<td class="num '+di+'">'+sign(q.day_increase)+fmtNum(q.day_increase,0)+'</td>'+
        '<td class="num">'+fmtNum(q.open, priceDec(q.open))+'</td>'+
        '<td class="num">'+fmtNum(q.high, priceDec(q.high))+'</td>'+
        '<td class="num">'+fmtNum(q.low, priceDec(q.low))+'</td>'+
        '<td class="num">'+fmtNum(q.pre_settlement, priceDec(q.pre_settlement))+'</td>'+
        '<td class="num">'+fmtNum(amp,2)+'%</td>';
    }
    function fkRow(q){
      var ex = q.exchange || "";
      var code = q.code || "";
      return '<tr data-symbol="'+encodeURIComponent(q.symbol)+'" data-ex="'+ex+'" data-name="'+(q.name||"").toLowerCase()+'" data-code="'+(code).toLowerCase()+'" data-expand-key="'+ex+'-'+code+'">'+
        '<td class="toggle"><span class="fk-toggle" data-ex="'+ex+'" data-code="'+code+'">▶</span></td>'+
        '<td class="name">'+(q.name||q.symbol)+'<div class="sub">'+q.symbol+'</div></td>'+
        fkCells(q)+
      '</tr>';
    }
    function fkChildRow(c, key){
      var sym = c.symbol;
      var nm = (c.name||'') + (c.contract_month?(' '+c.contract_month):'');
      return '<tr class="fk-child-row" data-parent="'+htmlEscape(key)+'" data-symbol="'+encodeURIComponent(sym)+'">'+
        '<td class="toggle child-toggle"></td>'+
        '<td class="name">'+htmlEscape(nm.trim())+'<div class="sub">'+htmlEscape(sym)+(c.expire_date?(' · 到期 '+htmlEscape(c.expire_date)):'')+'</div></td>'+
        fkCells(c)+
      '</tr>';
    }
    function fkRender(){
      try {
        var rows = FK_DATA.filter(function(q){
          var okEx = !FK_FILTER_EX || (q.exchange||"")===FK_FILTER_EX;
          var txt = FK_FILTER_TEXT.toLowerCase();
          var okText = !txt || ((q.name||"").toLowerCase().indexOf(txt)!==-1) || ((q.code||"").toLowerCase().indexOf(txt)!==-1);
          return okEx && okText;
        });
        var html = rows.length ? rows.map(fkRow).join("") : "<tr><td colspan='17'>无匹配合约</td></tr>";
        document.getElementById("fkTbody").innerHTML = html;
        document.getElementById("fkStatus").innerText = "行情更新 " + (FK_DATA.length?FK_DATA[0].__updated:"—") + " 共 "+rows.length+" 条";
        // 刷新后重新插回仍处于展开状态的月份合约行(数据来自缓存, 不重新请求)
        fkRestoreExpanded();
      } catch(e){
        document.getElementById("fkStatus").innerText = "渲染异常: " + e.message;
        console.error(e);
      }
    }
    function fkRestoreExpanded(){
      Object.keys(FK_EXPANDED).forEach(function(key){
        if(!FK_EXPANDED[key]) return;
        var parent = document.querySelector('tr[data-expand-key="'+key+'"]');
        if(!parent) return;
        var toggle = parent.querySelector('.fk-toggle');
        if(toggle) toggle.innerText = '▼';
        fkInsertChildren(key);
      });
    }
    function fkFilterEx(ex){
      FK_FILTER_EX = ex;
      var btns = document.querySelectorAll("#fkExTabs button");
      for(var i=0;i<btns.length;i++){
        btns[i].className = (btns[i].getAttribute("data-ex")===ex)?"active":"";
      }
      fkRender();
    }
    function fkTextFilter(){
      FK_FILTER_TEXT = document.getElementById("fkSearch").value.trim();
      fkRender();
    }
    var FK_FIRST_LOAD = true;
    var FK_LOADING = false;
    var FK_LAST_SIG = "";
    var FK_REFRESH_MS = 300;
    function fkSig(d){
      var qs = d.quotes || [];
      var s = String(qs.length) + "|" + (d.updated_at || "");
      for(var i=0;i<qs.length;i++){ s += "," + qs[i].last_price + "," + qs[i].change; }
      return s;
    }
    function fkLoad(){
      if(FK_LOADING) return;
      var url = FK_FIRST_LOAD ? "api/quotes?warm=1" : "api/quotes";
      FK_FIRST_LOAD = false;
      FK_LOADING = true;
      fetch(url).then(function(r){return r.json();}).then(function(d){
        if(d.ok){
          var updated = d.updated_at || "";
          FK_DATA = (d.quotes||[]).map(function(q){ q.__updated = updated; return q; });
          var sig = fkSig(d);
          if(sig !== FK_LAST_SIG){ FK_LAST_SIG = sig; fkRender(); }
          fkRefreshChildren();
        } else {
          document.getElementById("fkStatus").innerText = "行情异常: " + (d.error||"未知");
        }
      }).catch(function(e){
        document.getElementById("fkStatus").innerText = "请求失败: " + e;
      }).finally(function(){ FK_LOADING = false; });
    }
    document.getElementById("fkTbody").addEventListener("click", function(e){
      var toggle = e.target.closest(".fk-toggle");
      if(toggle){
        fkToggle(toggle.getAttribute("data-ex"), toggle.getAttribute("data-code"), toggle);
        return;
      }
      var tr = e.target.closest("tr[data-symbol]");
      if(tr) location.href = "?symbol=" + tr.getAttribute("data-symbol");
    });
    fkLoad();
    setInterval(fkLoad, FK_REFRESH_MS);
    </script>
    <style>
    .fk-table-wrap{overflow-x:auto;margin-top:10px;border:1px solid var(--border);border-radius:8px;background:var(--surface)}
    .fk-table{width:100%;border-collapse:collapse;font-size:13px;min-width:1100px}
    .fk-table th{position:sticky;top:0;background:#111a25;padding:10px 8px;text-align:right;color:var(--muted);font-weight:600;border-bottom:1px solid var(--border);white-space:nowrap}
    .fk-table th:first-child{text-align:left}
    .fk-table td{padding:9px 8px;border-bottom:1px solid rgba(255,255,255,.04);text-align:right;white-space:nowrap}
    .fk-table td:first-child{text-align:left;cursor:pointer}
    .fk-table tbody tr:hover{background:rgba(45,212,255,.08);cursor:pointer}
    .fk-table .name{font-weight:600}
    .fk-table .sub{font-size:11px;color:var(--muted);font-weight:400}
    .fk-table .num{font-variant-numeric:tabular-nums}
    .fk-table .toggle{text-align:center;padding:0;cursor:default}
    .fk-table .toggle .fk-toggle{font-size:11px;color:var(--muted);cursor:pointer;padding:6px 8px;display:inline-block}
    .fk-table .toggle .fk-toggle:hover{color:var(--accent)}
    .quote-status{font-size:12px;color:var(--muted);padding:6px 0}
    .fk-sticky-header{position:sticky;top:0;z-index:100;background:var(--bg);padding:12px 0;border-bottom:1px solid var(--border)}
    .fk-child-row td{background:#070b12}
    .fk-child-row td.name{padding-left:30px;font-weight:600}
    .fk-child-row:hover td{background:rgba(45,212,255,.08);cursor:pointer}
    .fk-children-wrap{background:#070b12}
    .fk-child-loading-row td{color:var(--muted);font-size:12px;padding:10px 14px}
    .child-toggle{cursor:default}
    </style>
    '''
    doc += _fk_scan_panel_html()
    doc += _fk_scan_script()
    doc += '</body></html>'
    return doc


def _build_detail_html(symbol, period=None, mark_ts=""):
    # mark_ts: 监控回顾页深链带过来的信号时间("YYYY-MM-DD HH:MM:SS" 北京时间),
    # 用于在 K 线主图打一条竖直标记线, 定位当时触发信号的那根 K 线。
    mark_ts_ms = 0
    if mark_ts:
        try:
            dt = datetime.strptime(mark_ts, "%Y-%m-%d %H:%M:%S")
            dt_utc = dt - timedelta(hours=8)   # 北京时间 -> UTC  epoch ms(与 data.datetimes 的 ns 对齐)
            mark_ts_ms = int(dt_utc.timestamp() * 1000)
        except Exception:
            mark_ts_ms = 0
    name = symbol
    for ex, exname, items in short_term_quant.list_futures_products():
        for it in items:
            if it["symbol"] == symbol:
                name = it["name"]
                break
    back = '<a class="back-link" href="?">← 返回期货列表</a>'

    if period not in PERIODS:
        period = DEFAULT_PERIOD
    period_btns = ""
    for k, cfg in PERIODS.items():
        active = " active" if k == period else ""
        period_btns += f'<button class="{active.strip()}" data-p="{k}" onclick="fkLoad(\'{k}\')">{cfg["label"]}</button>'

    doc = '<!DOCTYPE html><html lang="zh"><head><meta charset="UTF-8"><title>期货监控 - ' + html.escape(symbol) + '</title>'
    doc += '<script src="static/echarts.min.js"></script><style>.ind-bar{display:flex;flex-wrap:wrap;gap:4px;align-items:center;padding:6px 0}.ind-label{color:var(--muted);font-size:12px;margin-right:4px}.ind-btn{background:#13202f;color:#9fb3c8;border:1px solid #2a3a4d;border-radius:4px;padding:3px 8px;font-size:12px;cursor:pointer}.ind-btn:hover{border-color:var(--accent)}.ind-btn.active{background:var(--accent);color:#06121f;border-color:var(--accent)}.ind-btn.fk-disabled{opacity:.55;cursor:not-allowed;background:#13202f!important;color:#9fb3c8!important;border-color:#2a3a4d!important}</style></head><body>'
    doc += _OPT_SPECIAL_STYLE + short_term_quant._SQ_STYLE + _FK_STYLE
    doc += '<div class="opt-page">'
    doc += f'<div class="page-title">{html.escape(name)} <span style="font-size:13px;color:var(--muted)">{html.escape(symbol)}</span></div>'
    doc += '<div class="page-sub">K线图 + 多周期切换 + 技术指标叠加（点击下方「指标」按钮勾选/取消需要显示的技术指标，主图叠加 MA/BOLL，其余指标各自独立副图）</div>'
    doc += back
    doc += '<div class="period-bar">'
    doc += period_btns
    doc += '<span id="fkLoadMore" class="ind-btn" onclick="fkLoadEarlier()" title="点击或把K线拖到最左端即可加载更早历史">加载更早</span>'
    doc += '<button class="fk-draw-btn" onclick="fkToggleDrawPanel(event)">✏ 划线分析</button>'
    doc += '<label class="fk-tipchk" title="不勾选: 光标信息面板固定停靠在图表右上角, 不遮挡正在看的那一段; 勾选: 面板跟随光标移动"><input type="checkbox" id="fkTipFollow" onchange="fkToggleTipFollow(this)"><span>提示框跟随光标</span></label>'
    doc += '</div>'
    doc += '<div class="ind-bar" id="fkIndBar"><span class="ind-label">指标:</span></div>'
    doc += '<div class="quote-bar" id="fkQuote"><span class="q-item">加载中…</span></div>'
    doc += '<div id="fkChartWrap"><div id="fkChart"></div><canvas id="fkDrawCanvas"></canvas>'
    doc += '<div class="fk-draw-panel" id="fkDrawPanel">'
    doc += '<h4>划线分析</h4>'
    doc += '<div class="fk-draw-tools">'
    doc += '<div class="fk-draw-tool" data-tool="line" onclick="fkSetDrawTool(\'line\')">直线</div>'
    doc += '<div class="fk-draw-tool" data-tool="ray" onclick="fkSetDrawTool(\'ray\')">射线</div>'
    doc += '<div class="fk-draw-tool" data-tool="segment" onclick="fkSetDrawTool(\'segment\')">线段</div>'
    doc += '<div class="fk-draw-tool" data-tool="hline" onclick="fkSetDrawTool(\'hline\')">水平</div>'
    doc += '<div class="fk-draw-tool" data-tool="vline" onclick="fkSetDrawTool(\'vline\')">垂直</div>'
    doc += '<div class="fk-draw-tool" data-tool="rect" onclick="fkSetDrawTool(\'rect\')">矩形</div>'
    doc += '<div class="fk-draw-tool" data-tool="text" onclick="fkSetDrawTool(\'text\')">文字</div>'
    doc += '</div>'
    doc += '<div class="fk-draw-colors">'
    doc += '<div class="fk-draw-color active" data-color="#ffd54f" style="background:#ffd54f" onclick="fkSetDrawColor(\'#ffd54f\')"></div>'
    doc += '<div class="fk-draw-color" data-color="#ff4d4f" style="background:#ff4d4f" onclick="fkSetDrawColor(\'#ff4d4f\')"></div>'
    doc += '<div class="fk-draw-color" data-color="#19c37d" style="background:#19c37d" onclick="fkSetDrawColor(\'#19c37d\')"></div>'
    doc += '<div class="fk-draw-color" data-color="#2dd4ff" style="background:#2dd4ff" onclick="fkSetDrawColor(\'#2dd4ff\')"></div>'
    doc += '<div class="fk-draw-color" data-color="#e056fd" style="background:#e056fd" onclick="fkSetDrawColor(\'#e056fd\')"></div>'
    doc += '<div class="fk-draw-color" data-color="#ffffff" style="background:#ffffff" onclick="fkSetDrawColor(\'#ffffff\')"></div>'
    doc += '</div>'
    doc += '<div class="fk-draw-actions"><button onclick="fkExitDraw()">退出</button><button onclick="fkClearDrawings()">清空</button></div>'
    doc += '</div></div>'
    doc += '</div>'
    doc += '<div class="opt-tabbar"><a href="?">期货列表</a></div>'
    doc += _fk_scan_panel_html()
    doc += _fk_detail_script(symbol, period, mark_ts_ms)
    doc += _fk_scan_script()
    doc += '</body></html>'
    return doc


def _fk_scan_panel_html():
    """返回全市场监控悬浮面板 HTML（列表页与详情页共用）。"""
    # [2026-11-26 用户裁定] 去掉 1分钟: 后台 AUTO_MONITOR_PERIODS 早已不含 1m,
    #   界面再留勾选项只会让人以为监控 1m; 两处(悬浮面板/模板设置页)同步移除。
    _porder = ["5m", "15m", "30m", "60m", "day", "week", "month", "quarter"]
    _pchecks = ""
    for _pk in _porder:
        _pc = PERIODS.get(_pk)
        if not _pc:
            continue
        _pchecks += '<label class="fk-scan-pchk on"><input type="checkbox" class="fk-period-cb" value="%s" checked onchange="fkOnPeriodToggle(this)">%s</label>' % (_pk, _pc["label"])
    period_checks = '<div class="fk-scan-periods" id="fkScanPeriods">' + _pchecks + '</div>'
    html = ('<div id="fkScanAlerts">'
            '<div id="fkNotifyCenter" style="display:none">'
            '<div class="fk-notify-pill" id="fkNotifyPill" onclick="fkNotifyToggle()" '
            'title="点击展开本时段全部信号通知，再点某条跳转到对应K线">'
            '<span class="fk-nb-txt"><b class="fk-nb-count" id="fkNotifyCount">0</b> 条信号通知</span>'
            '<span class="fk-nb-arrow" id="fkNotifyArrow">&#9662;</span>'
            '<span class="fk-nb-close" id="fkNotifyCloseBtn" title="关闭通知徽标（本次会话不再显示）" onclick="fkNotifyDismiss(event)">&#10005;</span>'
            '</div>'
            '<div class="fk-notify-list" id="fkNotifyList" style="display:none"></div>'
            '</div>'
            # [2026-11-16] 关闭后的极小恢复入口: 左上角一颗小铃铛, 显示累积条数, 点击恢复徽标
            '<div class="fk-notify-restore" id="fkNotifyRestore" style="display:none" '
            'title="通知徽标已关闭，点击重新显示" onclick="fkNotifyRestore()">'
            '<span class="fk-nr-bell">&#128276;</span><span>通知 <b class="fk-nr-n" id="fkNotifyRestoreN">0</b></span>'
            '</div></div>')
    html += '<div id="fkScanFloat">'
    html += '<button class="fk-scan-toggle" onclick="fkToggleScanPanel()">监控</button>'
    html += '<div class="fk-scan-panel" id="fkScanPanel">'
    html += '<div class="fk-scan-resizer" id="fkScanResizer" onmousedown="fkStartDrag(event)" title="上下拖动调整面板高度"></div>'
    html += '<div class="fk-scan-head">'
    html += '<h4>全市场监控 <span class="fk-scan-count">共<b id="fkTotalCount">0</b>条 · 多<b id="fkHeadLong">0</b> · 空<b id="fkHeadShort">0</b></span></h4>'
    html += '<div class="fk-scan-mode">'
    # [2026-11-26 用户裁定] 去掉「历史」模式按钮: 点击后列出的仍是当日落库信号,
    #   与「实时」看到的内容重复且无独立价值。仅移除入口, 后端历史回溯接口保留不删。
    html += '<button class="fk-mode-btn active" id="fkModeRealtime" data-mode="realtime" onclick="fkSetScanMode(\'realtime\')">实时</button>'
    # [2026-11-16] 标注优先排序开关: 勾选后, 多头面板里标了看多的信号/空头面板里标了看空的信号排最前。
    #   纯前端排序(数据在 FK_SCAN.agg 内存里, fkFlattenByTime 本就在每次渲染重排), 零新增查询。
    html += ('<label class="fk-marksort-toggle" id="fkMarkSortLbl" title="开启后：多头面板里你在短线量化标注「看多」的信号、空头面板里标注「看空」的信号，排到最前面（纯本地排序，不增加查询）">'
             '<input type="checkbox" id="fkMarkSortCb" onchange="fkToggleMarkSort()"> <span class="star">★</span>标注优先</label>')
    # [2026-11-18 用户需求] 「不看幻影」开关: 勾选后过滤两类幻影 —— MACD 幻影行(紫色"幻影金叉/死叉",
    #   item.edge)与 KDJ 幻影叉(琥珀"幻"字标签, sg.phantom)。只影响【显示】(实时面板/历史视图/
    #   叉型查询弹窗), 不动后台监控/落库/报警链路(幻影照常采集, 随时取消勾选找回)。localStorage 持久化。
    html += ('<label class="fk-marksort-toggle" id="fkHidePhantomLbl" title="勾选后隐藏两类幻影信号：MACD幻影(紫色虚线标签)与KDJ幻影叉(琥珀「幻」字标签, 逆势/粘合交叉)。只影响显示, 不影响后台监控与落库; 取消勾选即恢复。">'
             '<input type="checkbox" id="fkHidePhantomCb" onchange="fkToggleHidePhantom()"> <span style="color:#f59e0b">✕</span>不看幻影</label>')
    # [2026-11-16 用户裁定] 去掉搜索提示文案: 由用户口述说明, 页面不再显示这行提示。
    html += '</div>'
    # [2026-10-15 用户需求] 工具栏周期多选(下拉折叠): 勾选哪些周期, 下方表格就只显示哪些周期的数据。
    # 与折叠面板里的 fkScanPeriods 同一套状态(两处控件双向同步), 复用 fkOnPeriodToggle/fkRenderAgg,
    # 只做【显示过滤】不重扫(后端仍全量抓取), 切换即时生效。
    # [2026-10-15 追加] 横排 9 个复选框太占宽 -> 改为下拉: 按钮上显示已选摘要(全选时显示"全部"),
    # 点开面板内多选; 点外部/选中项自动收起(点复选框本身不收, 便于连勾多个)。
    html += '<div class="fk-toolbar-periods" id="fkToolbarPeriods" title="按周期筛选下方信号（可多选；只影响显示，不影响后台抓取）">'
    html += '<button class="fk-tp-trigger" id="fkTpTrigger" onclick="fkTogglePeriodDrop(event)">'
    html += '<span class="fk-tp-label">周期</span>'
    html += '<span class="fk-tp-summary" id="fkTpSummary">全部</span>'
    html += '<span class="fk-tp-arrow">&#9662;</span>'
    html += '</button>'
    html += '<div class="fk-tp-drop" id="fkTpDrop" style="display:none">'
    html += '<div class="fk-tp-list">'
    for _pk in _porder:
        _pc = PERIODS.get(_pk)
        if not _pc:
            continue
        html += '<label class="fk-tp-chk on"><input type="checkbox" class="fk-toolbar-period-cb" value="%s" checked onchange="fkOnToolbarPeriodToggle(this)">%s</label>' % (_pk, _pc["label"])
    html += '</div>'
    html += '<div class="fk-tp-acts">'
    html += '<button class="fk-tp-all" onclick="fkSetToolbarPeriods(true)">全选</button>'
    html += '<button class="fk-tp-none" onclick="fkSetToolbarPeriods(false)">清空</button>'
    html += '</div>'
    html += '</div>'
    html += '</div>'
    html += '<div class="fk-scan-head-right">'
    html += '<span id="fkScanStatus" style="color:var(--muted);font-size:12px">未开始</span>'
    # [2026-10-09 用户裁定] 工具栏整行(fk-scan-toolbar)移除, 仅保留「⚙设置」入口并移到面板第一行头部。
    html += '<a class="fk-tpl-settings fk-head-settings" id="fkScanSettingsLink" target="_blank" title="打开模板设置：管理 / 排序 / 指标">⚙ 设置</a>'
    html += '<button class="fk-scan-close" onclick="fkToggleScanPanel()">收起面板</button>'
    html += '<a class="fk-cfg-toggle fk-fs-btn" href="scan-monitor" target="_blank" style="text-decoration:none" title="整页独立展示监控（不遮挡K线）">⤢ 全屏</a>'
    html += '</div></div>'
    # [2026-10-09 用户裁定] 原工具栏行(设置/模板下拉/开始监控/历史复盘/指标周期设置/紧凑)整行删除。
    # 下方 .fk-scan-hist 历史回溯筛选容器一并移除(其入口 fkCfgToggle 已随工具栏删除)。
    html += '<div class="fk-scan-toolbar fk-toolbar-removed" id="fkTplBar" style="display:none"></div>'
    html += '<details class="fk-scan-config" id="fkScanConfig">'
    html += '<summary></summary>'
    html += period_checks
    html += '<div class="fk-scan-rules" id="fkScanRules">加载规则…</div>'
    html += '<div class="fk-scan-sched">'
    html += '<div class="fk-sched-title" onclick="fkToggleSched()"><span class="dot sched"></span>定时任务 <span id="fkSchedCount"></span></div>'
    html += '<div id="fkSchedBody" style="display:none">'
    html += '<div class="fk-sched-now" id="fkSchedNow"></div>'
    html += '<div class="fk-sched-list" id="fkSchedList"></div>'
    html += '<button onclick="fkShowSchedForm()">+ 新增定时任务</button>'
    html += '<div class="fk-sched-form" id="fkSchedForm" style="display:none">'
    html += '<label>任务名称</label><input id="fkSchedName" placeholder="如 夜盘自动监控">'
    html += '<label>关联模板（决定周期+规则+阈值）</label><select id="fkSchedTpl"><option value="">默认配置</option></select>'
    html += '<label>开始时间（北京时间，支持跨午夜如 21:00）</label><input type="time" id="fkSchedStart" value="21:00">'
    html += '<label>结束时间（北京时间，如 02:30 / 15:00）</label><input type="time" id="fkSchedEnd" value="02:30">'
    html += '<label>生效星期（默认全选）</label><div class="fk-sched-days" id="fkSchedDays">'
    _wd = [("0","一"),("1","二"),("2","三"),("3","四"),("4","五"),("5","六"),("6","日")]
    for _w, _n in _wd:
        html += '<label><input type="checkbox" class="fk-sched-day" value="%s" checked>周%s</label>' % (_w, _n)
    html += '</div>'
    html += '<div class="fk-sched-btns"><button onclick="fkSaveSched()">保存</button><button onclick="fkHideSchedForm()">取消</button></div>'
    html += '</div></div></div>'
    html += '</details>'
    html += '<div class="fk-scan-body">'
    html += '<div class="fk-scan-half fk-scan-long">'
    html += '<div class="fk-scan-section-title"><span class="dot long"></span>多头信号</div>'
    html += '<div class="fk-scan-result" id="fkLongResult"><div class="fk-scan-empty">暂无多头信号</div></div>'
    html += '</div>'
    html += '<div class="fk-scan-half fk-scan-short">'
    html += '<div class="fk-scan-section-title"><span class="dot short"></span>空头信号</div>'
    html += '<div class="fk-scan-result" id="fkShortResult"><div class="fk-scan-empty">暂无空头信号</div></div>'
    html += '</div>'
    html += '</div></div></div>'
    # [2026-11-03 用户需求] 叉型查询弹窗: 当前金叉/死叉信号(名称/编码/触发时间/现价/涨跌幅)。
    # [2026-11-10 用户裁定] 数据改为【页面本地】FK_SCAN.agg(当天/本盘已加载信号), 纯前端
    #   过滤、零 HTTP —— 旧实现首次打开要打 api/macd_state 查全历史, GIL 风暴下 9~15s 才出内容。
    #   口径随之变为「本交易日页面已显示的金叉/死叉信号」, 不再包含跨日延续的历史状态。
    # [2026-11-04 用户需求] 默认置空=全部周期(不限定周期, 任意周期处于金叉/死叉都能搜到); 选择后才按周期过滤。
    _cross_popts = '<option value="" selected>全部周期</option>'
    for _pk in ["5m", "15m", "30m", "60m", "day", "week", "month", "quarter"]:
        _lb = (PERIODS.get(_pk) or {}).get("label", _pk)
        _cross_popts += f'<option value="{_pk}">{_lb}({_pk})</option>'
    html += (
        '<style>'
        '#fkCrossModal{position:fixed;right:16px;bottom:64px;z-index:9998;display:none;width:min(640px,94vw)}'
        '#fkCrossModal.on{display:block}'
        '.fk-cross-dlg{width:100%;max-height:72vh;background:var(--bg);border:1px solid var(--border);border-radius:10px;display:flex;flex-direction:column;box-shadow:0 12px 48px rgba(0,0,0,.55);overflow:hidden}'
        '.fk-cross-kw{color:var(--accent);font-size:12px;margin-left:6px}'
        '.fk-cross-kw.empty{color:var(--muted)}'
        '.fk-cross-bar{display:flex;align-items:center;gap:8px;padding:10px 12px;background:var(--surface);border-bottom:1px solid var(--border);font-size:13px;flex-wrap:wrap}'
        '.fk-cross-bar .t{font-weight:700}'
        '.fk-cross-bar select{background:var(--surface2);color:var(--text);border:1px solid var(--border);border-radius:6px;padding:4px 8px;font-size:12px}'
        '.fk-cross-bar button{background:var(--surface2);color:var(--text);border:1px solid var(--border);border-radius:6px;padding:4px 10px;font-size:12px;cursor:pointer}'
        '.fk-cross-bar button.on{background:var(--accent);color:#05101c;border-color:var(--accent);font-weight:700}'
        '.fk-cross-bar .cnt{color:var(--muted);font-size:12px}'
        '.fk-cross-bar .x{margin-left:auto;cursor:pointer;color:var(--muted);font-size:20px;line-height:1;padding:0 4px}'
        '.fk-cross-bar .x:hover{color:var(--text)}'
        '.fk-cross-search{position:fixed;left:-9999px;top:0;width:1px;height:1px;opacity:0;border:0;padding:0;background:transparent;color:transparent;font-size:16px}'
        '.fk-cross-body{overflow:auto;flex:1;min-height:0}'
        '.fk-cross-body table{width:100%;border-collapse:collapse;font-size:12.5px}'
        '.fk-cross-body th{position:sticky;top:0;background:var(--surface);color:var(--muted);padding:7px 10px;text-align:left;border-bottom:1px solid var(--border);white-space:nowrap}'
        '.fk-cross-body td{padding:6px 10px;border-bottom:1px solid rgba(30,45,74,.45);white-space:nowrap}'
        '.fk-cross-body tr:hover td{background:rgba(56,189,248,.08);cursor:pointer}'
        '.fk-cross-badge{display:inline-block;padding:1px 9px;border-radius:9px;font-size:11.5px;font-weight:700}'
        '.fk-cross-badge.golden{background:rgba(239,68,68,.16);color:var(--up)}'
        '.fk-cross-badge.death{background:rgba(25,195,125,.16);color:var(--down)}'
        '.fk-cross-empty{padding:28px;text-align:center;color:var(--muted)}'
        '</style>'
        '<div id="fkCrossModal">'
        '<div class="fk-cross-dlg">'
        '<div class="fk-cross-bar">'
        '<span class="t">金叉/死叉</span>'
        '<input id="fkCrossSearch" class="fk-cross-search" autocomplete="off" autocorrect="off" autocapitalize="off" spellcheck="false" oninput="fkCrossOnInput()">'
        f'<select id="fkCrossPeriod" onchange="fkCrossOnPeriod()" title="周期(仅筛本交易日页面信号)">{_cross_popts}</select>'
        '<button id="fkCrossTabAll" class="on" onclick="fkCrossSetState(\'all\')">全部</button>'
        '<button id="fkCrossTabGolden" onclick="fkCrossSetState(\'golden\')">金叉中</button>'
        '<button id="fkCrossTabDeath" onclick="fkCrossSetState(\'death\')">死叉中</button>'
        '<span class="cnt" id="fkCrossCount"></span>'
        '<span class="fk-cross-kw empty" id="fkCrossKw">输入以模糊查询…</span>'
        '<span class="x" onclick="fkCrossClose()">&times;</span>'
        '</div>'
        '<div class="fk-cross-body" id="fkCrossBody"><div class="fk-cross-empty">输入任意字符即可在本页信号中即时筛选…</div></div>'
        '</div></div>'
    )
    return html


def _fk_detail_script(symbol, period, mark_ts_ms=0):
    """生成期货K线详情页的 JS(指标选择面板 + 动态多副图)。"""
    sym_js = json.dumps(symbol)
    per_js = json.dumps(period)
    mts_js = int(mark_ts_ms or 0)
    js = (
        "<script>\n"
        + "var FK_SYMBOL = " + sym_js + ";\n"
        + "var FK_PERIOD = " + per_js + ";\n"
        + "var FK_MARK_TS_MS = " + str(mts_js) + ";\n"
        + '''var FK_CHART=null;
var FK_LAST=null;
var FK_SELECTED={MA:true,BOLL:true,VOL:true,OI:true,OID:true,MACD:true};
var FK_TIP_FOLLOW=false;   // 光标信息面板位置: false=固定停靠图表右上角(默认); true=跟随光标。localStorage 持久化
var FK_LOADED_COUNT=0;      // 当前已加载的历史根数
var FK_EARLIEST=false;      // 是否已到免费账户历史最早
var FK_LOADING_MORE=false;  // 防止"加载更早"并发
var FK_MAX_COUNT=1500;      // 单次最大历史根数(翻页每页固定 500, 不受此限瓶颈)
var FK_EARLIEST_DT=null;    // 当前窗口最左一根的 datetime(纳秒), 翻页时作为 end_dt 锚点
var FK_ZOOM={start:0,end:100}; // 当前缩放视图(百分比), 加载更早后据此保持原视图
var FK_LEGEND_SYNC=false;      // 防止 legendselectchanged 递归触发
var FK_MACD_ZERO_BAND=0;       // 监控面板设置的 MACD 距零线范围(±带宽)
var FK_MACD_ZERO_LINE=0;       // 监控面板设置的 MACD 零线位置(默认值0, 可设定为任意值如 800)
var FK_MACD_DIF_IDX=-1;        // MACD 副图 DIF 系列的 series 索引(供 setOption 按 id 定位)
var FK_MACD_AXIS_IDX=-1;       // MACD 副图对应的 grid/axis 索引(convertToPixel 用)
var FK_CROSS_DATA=[];          // 当前 K 线的 MACD 金叉/死叉交叉数据(供 dataZoom 拖拽时重绘标记)
var FK_CROSS_TIP_BOUND=false;   // 金叉/死叉自定义悬浮提示框的 mouseover/mouseout 监听是否已注册
var FK_IND={
  MA:{name:'MA',overlay:true,lines:[{k:'ma5',n:'MA5',c:'#f0b90b'},{k:'ma10',n:'MA10',c:'#2dd4ff'},{k:'ma20',n:'MA20',c:'#e056fd'},{k:'ma60',n:'MA60',c:'#ffffff'}]},
  BOLL:{name:'BOLL',overlay:true,lines:[{k:'bollUpper',n:'BOLL上',c:'#ffa940'},{k:'bollMid',n:'BOLL中',c:'#ffd666'},{k:'bollLower',n:'BOLL下',c:'#ffa940'}]},
  VOL:{name:'成交量',sub:true,type:'bar',k:'volume',c:'#3a6ea5'},
  OI:{name:'持仓量',sub:true,type:'bar',k:'oi',c:'#722ed1'},
  OID:{name:'日增仓',sub:true,type:'bar',k:'oiDiff',c:'#13c2c2'},
  MACD:{name:'MACD',sub:true,lines:[{k:'macdDif',n:'DIF',c:'#f0b90b'},{k:'macdDea',n:'DEA',c:'#2dd4ff'},{k:'macdBar',n:'MACD',c:'#ff4d4f',bar:true}]},
  RSI:{name:'RSI',sub:true,lines:[{k:'rsi6',n:'RSI6',c:'#f0b90b'},{k:'rsi12',n:'RSI12',c:'#2dd4ff'}]},
  KDJ:{name:'KDJ',sub:true,lines:[{k:'kdjK',n:'K',c:'#f0b90b'},{k:'kdjD',n:'D',c:'#2dd4ff'},{k:'kdjJ',n:'J',c:'#ff4d4f'}]},
  OBV:{name:'OBV',sub:true,type:'line',k:'obv',c:'#19c37d'},
  VR:{name:'VR',sub:true,type:'line',k:'vr',c:'#19c37d'},
  VROC:{name:'VROC',sub:true,type:'line',k:'vroc',c:'#19c37d'},
  WVAD:{name:'WVAD',sub:true,type:'line',k:'wvad',c:'#19c37d'},
  PVT:{name:'PVT',sub:true,type:'line',k:'pvt',c:'#19c37d'},
  AD:{name:'AD',sub:true,type:'line',k:'ad',c:'#19c37d'},
  VOLR:{name:'量比',sub:true,type:'line',k:'volRatio',c:'#fa8c16'},
  ATR:{name:'ATR',sub:true,type:'line',k:'atr14',c:'#fa8c16'},
  CCI:{name:'CCI',sub:true,type:'line',k:'cci14',c:'#fa8c16'}
};
function fkBuildIndBar(){
  var bar=document.getElementById('fkIndBar');
  var h='<span class="ind-label">指标:</span>';
  for(var key in FK_IND){
    var act=FK_SELECTED[key]?' active':'';
    h+='<span class="ind-btn'+act+'" data-ind="'+key+'" onclick="fkToggleInd(\\''+key+'\\')">'+FK_IND[key].name+'</span>';
  }
  bar.innerHTML=h;
}
function fkToggleInd(key){
  FK_SELECTED[key]=!FK_SELECTED[key];
  fkBuildIndBar();
  if(FK_LAST) fkRender(FK_LAST);
}
// 光标信息面板: 切换"跟随光标 / 固定停靠右上角"。
// 位置回调在每次显示时才读 FK_TIP_FOLLOW, 所以改完立刻生效, 不需要重绘图表(无闪屏);
// 只把当前已显示的那一个先藏掉, 免得它停在新旧位置中间。
function fkToggleTipFollow(el){
  FK_TIP_FOLLOW=!!(el && el.checked);
  try{ localStorage.setItem('fkTipFollow', FK_TIP_FOLLOW?'1':'0'); }catch(e){}
  if(FK_CHART){ try{ FK_CHART.dispatchAction({type:'hideTip'}); }catch(e){} }
}
function fkRestoreTipFollow(){
  var v='0';
  try{ v=localStorage.getItem('fkTipFollow')||'0'; }catch(e){}
  FK_TIP_FOLLOW=(v==='1');
  var cb=document.getElementById('fkTipFollow');
  if(cb) cb.checked=FK_TIP_FOLLOW;   // 默认不勾选 = 停靠右上角
}
function fkLocate(idx){
  if(!FK_CHART||!FK_LAST) return;
  var n=FK_LAST.categories.length; if(n<2) return;
  var pct=idx/(n-1)*100;
  var start=Math.max(0,pct-18), end=Math.min(100,pct+18);
  FK_CHART.dispatchAction({type:'dataZoom',start:start,end:end});
}
function fkRender(data, replace){
  if(replace===undefined) replace=true;
  FK_LAST=data;
  var chartDiv=document.getElementById('fkChart');
  var up='#ff4d4f', down='#19c37d';
  var subs=[], overlays=[];
  for(var k in FK_IND){
    if(FK_IND[k].overlay && FK_SELECTED[k]) overlays.push(k);
    else if(FK_IND[k].sub && FK_SELECTED[k]) subs.push(k);
  }
  var S=subs.length;
  chartDiv.style.height = (540 + S*120) + 'px';
  if(!FK_CHART){
    FK_CHART=echarts.init(chartDiv);
    // 把K线拖/缩到最左端时, 自动加载更早历史(对齐"别人能往左拉看更早")
    FK_CHART.on('dataZoom', function(e){
      var st=(e.batch&&e.batch[0])?e.batch[0].start:(e.start!=null?e.start:100);
      var en=(e.batch&&e.batch[0])?e.batch[0].end:(e.end!=null?e.end:100);
      FK_ZOOM={start:st,end:en};
      fkDrawOverlay();
      fkRefreshMacdCrossMarks();   // 缩放/拖拽后, 按当前坐标系重算金叉/死叉标记的像素位置, 使其跟随 K 线
      if(st<=1 && !FK_EARLIEST && !FK_LOADING_MORE){ setTimeout(fkLoadEarlier, 200); }
    });
    // 金叉/死叉标记的自定义悬浮提示框: 独立于主图 axis tooltip, 鼠标移到标记上即显示精确时间/数据
    // 注: 此面板位置跟随 markPoint 像素坐标(默认落在 MACD 副图区域), 按原始行为保留
    if(!FK_CROSS_TIP_BOUND){
      FK_CROSS_TIP_BOUND=true;
      FK_CHART.on('mouseover', function(p){
        if(p.componentType==='markPoint' && p.data && p.data._tip){
          var el=document.getElementById('fkCrossTip'); if(!el) return;
          el.innerHTML=p.data._tip; el.style.display='block';
          // 先按默认右下放置, 下一帧根据实际尺寸 + 容器边界做翻转/裁剪, 避免放大后超出画布
          el.style.left=(p.data.x+14)+'px'; el.style.top=(p.data.y-12)+'px';
          var host=FK_CHART.getDom();
          if(host){
            requestAnimationFrame(function(){
              var ew=el.offsetWidth||0, eh=el.offsetHeight||0;
              var cw=host.clientWidth||0, ch=host.clientHeight||0;
              if(!ew || !cw) return;
              var left=p.data.x+14, top=p.data.y-12;
              // 右边界溢出 -> 放到标记左侧
              if(left+ew > cw-4) left = p.data.x - ew - 14;
              // 左边界溢出 -> 靠左留边
              if(left < 4) left = 4;
              // 下边界溢出 -> 上移
              if(top+eh > ch-4) top = ch - eh - 4;
              // 上边界溢出 -> 下移
              if(top < 4) top = 4;
              el.style.left = left+'px'; el.style.top = top+'px';
            });
          }
        }
      });
      FK_CHART.on('mouseout', function(p){
        if(p.componentType==='markPoint' && p.data && p.data._tip){
          var el=document.getElementById('fkCrossTip'); if(el) el.style.display='none';
        }
      });
    }
    // 顶部 ECharts 图例点击也要同步到 FK_SELECTED, 否则点了会失效/下次重绘又出来
    FK_CHART.on('legendselectchanged', function(e){
      if(FK_LEGEND_SYNC) return;
      var name=e.name;
      for(var key in FK_IND){
        var cfg=FK_IND[key], matched=false;
        if(cfg.name && cfg.name===name) matched=true;
        if(!matched && cfg.lines){
          for(var li=0;li<cfg.lines.length;li++){ if(cfg.lines[li].n===name){ matched=true; break; } }
        }
        if(matched){
          FK_LEGEND_SYNC=true;
          FK_SELECTED[key]=!FK_SELECTED[key];
          fkBuildIndBar();
          if(FK_LAST) fkRender(FK_LAST, true);
          FK_LEGEND_SYNC=false;
          break;
        }
      }
    });
  }
  FK_CHART.resize();
  var topPad=6, gap=3, mainH=(S===0)?88:42;
  var subH=(S===0)?0:Math.max(8,(100-topPad-mainH-gap*(S+1))/S);
  var tops=[topPad]; var cur=topPad+mainH+gap;
  for(var i=0;i<S;i++){ tops.push(cur); cur+=subH+gap; }
  var grids=[{left:66,right:24,top:tops[0]+'%',height:mainH+'%'}];
  var xAxes=[{type:'category',data:data.categories,scale:true,axisLine:{lineStyle:{color:'#3a4a5e'}},axisLabel:{color:'#9fb3c8'},splitLine:{show:false}}];
  var yAxes=[{scale:true,splitLine:{lineStyle:{color:'#1a2535'}},axisLabel:{color:'#9fb3c8'}}];
  var series=[{name:'K线',type:'candlestick',data:data.kline,xAxisIndex:0,yAxisIndex:0,itemStyle:{color:up,color0:down,borderColor:up,borderColor0:down}}];
  var legendData=['K线'];
  for(var oi=0;oi<overlays.length;oi++){
    var ov=FK_IND[overlays[oi]];
    for(var li=0;li<ov.lines.length;li++){
      var ln=ov.lines[li];
      legendData.push(ln.n);
      series.push({name:ln.n,type:'line',data:data[ln.k],xAxisIndex:0,yAxisIndex:0,smooth:false,showSymbol:false,lineStyle:{width:1,color:ln.c}});
    }
  }
  var macdDifIdx=-1;
  for(var si=0;si<S;si++){
    var gi=si+1;
    grids.push({left:66,right:24,top:tops[gi]+'%',height:subH+'%'});
    xAxes.push({type:'category',gridIndex:gi,data:data.categories,axisLabel:{show:false},axisLine:{lineStyle:{color:'#3a4a5e'}},axisTick:{show:false}});
    yAxes.push({gridIndex:gi,scale:true,splitNumber:2,axisLabel:{color:'#9fb3c8'},axisLine:{show:false},axisTick:{show:false},splitLine:{lineStyle:{color:'#16202e'}}});
    var cfg=FK_IND[subs[si]];
    if(cfg.lines){
      for(var l2=0;l2<cfg.lines.length;l2++){
        var l3=cfg.lines[l2];
        legendData.push(l3.n);
        if(l3.bar){
          // MACD 柱状图: 每根柱子单独着色(正红负绿), series 级颜色固定为红色供图例使用
          var barData=data[l3.k].map(function(v){ return {value:v, itemStyle:{color:(v>=0)?'#ff4d4f':'#19c37d'}}; });
          series.push({name:l3.n,type:'bar',xAxisIndex:gi,yAxisIndex:gi,data:barData,itemStyle:{color:'#ff4d4f'}});
        } else {
          series.push({id:(l3.n==='DIF'?'fkMacdDif':undefined),name:l3.n,type:'line',data:data[l3.k],xAxisIndex:gi,yAxisIndex:gi,smooth:false,showSymbol:false,lineStyle:{width:1,color:l3.c}});
          if(subs[si]==='MACD' && l3.n==='DIF') macdDifIdx=series.length-1;
        }
      }
    } else if(cfg.type==='bar'){
      legendData.push(cfg.name);
      series.push({name:cfg.name,type:'bar',xAxisIndex:gi,yAxisIndex:gi,data:data[cfg.k],itemStyle:{color:cfg.c}});
    } else {
      legendData.push(cfg.name);
      series.push({name:cfg.name,type:'line',data:data[cfg.k],xAxisIndex:gi,yAxisIndex:gi,smooth:false,showSymbol:false,lineStyle:{width:1,color:cfg.c}});
    }
  }
  // ===== 形态信号: 支撑/压力位 + 顶/底背离 + MACD 金叉/死叉 =====
  var an = data.analysis||{support:[],resistance:[],divergences:[],macd_crosses:[]};
  var divs = an.divergences||[];
  var crosses = an.macd_crosses||[];
  var mg = subs.indexOf('MACD');
  var macdGrid = mg>=0 ? mg+1 : -1;
  // 主图: 支撑/压力位 水平线 (markLine)
  var mlData=[];
  for(var ri=0;ri<(an.resistance||[]).length;ri++){
    mlData.push({yAxis:an.resistance[ri].price, lineStyle:{color:'#ff4d4f',type:'dashed',width:1}, label:{formatter:'压力 '+an.resistance[ri].price, color:'#ff4d4f', position:'end', fontSize:11}});
  }
  for(var si2=0;si2<(an.support||[]).length;si2++){
    mlData.push({yAxis:an.support[si2].price, lineStyle:{color:'#19c37d',type:'dashed',width:1}, label:{formatter:'支撑 '+an.support[si2].price, color:'#19c37d', position:'end', fontSize:11}});
  }
  if(mlData.length) series[0].markLine={symbol:'none',silent:true,data:mlData,tooltip:{show:false}};
  // 信号回顾竖线标记(mark_ts, 来自监控回顾页深链): 在离信号时间最近的 K 线处打一条竖直虚线
  if(window.FK_MARK_TS_MS){
    var _dts=data.datetimes||[];
    if(_dts.length){
      var _tgt=(window.FK_MARK_TS_MS)*1000000;   // epoch ms(UTC) -> ns, 与 data.datetimes 对齐
      var _bi=-1,_bd=Infinity;
      for(var _di=0;_di<_dts.length;_di++){ var _dd=Math.abs((_dts[_di]||0)-_tgt); if(_dd<_bd){_bd=_dd;_bi=_di;} }
      if(_bi>=0){
        if(!series[0].markLine){ series[0].markLine={symbol:'none',silent:true,data:[],tooltip:{show:false}}; }
        series[0].markLine.data.push({xAxis:data.categories[_bi], lineStyle:{color:'#ffd54f',type:'dashed',width:1.5}, label:{show:true,formatter:'信号',color:'#ffd54f',position:'end',fontSize:11}});
      }
    }
  }
  // MACD 金叉/死叉标记: 这里只记录索引与交叉数据, 真正的像素定位在 FK_CHART.setOption 之后
  // 由 fkRefreshMacdCrossMarks() 用 convertToPixel 完成。这样在 dataZoom 缩放/拖拽时, 也能在
  // 事件中按"当前坐标系"重算像素坐标, 标记始终跟随 K 线移动(不会停在原地)。
  if(macdDifIdx>=0){ FK_MACD_DIF_IDX=macdDifIdx; FK_MACD_AXIS_IDX=macdGrid; FK_CROSS_DATA=crosses;
    // 零线范围带: 以用户设定的零线(zero_line)为中心, ±FK_MACD_ZERO_BAND 的阴影区 + 上下边界虚线 + 零线本体
    var zline=parseFloat(FK_MACD_ZERO_LINE)||0;
    var zband=parseFloat(FK_MACD_ZERO_BAND)||0;
    if(zband>0){
      series[macdDifIdx].markArea={
        silent:true,
        itemStyle:{color:'rgba(240,185,11,0.10)'},
        data:[[{yAxis:zline-zband},{yAxis:zline+zband}]],
        label:{show:false}
      };
      series[macdDifIdx].markLine={
        symbol:'none',silent:true,
        lineStyle:{color:'#f0b90b',type:'dashed',width:1},
        data:[
          {yAxis:zline+zband,label:{formatter:''+(zline+zband),color:'#f0b90b',fontSize:10}},
          {yAxis:zline-zband,label:{formatter:''+(zline-zband),color:'#f0b90b',fontSize:10}},
          {yAxis:zline,label:{formatter:'零线 '+zline,color:'#ffe08a',fontSize:10},lineStyle:{color:'#ffe08a',type:'solid',width:1.5}}
        ]
      };
    } else if(zline!==0){
      // 未设范围带宽, 但仍画出用户设定的零线位置
      series[macdDifIdx].markLine={
        symbol:'none',silent:true,
        lineStyle:{color:'#ffe08a',type:'solid',width:1.5},
        data:[{yAxis:zline,label:{formatter:'零线 '+zline,color:'#ffe08a',fontSize:10}}]
      };
    }
  }
  // 背离连线: 主图价格侧 + MACD 副图指标侧
  var priceColor={top:'#ff4d4f',bottom:'#19c37d'};
  for(var di=0;di<divs.length;di++){
    var d=divs[di]; var col=priceColor[d.type]; var lbl=(d.type==='top'?'顶背离':'底背离');
    series.push({type:'line',xAxisIndex:0,yAxisIndex:0,data:[{value:[d.x1,d.p1]},{value:[d.x2,d.p2]}],showSymbol:true,symbol:'circle',symbolSize:5,lineStyle:{color:col,width:1.5,type:'dashed'},itemStyle:{color:col},label:{show:true,formatter:lbl,position:'end',color:col,fontSize:12},tooltip:{show:false},silent:true,z:6});
    if(macdGrid>=0){
      series.push({type:'line',xAxisIndex:macdGrid,yAxisIndex:macdGrid,data:[{value:[d.x1,d.i1]},{value:[d.x2,d.i2]}],showSymbol:true,symbol:'circle',symbolSize:5,lineStyle:{color:col,width:1.5,type:'dashed'},itemStyle:{color:col},tooltip:{show:false},silent:true,z:6});
    }
  }
  var xIdxAll=[]; for(var xi=0;xi<grids.length;xi++) xIdxAll.push(xi);
  // 主图白色指标面板(轴 tooltip): 仅在鼠标位于 K 线主图(grid 0)区域时显示,
  // 落在下方 MACD/VOL 等副图区域时不显示(返回屏外坐标, 依赖 #fkChartWrap 的 overflow:hidden 裁掉)
  // 位置: 默认(不勾选)固定停靠在图表右上角 —— 面板不再跟着鼠标跑, 不遮挡正在看的那一段;
  //       勾选"提示框跟随光标"后恢复 point 跟随。由 FK_TIP_FOLLOW 控制, 开关实时生效(不重绘)。
  function fkMainGridRect(){
    try{ var g=FK_CHART.getModel().getComponent('grid',0); if(g && g.coordinateSystem) return g.coordinateSystem.getRect(); }catch(e){}
    return null;
  }
  var opt={
    backgroundColor:'transparent', animation:false,
    legend:{data:legendData,textStyle:{color:'#9fb3c8'},top:0,type:'scroll'},
    tooltip:{trigger:'axis',axisPointer:{type:'cross'},transitionDuration:0,
      position:function(point,params,dom,rect,size){
        var mr=fkMainGridRect();
        if(mr && (point[1]<mr.y || point[1]>mr.y+mr.height)) return [-99999,-99999];
        if(FK_TIP_FOLLOW) return point;              // 勾选: 跟随光标(原行为)
        var vw=(size&&size.viewSize)?size.viewSize[0]:0;
        var vh=(size&&size.viewSize)?size.viewSize[1]:0;
        var cw=(size&&size.contentSize)?size.contentSize[0]:0;
        var ch=(size&&size.contentSize)?size.contentSize[1]:0;
        if(!vw) return point;                        // 取不到尺寸时退回跟随, 不产生异常
        if(!cw) cw=236; if(!ch) ch=0;
        var x=vw-cw-12; if(x<8) x=8;                 // 贴右边缘(留 12px 内边距)
        var y=28;                                    // 让开顶部图例行
        if(ch && vh && y+ch>vh-8) y=Math.max(8, vh-ch-8);
        return [x,y];
      }},
    axisPointer:{link:[{xAxisIndex:'all'}]},
    grid:grids,
    xAxis:xAxes,
    yAxis:yAxes,
    dataZoom:[{type:'inside',xAxisIndex:xIdxAll,start:FK_ZOOM.start,end:FK_ZOOM.end},{type:'slider',xAxisIndex:xIdxAll,bottom:2,height:14,start:FK_ZOOM.start,end:FK_ZOOM.end,textStyle:{color:'#9fb3c8'}}],
    series:series
  };
  FK_CHART.setOption(opt, replace);   // replace=true 全量重建(切周期/切指标); false=合并模式(仅更新数据, 加载更早时丝滑拼接不闪屏)
  var q=data.quote||{};
  var h='';
  if(q.last!=null){
    var cls = q.change>0?'up':(q.change<0?'down':'');
    var sign = q.change>0?'+':'';
    h += '<span class="q-item">最新价<span class="q-val '+cls+'">'+q.last+'</span></span>';
    if(q.change!=null) h += '<span class="q-item">涨跌<span class="q-val '+cls+'">'+sign+q.change+' ('+sign+q.change_pct+'%)</span></span>';
    if(q.pre_close!=null) h += '<span class="q-item">昨收<span class="q-val">'+q.pre_close+'</span></span>';
  } else {
    h = '<span class="q-item">最新价<span class="q-val">—</span></span><span class="q-item">（无实时tick）</span>';
  }
  h += '<span class="q-item">周期<span class="q-val">'+data.period_label+'</span></span>';
  if(data.real_symbol && data.real_symbol!=FK_SYMBOL) h += '<span class="q-item">真实合约<span class="q-val">'+data.real_symbol+'</span></span>';
  document.getElementById('fkQuote').innerHTML = h;
  fkDrawOverlay();
  fkRefreshMacdCrossMarks();   // setOption 完成后, 把金叉/死叉标记定位到后一根 bar（长短线交汇的后一节点）
}
// 用 convertToPixel 按"当前坐标系"把 MACD 金叉/死叉标记定位到后一根 bar（长短线交汇的后一节点, X=idx, Y=DIF[i]）。
// 初始渲染后调用一次; 每次 dataZoom 缩放/拖拽也调用, 使标记随 K 线移动而不再静止。
function fkRefreshMacdCrossMarks(){
  if(!FK_CHART || FK_MACD_DIF_IDX<0) return;
  var data=FK_LAST; if(!data) return;
  // 确保自定义悬浮提示框容器存在(绝对定位于图表容器内, 不干扰主图 axis tooltip)
  var host=FK_CHART.getDom();
  if(host){
    if(getComputedStyle(host).position==='static') host.style.position='relative';
    if(!document.getElementById('fkCrossTip')){
      var tipEl=document.createElement('div'); tipEl.id='fkCrossTip';
      tipEl.style.cssText='position:absolute;display:none;z-index:60;pointer-events:none;background:rgba(18,20,28,0.96);border:1px solid #3a3f4b;border-radius:6px;padding:8px 10px;font-size:12px;color:#e8eaed;line-height:1.7;white-space:normal;max-width:260px;box-shadow:0 6px 16px rgba(0,0,0,0.5);';
      host.appendChild(tipEl);
    }
  }
  var crosses=FK_CROSS_DATA||[];
  var mp=[];
  function _v(arr,ix){ var v=(arr&&arr[ix]!=null)?arr[ix]:null; return (v==null)?'—':Number(v).toFixed(2); }
  for(var ci=0;ci<crosses.length;ci++){
    var cx=crosses[ci];
    var isGolden=cx.type==='golden';
    var col=isGolden?'#ff4d4f':'#19c37d';
    var lbl=isGolden?'金叉':'死叉';
    // X: 后一根 bar 整数下标; Y: 该 bar 的 DIF 值(长短线交汇的后一节点)
    var xpos=cx.idx;
    var yv=(cx.dif!=null)?cx.dif:(data.macdDif?data.macdDif[cx.idx]:null);
    if(yv==null || xpos==null) continue;
    var px=null, py=null;
    try{
      px = FK_CHART.convertToPixel({xAxisIndex:FK_MACD_AXIS_IDX}, xpos);
      py = FK_CHART.convertToPixel({yAxisIndex:FK_MACD_AXIS_IDX}, yv);
    }catch(e){ px=null; py=null; }
    if(px!=null && py!=null){
      // tooltip: 后一根 bar 的 DIF/DEA 与收盘(悬停标记时由自定义提示框显示)
      var tip = '<b style="color:'+col+'">'+lbl+'</b>（后一根 bar #'+xpos+'）<br>'
              + 'DIF: <b>'+_v(data.macdDif,xpos)+'</b> / DEA: '+_v(data.macdDea,xpos)+'<br>'
              + '收盘: '+(cx.price!=null?Number(cx.price).toFixed(2):'—');
      mp.push({_tip:tip, name:lbl, x:px, y:py, itemStyle:{color:col},
        symbol:isGolden?'triangle':'diamond', symbolSize:14, symbolRotate:isGolden?0:180,
        label:{show:true,formatter:lbl,position:'top',color:'#fff',fontSize:10,backgroundColor:col,padding:[2,4],borderRadius:3,offset:[0,-4]},
        tooltip:{show:false}});
    }
  }
  try{
    // 按 id 定位 DIF 系列, 仅更新 markPoint(不影响已有的 markArea/markLine);
    // silent:false 以触发 mouseover 供自定义提示框; tooltip.show:false 关闭 echarts 自带提示(用自定义 div)
    FK_CHART.setOption({series:[{id:'fkMacdDif', markPoint:{data:mp, silent:false, z:7, animation:false, tooltip:{show:false}}}]});
  }catch(e){}
}
function fkLoad(p, cnt){
  FK_PERIOD=p;
  var btns=document.querySelectorAll('.period-bar button');
  for(var i=0;i<btns.length;i++){ btns[i].className=(btns[i].getAttribute('data-p')===p)?'active':''; }
  var url='api/kline?symbol='+encodeURIComponent(FK_SYMBOL)+'&period='+p;
  if(cnt) url+='&count='+cnt;
  fetch(url).then(function(r){return r.json();}).then(function(d){
    if(d.ok){
      FK_LAST=d; fkRender(d);
      FK_LOADED_COUNT=d.categories.length;
      FK_EARLIEST_DT = (d.earliest_dt!=null)? d.earliest_dt : null;   // 记录最左根时间, 供翻页锚定
      if(!cnt){ FK_EARLIEST = !(d.has_more); FK_ZOOM={start:0,end:100}; }   // 切周期: 重置"已到最早"与视图
      if(cnt && d.categories.length<cnt){ FK_EARLIEST=true; }  // 返回少于请求=已到历史最早
      fkSetLoadBtn();
    } else { document.getElementById('fkQuote').innerHTML='<span class="q-item">'+(d.error||'无数据')+'</span>'; }
  }).catch(function(e){ document.getElementById('fkQuote').innerHTML='<span class="q-item">请求失败: '+e+'</span>'; });
}
// 监控面板调用: 设置 MACD 零线位置 / 范围带阈值, 并刷新当前图表
window.fkSetMacdZeroLine=function(v){
  FK_MACD_ZERO_LINE=parseFloat(v)||0;
  if(FK_CHART && FK_LAST) fkRender(FK_LAST, true);
};
window.fkSetMacdZeroBand=function(v){
  FK_MACD_ZERO_BAND=parseFloat(v)||0;
  if(FK_CHART && FK_LAST) fkRender(FK_LAST, true);
};
function fkSetLoadBtn(){
  var b=document.getElementById('fkLoadMore'); if(!b) return;
  if(FK_EARLIEST){ b.innerText='已到最早历史 ('+FK_LOADED_COUNT+'根)'; b.className='ind-btn fk-disabled'; }
  else if(FK_LOADING_MORE){ b.innerText='加载更早中…'; b.className='ind-btn'; }
  else { b.innerText='加载更早 ('+FK_LOADED_COUNT+'根)'; b.className='ind-btn'; }
}
function fkConcatHist(prev, more){
  // more = 更早的历史段(end_dt 之前), prev = 现有数据; 把 more 拼到 prev 前面
  if(!more || !more.categories || !more.categories.length) return prev;
  if(!prev || !prev.categories || !prev.categories.length) return more;
  var out={};
  for(var k in prev){ if(!Array.isArray(prev[k])) out[k]=prev[k]; }  // 标量字段保留 prev(如实时 quote)
  var md = more.datetimes||[];
  var pd = prev.datetimes||[];
  var cut = md.length;   // 默认去掉全部(若 more 全部与 prev 首根重叠)
  for(var i=md.length-1;i>=0;i--){ if(md[i] < pd[0]){ cut=i+1; break; } }  // 仅保留早于 prev 首根的更历史部分
  var N = md.length - cut;
  for(var k2 in prev){
    if(Array.isArray(prev[k2])){
      var m = Array.isArray(more[k2]) ? more[k2].slice(cut) : [];
      out[k2] = m.concat(prev[k2]);
    }
  }
  // 合并信号: 旧信号索引整体 +N(历史插在前面), 新段信号保持
  try{
    var pa = prev.analysis||{support:[],resistance:[],divergences:[],macd_crosses:[]};
    var ma = more.analysis||{support:[],resistance:[],divergences:[],macd_crosses:[]};
    function shiftIdx(arr){ if(!arr) return []; return arr.map(function(x){ var y={}; for(var z in x){ y[z]=x[z]; } if(y.idx!=null) y.idx+=N; if(y.x1!=null) y.x1+=N; if(y.x2!=null) y.x2+=N; return y; }); }
    out.analysis={ support:shiftIdx(pa.support).concat(ma.support||[]), resistance:shiftIdx(pa.resistance).concat(ma.resistance||[]), divergences:shiftIdx(pa.divergences).concat(ma.divergences||[]), macd_crosses:shiftIdx(pa.macd_crosses).concat(ma.macd_crosses||[]) };
  }catch(e){ out.analysis = prev.analysis; }
  out.earliest_dt = (more.earliest_dt!=null)? more.earliest_dt : (prev.earliest_dt!=null? prev.earliest_dt : null);
  out.has_more = more.has_more;
  out.loaded_count = (out.categories?out.categories.length:0);
  return out;
}
function fkLoadEarlier(){
  if(FK_EARLIEST || FK_LOADING_MORE) return;
  if(FK_EARLIEST_DT==null) return;   // 无锚点, 无法翻页
  FK_LOADING_MORE=true; fkSetLoadBtn();
  var prevLen=FK_LOADED_COUNT;
  var prevZoom={start:FK_ZOOM.start, end:FK_ZOOM.end};   // 加载前先记录当前缩放视图(可能放大过的任意区间)
  var page=500;
  var url='api/kline?symbol='+encodeURIComponent(FK_SYMBOL)+'&period='+FK_PERIOD+'&count='+page+'&end_dt='+FK_EARLIEST_DT;
  fetch(url).then(function(r){return r.json();}).then(function(d){
    FK_LOADING_MORE=false;
    if(d.ok && d.categories && d.categories.length){
      var merged=fkConcatHist(FK_LAST, d);
      var newLen=merged.categories.length;
      if(newLen<=prevLen){ FK_EARLIEST=true; fkSetLoadBtn(); return; }  // 无新增 => 已到历史最早
      var N=newLen-prevLen;
      // 保持当前视图 bar 不动: 旧数据索引整体右移 N 根(新历史插在左侧)
      if(prevLen>1 && newLen>1){
        var obS=prevZoom.start/100*(prevLen-1);
        var obE=prevZoom.end/100*(prevLen-1);
        FK_ZOOM={ start:(obS+N)/(newLen-1)*100, end:(obE+N)/(newLen-1)*100 };
      }
      FK_LAST=merged;
      FK_LOADED_COUNT=newLen;
      FK_EARLIEST_DT=(merged.earliest_dt!=null)?merged.earliest_dt:FK_EARLIEST_DT;
      if(d.has_more===false) FK_EARLIEST=true;   // 后端明确无更早
      fkRender(merged, false);   // 合并模式: 不重建整图, 丝滑拼接
      fkSetLoadBtn();
    } else if(d.ok){ FK_EARLIEST=true; fkSetLoadBtn(); }  // 返回空 => 到头
    else { fkSetLoadBtn(); }
  }).catch(function(e){ FK_LOADING_MORE=false; fkSetLoadBtn(); });
}
// ===== 划线分析 (透明 overlay canvas, 坐标用 ECharts 换算, 随缩放/翻页自动对齐) =====
var FK_DRAW={tool:'',color:'#ffd54f',active:false,drawings:[],temp:null,drag:null};
function fkToggleDrawPanel(e){ if(e) e.stopPropagation(); var p=document.getElementById('fkDrawPanel'); p.classList.toggle('show'); }
function fkSetDrawTool(t){
  FK_DRAW.tool=t; FK_DRAW.active=!!t;
  var btns=document.querySelectorAll('.fk-draw-tool'); for(var i=0;i<btns.length;i++){ btns[i].classList.toggle('active', btns[i].getAttribute('data-tool')===t); }
  var cv=document.getElementById('fkDrawCanvas'); if(cv){ cv.style.pointerEvents = t?'auto':'none'; fkSyncCanvas(); }
  var chart=document.getElementById('fkChart'); if(chart) chart.style.cursor = t?'crosshair':'';
}
function fkSetDrawColor(c){
  FK_DRAW.color=c;
  var sw=document.querySelectorAll('.fk-draw-color'); for(var i=0;i<sw.length;i++){ sw[i].classList.toggle('active', sw[i].getAttribute('data-color')===c); }
}
function fkExitDraw(){ FK_DRAW.active=false; FK_DRAW.tool=''; fkSetDrawTool(''); }
function fkClearDrawings(){ if(confirm('清空当前所有划线?')){ FK_DRAW.drawings=[]; fkDrawOverlay(); } }
function fkSyncCanvas(){
  var cv=document.getElementById('fkDrawCanvas'); if(!cv) return;
  var r=cv.getBoundingClientRect(); if(!r.width) r=document.getElementById('fkChart').getBoundingClientRect();
  cv.width=Math.round(r.width); cv.height=Math.round(r.height);
}
function fkGridRect(){
  try{
    var W=FK_CHART.getWidth(), H=FK_CHART.getHeight();
    var g=FK_CHART.getOption().grid[0];
    function px(v,tot){ if(typeof v==='number') return v; var s=String(v).replace('%',''); return parseFloat(s)/100*tot; }
    var left=px(g.left,W), right=px(g.right,W), top=px(g.top,H), height=px(g.height,H);
    return {x:left, y:top, w:(W-right)-left, h:height};
  }catch(e){ return {x:66,y:6,w:600,h:400}; }
}
function fkPxToData(px,py){ try{ return FK_CHART.convertFromPixel({xAxisIndex:0,yAxisIndex:0},[px,py]); }catch(e){ return null; } }
function fkDataToPx(xCat,yVal){
  var idx=FK_LAST.categories.indexOf(xCat); if(idx<0) return null;
  try{ var px=FK_CHART.convertToPixel({xAxisIndex:0}, idx); var py=FK_CHART.convertToPixel({yAxisIndex:0}, yVal); return [px,py]; }catch(e){ return null; }
}
function fkDrawOverlay(){
  var cv=document.getElementById('fkDrawCanvas'); if(!cv||!FK_CHART||!FK_LAST) return;
  fkSyncCanvas();
  var ctx=cv.getContext('2d'); ctx.clearRect(0,0,cv.width,cv.height);
  var rect=fkGridRect(); if(!rect) return;
  var gr={left:rect.x,top:rect.y,right:rect.x+rect.w,bottom:rect.y+rect.h};
  function seg(a,b,color,wid,dash){ ctx.strokeStyle=color; ctx.lineWidth=wid||1.5; ctx.setLineDash(dash||[]); ctx.beginPath(); ctx.moveTo(a[0],a[1]); ctx.lineTo(b[0],b[1]); ctx.stroke(); ctx.setLineDash([]); }
  function clip(){ ctx.save(); ctx.beginPath(); ctx.rect(gr.left,gr.top,gr.w,gr.h); ctx.clip(); }
  function one(d){
    ctx.strokeStyle=d.color; ctx.fillStyle=d.color; ctx.lineWidth=1.5;
    if(d.tool==='hline'){
      var py=FK_CHART.convertToPixel({yAxisIndex:0}, d.y1); if(py==null) return;
      clip(); seg([gr.left,py],[gr.right,py],d.color,1.3,[6,4]); ctx.restore();
    } else if(d.tool==='vline'){
      var pxi=FK_LAST.categories.indexOf(d.x1); if(pxi<0) return; var pxx=FK_CHART.convertToPixel({xAxisIndex:0}, pxi);
      clip(); seg([pxx,gr.top],[pxx,gr.bottom],d.color,1.3,[6,4]); ctx.restore();
    } else if(d.tool==='rect'){
      var p1=fkDataToPx(d.x1,d.y1), p2=fkDataToPx(d.x2,d.y2); if(!p1||!p2) return;
      clip(); ctx.strokeStyle=d.color; ctx.lineWidth=1.3; ctx.strokeRect(Math.min(p1[0],p2[0]),Math.min(p1[1],p2[1]),Math.abs(p2[0]-p1[0]),Math.abs(p2[1]-p1[1])); ctx.restore();
    } else if(d.tool==='text'){
      var pt=fkDataToPx(d.x1,d.y1); if(!pt) return;
      ctx.font='bold 13px Microsoft YaHei'; ctx.textBaseline='top'; ctx.fillStyle=d.color;
      ctx.fillText(d.text, pt[0]+3, pt[1]+3);
    } else {
      var a=fkDataToPx(d.x1,d.y1), b=fkDataToPx(d.x2,d.y2); if(!a||!b) return;
      clip();
      if(d.tool==='ray'){
        var dx=b[0]-a[0], dy=b[1]-a[1], k=dx!==0?dy/dx:0;
        var ex1,ey1,ex2,ey2;
        if(Math.abs(dx)<1e-6){ ex1=ex2=a[0]; ey1=gr.top; ey2=gr.bottom; }
        else { ex1=gr.left; ey1=a[1]+k*(gr.left-a[0]); ex2=gr.right; ey2=a[1]+k*(gr.right-a[0]); }
        seg([ex1,ey1],[ex2,ey2],d.color,1.5);
      } else { seg(a,b,d.color,1.5); }
      ctx.restore();
    }
  }
  for(var i=0;i<FK_DRAW.drawings.length;i++) one(FK_DRAW.drawings[i]);
  if(FK_DRAW.drag && FK_DRAW.temp){
    seg(FK_DRAW.drag[0], FK_DRAW.temp, FK_DRAW.color, 1.5, [5,4]);
  }
}
function fkDrawDown(e){
  if(!FK_DRAW.active || !FK_DRAW.tool) return;
  var cv=document.getElementById('fkDrawCanvas'); var r=cv.getBoundingClientRect();
  var px=e.clientX-r.left, py=e.clientY-r.top;
  if(FK_DRAW.tool==='text'){
    var txt=prompt('输入标注文字:','');
    if(txt){ var v=fkPxToData(px,py); if(v && FK_LAST.categories[Math.round(v[0])]!=null){ FK_DRAW.drawings.push({tool:'text',x1:FK_LAST.categories[Math.round(v[0])],y1:v[1],text:txt,color:FK_DRAW.color}); } }
    fkDrawOverlay(); return;
  }
  FK_DRAW.drag=[[px,py],[px,py]]; FK_DRAW.temp=[px,py];
}
function fkDrawMove(e){
  if(!FK_DRAW.drag) return;
  var cv=document.getElementById('fkDrawCanvas'); var r=cv.getBoundingClientRect();
  FK_DRAW.temp=[e.clientX-r.left, e.clientY-r.top]; fkDrawOverlay();
}
function fkDrawUp(e){
  if(!FK_DRAW.drag) return;
  var cv=document.getElementById('fkDrawCanvas'); var r=cv.getBoundingClientRect();
  var px=e.clientX-r.left, py=e.clientY-r.top; var a=FK_DRAW.drag[0];
  var v1=fkPxToData(a[0],a[1]), v2=fkPxToData(px,py);
  FK_DRAW.drag=null; FK_DRAW.temp=null;
  if(v1 && v2){
    var x1=FK_LAST.categories[Math.round(v1[0])], x2=FK_LAST.categories[Math.round(v2[0])];
    if(x1==null||x2==null){ fkDrawOverlay(); return; }
    var y1=v1[1], y2=v2[1];
    if(FK_DRAW.tool==='hline'){ y2=y1; x2=x1; }
    else if(FK_DRAW.tool==='vline'){ x2=x1; }
    if(FK_DRAW.tool!=='hline' && FK_DRAW.tool!=='vline' && Math.abs(px-a[0])<3 && Math.abs(py-a[1])<3){ fkDrawOverlay(); return; }
    FK_DRAW.drawings.push({tool:FK_DRAW.tool,x1:x1,y1:y1,x2:x2,y2:y2,color:FK_DRAW.color});
  }
  fkDrawOverlay();
}
(function(){
  var cv=document.getElementById('fkDrawCanvas');
  if(cv){ cv.addEventListener('mousedown', fkDrawDown); cv.addEventListener('mousemove', fkDrawMove); window.addEventListener('mouseup', fkDrawUp); }
})();
window.addEventListener('resize', function(){ if(FK_CHART){ FK_CHART.resize(); fkDrawOverlay(); } });
fkRestoreTipFollow();
fkBuildIndBar();
fkLoad(FK_PERIOD);
</script>
'''
    )
    return js


def _fk_scan_script():
    # [2026-11-16] 注入当前账号在短线量化页标注的多空 map(SHFE.cu -> ['long','short'], 可双向并存),
    # 供监控信号行/叉型弹窗按品种+方向显示星号。localStorage 仅做同源即时同步。
    try:
        _vm_owner = _current_owner() or "local"
        _vm_marks = short_term_quant._load_viewmarks(_vm_owner)
    except Exception:
        _vm_marks = {}
    # 🔴 双重 json.dumps: 内层产出 JSON 文本, 外层把它转成合法 JS 字符串字面量(带引号+转义)。
    #   直接拼单层 JSON 会得到 `JSON.parse({})`(对象字面量, 运行时抛 SyntaxError), 导致整个
    #   监控 <script> 块停止执行 -> 监控页无数据。node --check 只查语法, 查不出此类运行期错误。
    _vm_json = json.dumps(json.dumps(_vm_marks, ensure_ascii=False), ensure_ascii=False)
    return r'''
<script>
// [2026-11-16] 短线量化多空标注 map(权威值由服务端注入): {SHFE.cu:['long','short']} 可两方向并存
var FK_VIEW_MARKS=JSON.parse(''' + _vm_json + r''');
var FK_VIEW_MARK_KEY='sq_viewmark_map';
(function(){
  // localStorage 即时同步: 同源另一标签(短线量化)刚标注时, 以带时间戳的新值为准覆盖。
  try{
    var ls=localStorage.getItem(FK_VIEW_MARK_KEY);
    if(ls){ var m=JSON.parse(ls||'{}')||{}; var keys=Object.keys(m);
      if(keys.length) FK_VIEW_MARKS=m; }
  }catch(e){}
  // 监听同源 storage 事件: 短线量化标注后无需刷新, 监控页即时更新并重绘信号。
  window.addEventListener('storage', function(e){
    if(e.key!==FK_VIEW_MARK_KEY || !e.newValue) return;
    try{ FK_VIEW_MARKS=JSON.parse(e.newValue)||{}; }catch(err){ return; }
    if(typeof fkRenderAgg==='function') fkRenderAgg();
  });
})();
// [2026-11-16] 标注方向判定(单一真源): 返回 'bull'(看多+金叉) / 'bear'(看空+死叉) / ''。
//   prod_key 用 fkSubPrefix(主连/合约 -> SHFE.cu); 标注为方向数组, 可两方向并存。兼容旧单值格式。
function fkViewMarkSide(sym, sigState){
  var pk=fkSubPrefix(sym); if(!pk) return '';
  var mv=FK_VIEW_MARKS[pk]; if(!mv) return '';
  var arr=Object.prototype.toString.call(mv)==='[object Array]'?mv:[mv];
  if(sigState==='golden' && arr.indexOf('long')>=0) return 'bull';
  if(sigState==='death'  && arr.indexOf('short')>=0) return 'bear';
  return '';
}
// 整行浅色背景 class: bull=浅红 / bear=浅绿 / 空=无
function fkViewMarkRowCls(sym, sigState){
  var s=fkViewMarkSide(sym, sigState);
  return s?('fk-vm-row-'+s):'';
}
// [2026-11-24] 标注矛盾标黄判定(与 fkViewMarkSide 互补):
//   标注看空(short)却出多头(golden)信号 / 标注看多(long)却出空头(death)信号 -> true。
//   ⚠ 双向标注(long+short 并存) -> 多头空头都不标黄(返回 false)。
function fkViewMarkConflict(sym, sigState){
  var pk=fkSubPrefix(sym); if(!pk) return false;
  var mv=FK_VIEW_MARKS[pk]; if(!mv) return false;
  var arr=Object.prototype.toString.call(mv)==='[object Array]'?mv:[mv];
  var hasLong=arr.indexOf('long')>=0, hasShort=arr.indexOf('short')>=0;
  if(hasLong && hasShort) return false;              // 双向标注 -> 不标黄
  if(sigState==='golden' && hasShort && !hasLong) return true;   // 看空遇多头
  if(sigState==='death'  && hasLong  && !hasShort) return true;  // 看多遇空头
  return false;
}
// [2026-11-24] 该品种是否有任意标注(long/short 任一, 含双向): 供「标注优先」排序用。
//   与 fkViewMarkSide(仅同向★)/fkViewMarkConflict(仅矛盾)不同 —— 排序只看"标了没有",
//   这样看空遇多头(矛盾行)也能置顶, 满足"标注了的都要往前排"。
function fkViewMarkAny(sym){
  var pk=fkSubPrefix(sym); if(!pk) return false;
  var mv=FK_VIEW_MARKS[pk]; if(!mv) return false;
  var arr=Object.prototype.toString.call(mv)==='[object Array]'?mv:[mv];
  return arr.indexOf('long')>=0 || arr.indexOf('short')>=0;
}
function fkViewMarkWarnHtml(sym, sigState){
  if(!fkViewMarkConflict(sym, sigState)) return '';
  var mv=FK_VIEW_MARKS[fkSubPrefix(sym)];
  var arr=Object.prototype.toString.call(mv)==='[object Array]'?mv:[mv];
  var mked=(arr.indexOf('long')>=0)?'看多':'看空';
  var sig=(sigState==='golden')?'多头(金叉)':'空头(死叉)';
  var tip='标注矛盾：你在短线量化标注了「'+mked+'」，此处却出现'+sig+'信号';
  return '<span class="fk-vm-warn" title="'+tip+'">⚠</span>';
}
// 品种标注星号: 看多金叉=红★, 看空死叉=绿★(方向不一致不显示)
function fkViewMarkHtml(sym, sigState){
  var s=fkViewMarkSide(sym, sigState); if(!s) return '';
  var up=(s==='bull');
  var tip='你在短线量化标注了「'+(up?'看多':'看空')+'」, 本品种出现'+(up?'金叉':'死叉')+'信号';
  return '<span class="fk-view-mark '+s+'" title="'+tip+'">★</span>';
}
// ===== 全市场监控悬浮面板 =====
var FK_SCAN={running:false,timer:null,timerToday:null,interval:15000,mode:'realtime',rules:[],lastAlerts:{},agg:{long:[],short:[],scanned:0,total:0},lastResult:null,audioCtx:null,scanning:false,alerts:[],notifyOpen:false,notifyCap:200,auto:null,alertArmed:false,selectedTemplateIds:[],defaultRules:[],optionalRules:[],userTemplates:[],curTemplateId:null,_tplToastLast:{},markSort:false,hidePhantom:false,notifyDismissed:false};
// [2026-11-16] 标注优先排序开关(纯本地, 会话内记忆): 多头面板看多★行/空头面板看空★行置顶。
// [2026-11-18 用户需求] 「不看幻影」开关(纯本地, localStorage 跨会话记忆): 勾选后三类幻影全部
//   不再显示 —— MACD 幻影行(item.edge)、KDJ 幻影叉(sg.phantom)。过滤点三处:
//   fkRenderAgg(实时面板+计数) / fkFlattenByTime(实时表格+历史视图逐行) / fkCrossBuildRows(叉型弹窗)。
//   后台监控/落库/报警链路不受影响(幻影照常采集, 取消勾选即全部找回)。
function fkIsHidePhantom(){ return !!(typeof FK_SCAN!=='undefined' && FK_SCAN.hidePhantom); }
function fkToggleHidePhantom(){
  var cb=document.getElementById('fkHidePhantomCb');
  FK_SCAN.hidePhantom = cb?!!cb.checked:!FK_SCAN.hidePhantom;
  if(cb) cb.checked=FK_SCAN.hidePhantom;
  try{ localStorage.setItem('fkHidePhantom',FK_SCAN.hidePhantom?'1':'0'); }catch(e){}
  fkPaintHidePhantomChk();
  if(typeof fkRenderAgg==='function') fkRenderAgg();   // 纯内存重过滤, 零新增请求
  // 叉型查询弹窗开着时同步重建(行数据里含幻影, 需重过滤)
  if(typeof FK_CROSS_OPEN!=='undefined' && FK_CROSS_OPEN &&
     typeof fkCrossBuildRows==='function'){ fkCrossBuildRows(); fkCrossScheduleRender(0); }
}
function fkPaintHidePhantomChk(){
  var lbl=document.getElementById('fkHidePhantomLbl'), cb=document.getElementById('fkHidePhantomCb');
  if(cb) cb.checked=!!FK_SCAN.hidePhantom;
  if(lbl) lbl.className='fk-marksort-toggle'+(FK_SCAN.hidePhantom?' on':'');
}
function fkItemHasVisibleSig(it){
  // [2026-11-18] 「不看幻影」时的行级判定: MACD 幻影行(item.edge)整行算幻影;
  //   正式信号行只要还有一条非 phantom 信号就保留(混合行只在其 fkFlattenByTime 层逐条滤掉 phantom)。
  if(it.edge) return false;
  var sg=it.signals||[];
  for(var i=0;i<sg.length;i++){ if(!sg[i].phantom) return true; }
  return sg.length===0;   // 无信号明细的行保守显示, 避免误隐藏
}
function fkToggleMarkSort(){
  var cb=document.getElementById('fkMarkSortCb');
  FK_SCAN.markSort = cb?!!cb.checked:!FK_SCAN.markSort;
  if(cb) cb.checked=FK_SCAN.markSort;
  try{ sessionStorage.setItem('fkMarkSort',FK_SCAN.markSort?'1':'0'); }catch(e){}
  fkPaintMarkSortBtn();
  if(typeof fkRenderAgg==='function') fkRenderAgg();   // 纯内存重排, 零新增请求
}
function fkPaintMarkSortBtn(){
  var lbl=document.getElementById('fkMarkSortLbl'), cb=document.getElementById('fkMarkSortCb');
  if(cb) cb.checked=!!FK_SCAN.markSort;
  if(lbl) lbl.className='fk-marksort-toggle'+(FK_SCAN.markSort?' on':'');
}
(function(){
  try{ FK_SCAN.markSort = sessionStorage.getItem('fkMarkSort')==='1'; }catch(e){}
  try{ FK_SCAN.notifyDismissed = sessionStorage.getItem('fkNotifyDismissed')==='1'; }catch(e){}
  try{ FK_SCAN.hidePhantom = localStorage.getItem('fkHidePhantom')==='1'; }catch(e){}   // [2026-11-18] 跨会话记忆
  fkPaintHidePhantomChk();   // 页面加载后同步勾选框状态(控件渲染时未勾选)
})();
function fkToggleScanPanel(){
  var p=document.getElementById('fkScanFloat');
  var panel=document.getElementById('fkScanPanel');
  var was=p.classList.contains('expanded');
  if(was){p.classList.remove('expanded'); if(panel) panel.style.height='';}
  else{p.classList.add('expanded'); if(panel){panel.style.height='';}}
}
function fkStartDrag(e){
  e.preventDefault();
  var panel=document.getElementById('fkScanPanel');
  if(!panel) return;
  FK_SCAN._drag={startY:e.clientY, startH:panel.offsetHeight, panel:panel};
  panel.style.transition='none';
  document.addEventListener('mousemove',fkOnDrag);
  document.addEventListener('mouseup',fkStopDrag);
}
function fkOnDrag(e){
  if(!FK_SCAN._drag) return;
  var dy=FK_SCAN._drag.startY-e.clientY;
  var nh=FK_SCAN._drag.startH+dy;
  nh=Math.max(120,Math.min(window.innerHeight*0.92,nh));
  FK_SCAN._drag.panel.style.height=nh+'px';
}
function fkStopDrag(){
  if(FK_SCAN._drag){FK_SCAN._drag.panel.style.transition=''; FK_SCAN._drag=null;}
  document.removeEventListener('mousemove',fkOnDrag);
  document.removeEventListener('mouseup',fkStopDrag);
}
function fkApiBase(){
  var p=location.pathname;
  var i=p.indexOf('/futureskline/');
  return i>=0 ? p.substring(0,i)+'/futureskline/' : '/futureskline/';
}
/* ========== [2026-11-20] 实时主表列显示设置(按账号持久化, 即时生效) ========== */
var FK_COLS=[{k:'num',t:'序号'},{k:'period',t:'周期'},{k:'sym',t:'合约'},{k:'time',t:'触发时间'},
  {k:'price',t:'最新价/涨跌'},{k:'ma',t:'MA60/20'},{k:'dma',t:'日MA20/60'},
  {k:'boll',t:'BOLL方向'},{k:'signals',t:'触发信号'}];
var FK_COL_VISIBLE=[];   // 当前可见 key 列表
function fkApplyColVis(){
  // 用 body class 驱动 CSS, 表格重渲染后自动生效, 无需逐次处理。空数组=默认全显示
  var allOn=FK_COL_VISIBLE.length===0;
  FK_COLS.forEach(function(c){
    var on=allOn||FK_COL_VISIBLE.indexOf(c.k)>=0;
    if(on) document.body.classList.remove('fk-hide-'+c.k);
    else document.body.classList.add('fk-hide-'+c.k);
  });
}
function fkEnsureColvisPanel(){
  if(document.getElementById('fkColvisPanel')) return;
  var d=document.createElement('div'); d.id='fkColvisPanel'; d.className='fk-colvis-panel';
  d.innerHTML='<div class="fk-cv-title"><span>列显示设置</span><span class="fk-cv-x" onclick="fkCloseColVis()">×</span></div>'
    +'<div id="fkCvList"></div><div class="fk-cv-tip">勾选即时生效并自动保存（按账号）</div>';
  document.body.appendChild(d);
}
function fkBuildColvisPanel(){
  fkEnsureColvisPanel();
  var box=document.getElementById('fkCvList');
  box.innerHTML='';
  FK_COLS.forEach(function(c){
    var lab=document.createElement('label');
    var on=(FK_COL_VISIBLE.length===0)||(FK_COL_VISIBLE.indexOf(c.k)>=0);
    lab.innerHTML='<input type="checkbox" value="'+c.k+'"'+(on?' checked':'')+'>'+c.t;
    var cb=lab.querySelector('input');
    cb.addEventListener('change', function(){ fkToggleCol(c.k, cb.checked); });
    box.appendChild(lab);
  });
}
function fkToggleCol(k, on){
  var set={};
  var allOn=FK_COL_VISIBLE.length===0;
  if(allOn){ FK_COLS.forEach(function(c){ set[c.k]=true; }); }
  else { (FK_COL_VISIBLE||[]).forEach(function(x){ set[x]=true; }); }
  if(on) set[k]=true; else delete set[k];
  var next=FK_COLS.filter(function(c){ return set[c.k]; }).map(function(c){ return c.k; });
  if(!next.length){ // 至少保留一列, 避免整表消失且与后端 [] = 默认全显 的语义不一致
    set[k]=true; next=[k]; var cb=document.querySelector('#fkCvList input[value="'+k+'"]'); if(cb) cb.checked=true;
  }
  FK_COL_VISIBLE=next;
  fkApplyColVis();
  // 自动保存(异步, 失败不影响当前显示)
  fetch(fkApiBase()+'api/cols/visible',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({cols:next})}).catch(function(){});
}
function fkOpenColVis(ev){
  if(ev){ ev.stopPropagation(); }
  fkBuildColvisPanel();
  var btn=ev&&ev.currentTarget;
  var panel=document.getElementById('fkColvisPanel');
  panel.style.display='block';
  if(btn){ var r=btn.getBoundingClientRect();
    var left=Math.min(r.left, window.innerWidth-230); if(left<8) left=8;
    var top=r.bottom+6; if(top+panel.offsetHeight>window.innerHeight-8) top=Math.max(8,r.top-panel.offsetHeight-6);
    panel.style.left=left+'px'; panel.style.top=top+'px';
  }else{ panel.style.left='40%'; panel.style.top='30%'; }
}
function fkCloseColVis(){ var p=document.getElementById('fkColvisPanel'); if(p) p.style.display='none'; }
function fkLoadColVis(){
  fetch(fkApiBase()+'api/cols/visible').then(function(r){return r.json();}).then(function(d){
    if(d&&d.ok&&Array.isArray(d.cols)){ FK_COL_VISIBLE=d.cols; }
    fkApplyColVis();
  }).catch(function(){ fkApplyColVis(); });
}
fkLoadColVis();
document.addEventListener('click', function(e){
  var p=document.getElementById('fkColvisPanel');
  if(p && p.style.display==='block' && !p.contains(e.target) && !(e.target.classList&&e.target.classList.contains('fk-colset-btn'))) p.style.display='none';
});
function fkInitScanPanel(){
  var sl=document.getElementById('fkScanSettingsLink');
  if(sl) sl.href=fkApiBase()+'scan-settings';
  fkInitDensity();
  fkPaintMarkSortBtn();   // [2026-11-16] 恢复标注优先开关的视觉状态
  fetch(fkApiBase()+'api/scan/templates').then(function(r){return r.json();}).then(function(d){
    if(!d.ok)return;
    FK_SCAN.defaultRules = d.default_rules||[];
    FK_SCAN.optionalRules = d.templates||[];
    FK_SCAN.userTemplates = d.user_templates||[];
    try{ var _ct=localStorage.getItem('fkCurTpl'); FK_SCAN.curTemplateId = (_ct==null?'':_ct); }catch(e){ FK_SCAN.curTemplateId=''; }
    fkRenderTplSelect();   // [2026-10-09] 模板切换选择器
    FK_SCAN.rules = (FK_SCAN.defaultRules||[]).concat(FK_SCAN.optionalRules||[]);
    fkRenderScanRules();
    // 模板默认全选(2026-09-23 用户诉求: 模版默认全选)
    FK_SCAN.selectedTemplateIds = (FK_SCAN.userTemplates||[]).map(function(t){return t.id;});
    // [2026-09-24] 模板 chips 行已按用户裁定移除 -> 不再调 fkRefreshTemplateList 渲染;
    // 直接套用全选并集(条件 + 品种)。保存/删除模板后的 fkRefreshTemplateList 调用保留:
    // 其内建 #fkTplChips 缺元素守卫, 渲染自动跳过, 但仍会刷新 FK_SCAN.userTemplates 供并集使用。
    // 套用全选并集(条件 + 品种)
    fkApplySelectedTemplates(FK_SCAN.userTemplates);
    fkLoadSched();
  }).catch(function(e){document.getElementById('fkScanRules').innerHTML='<span style="color:#ef4444;font-size:12px">加载规则失败</span>';console.error('加载规则失败',e);});
}
function fkToggleScanConfig(){
  var d=document.getElementById('fkScanConfig');
  var btn=document.getElementById('fkCfgToggle');
  if(!d) return;
  if(d.open){ d.open=false; if(btn){btn.classList.remove('open'); btn.textContent='指标/周期设置 ▸';} }
  else { d.open=true; if(btn){btn.classList.add('open'); btn.textContent='指标/周期设置 ▾';} }
}
function fkToggleDensity(){
  var root=document.getElementById('fkScanFloat');
  if(!root) return;
  var compact=root.classList.toggle('fk-compact');
  try{ localStorage.setItem('fkScanDensity', compact?'compact':'comfort'); }catch(e){}
  var btn=document.getElementById('fkDensityBtn');
  if(btn) btn.textContent = compact? '紧凑' : '舒适';
}
function fkInitDensity(){
  var compact=false;
  try{ var v=localStorage.getItem('fkScanDensity'); compact = (v==='compact') || (v===null); }catch(e){}
  var root=document.getElementById('fkScanFloat');
  if(root && compact) root.classList.add('fk-compact');
  var btn=document.getElementById('fkDensityBtn');
  if(btn) btn.textContent = compact? '紧凑' : '舒适';
}
function fkHighlightChip(tid){
  var box=document.getElementById('fkTplChips');
  if(!box) return;
  box.querySelectorAll('.fk-tpl-chip').forEach(function(c){ c.classList.toggle('active', c.getAttribute('data-id')===String(tid)); });
}
function fkRenderScanRules(){
  var h='';
  FK_SCAN.rules.forEach(function(r,i){
    var checked=r.enabled?'checked':'';
    h+='<div class="fk-scan-rule">';
    h+='<input type="checkbox" id="fkRule_'+i+'" data-idx="'+i+'" '+checked+'>';
    h+='<span class="fk-rule-name">'+fkHtml(r.name)+'</span>';
    h+='<span class="fk-rule-params">';
    if(r.type==='macd_cross'){
      var zl=(r.params.zero_line!=null)?r.params.zero_line:'0';
      var th=(r.params.threshold!=null)?r.params.threshold:'';
      var op=(r.params.op!=null)?r.params.op:'gt';
      var ip=r.indicator_params||{};
      var macd_fast=(ip.fast!=null)?ip.fast:12;
      var macd_slow=(ip.slow!=null)?ip.slow:26;
      var macd_signal=(ip.signal!=null)?ip.signal:9;
      h+='<label title="MACD快线周期(默认12)">快线</label><input type="number" data-key="indicator_fast" value="'+macd_fast+'" style="width:42px">';
      h+='<label title="MACD慢线周期(默认26)">慢线</label><input type="number" data-key="indicator_slow" value="'+macd_slow+'" style="width:42px">';
      h+='<label title="MACD信号周期(DEA, 默认9)">信号</label><input type="number" data-key="indicator_signal" value="'+macd_signal+'" style="width:42px">';
      h+='<label title="零线(DIF/DEA基准): 默认0; 高价合约可设为典型 DIF(如沪铜800)以锚定真实波动区">零线</label><input type="number" step="0.1" data-key="zero_line" value="'+zl+'" placeholder="0" oninput="fkSyncMacdBandFromRules()">';
      h+='<select data-key="op" title="比较算子: 可切换 大于/大于等于/小于/小于等于">'+
           '<option value="gt"'+((op==='gt')?' selected':'')+'>大于 &gt;</option>'+
           '<option value="ge"'+((op==='ge')?' selected':'')+'>&ge; 大于等于</option>'+
           '<option value="lt"'+((op==='lt')?' selected':'')+'>小于 &lt;</option>'+
           '<option value="le"'+((op==='le')?' selected':'')+'>&le; 小于等于</option>'+
         '</select>';
      h+='<label title="比较阈值: 对 (DIF-零线) 做该比较; 留空=不过滤(显示全部金/死叉)">阈值</label><input type="number" step="0.1" data-key="threshold" value="'+th+'" placeholder="留空=全部">';
      var tmn=(r.params.trend_ma_n!=null)?r.params.trend_ma_n:60;
      var tlkb=(r.params.trend_lookback!=null)?r.params.trend_lookback:10;
      var tmode=(r.params.trend_mode!=null)?r.params.trend_mode:'match';
      h+='<label title="趋势判定均线周期(慢速): 用 MA(该值)在较长窗口上的整体斜率判趋势, 代表\'整体趋势\'; 金叉仅在该均线整体向上时成立, 死叉仅在该均线整体向下时成立 (需求人: 整体上升中的交叉算金叉)">趋势均线</label><input type="number" data-key="trend_ma_n" value="'+tmn+'" style="width:42px" title="慢速趋势均线周期, 默认60">';
      h+='<label title="趋势判定窗口: 取最近 N 根慢速均线取首尾斜率; 越大越平滑, 局部回调越不易翻转整体趋势">趋势窗口</label><input type="number" data-key="trend_lookback" value="'+tlkb+'" style="width:42px" title="趋势窗口根数, 默认10">';
      h+='<select data-key="trend_mode" title="交叉与趋势的判定模式: 方向匹配=仅 上穿+上升 算金叉 / 下穿+下降 算死叉(需求人2026-10-12裁定, 默认); 趋势驱动=上升趋势中任一交叉(上穿/下穿)都算金叉, 下降趋势中任一交叉都算死叉(2026-08-28 旧规则)">'+
           '<option value="trend"'+((tmode==='trend')?' selected':'')+'>趋势驱动</option>'+
           '<option value="match"'+((tmode==='match')?' selected':'')+'>方向匹配</option>'+
         '</select>';
    }
    if(r.type==='ma_cross'){
      var ipm=r.indicator_params||{};
      var maF=(ipm.fast!=null)?ipm.fast:5;
      var maS=(ipm.slow!=null)?ipm.slow:10;
      var mth=(r.params.threshold!=null)?r.params.threshold:'';
      var mtmn=(r.params.trend_ma_n!=null)?r.params.trend_ma_n:60;
      var mtlkb=(r.params.trend_lookback!=null)?r.params.trend_lookback:30;
      var mtmode=(r.params.trend_mode!=null)?r.params.trend_mode:'match';
      h+='<span style="color:#854f0b;font-size:12px">[仅日线]</span>';
      h+='<label title="MA快线周期(默认5)">快线</label><input type="number" data-key="indicator_fast" value="'+maF+'" style="width:42px">';
      h+='<label title="MA慢线周期(默认10)">慢线</label><input type="number" data-key="indicator_slow" value="'+maS+'" style="width:42px">';
      h+='<label title="防缠绕阈值(%): 交叉处两线间距百分比须≥该值才算有效交叉, 滤震荡市反复缠绕假交叉; 留空/0=不过滤。默认0.3, 平底启动首金叉间距天然偏小, 过严会漏底部信号">防缠绕%</label><input type="number" step="0.1" data-key="threshold" value="'+mth+'" placeholder="0=全部">';
      h+='<label title="趋势判定均线周期(慢速, 默认60): match模式下金叉仅在该均线整体向上时成立">趋势均线</label><input type="number" data-key="trend_ma_n" value="'+mtmn+'" style="width:42px">';
      h+='<label title="趋势判定窗口根数(默认30)">趋势窗口</label><input type="number" data-key="trend_lookback" value="'+mtlkb+'" style="width:42px">';
      h+='<select data-key="trend_mode" title="方向匹配=上穿+上升算金叉/下穿+下降算死叉(默认, 与MACD现行口径一致); 趋势驱动=上升中任一交叉算金叉(需配趋势过滤开关)">'+
           '<option value="match"'+((mtmode==='match')?' selected':'')+'>方向匹配</option>'+
           '<option value="trend"'+((mtmode==='trend')?' selected':'')+'>趋势驱动</option>'+
         '</select>';
    }
    if(r.type==='kdj_cross'){
      var ipk=r.indicator_params||{};
      var kn=(ipk.n!=null)?ipk.n:9;
      var km1=(ipk.m1!=null)?ipk.m1:3;
      var km2=(ipk.m2!=null)?ipk.m2:3;
      var kz=(r.params.zero_line!=null)?r.params.zero_line:'50';
      var kth=(r.params.threshold!=null)?r.params.threshold:'';
      var kop=(r.params.op!=null)?r.params.op:'gt';
      var ktmn=(r.params.trend_ma_n!=null)?r.params.trend_ma_n:60;
      var ktlkb=(r.params.trend_lookback!=null)?r.params.trend_lookback:30;
      var ktmode=(r.params.trend_mode!=null)?r.params.trend_mode:'match';
      h+='<label title="KDJ的RSV周期(默认9)">N</label><input type="number" data-key="indicator_n" value="'+kn+'" style="width:42px">';
      h+='<label title="K平滑系数(默认3)">K值</label><input type="number" data-key="indicator_m1" value="'+km1+'" style="width:42px">';
      h+='<label title="D平滑系数(默认3)">D值</label><input type="number" data-key="indicator_m2" value="'+km2+'" style="width:42px">';
      h+='<label title="零线(KDJ中轴, 默认50): 阈值以 (K-零线) 为比较基准">零线</label><input type="number" step="1" data-key="zero_line" value="'+kz+'" placeholder="50">';
      h+='<select data-key="op" title="比较算子">'+
           '<option value="gt"'+((kop==='gt')?' selected':'')+'>大于 &gt;</option>'+
           '<option value="ge"'+((kop==='ge')?' selected':'')+'>≥ 大于等于</option>'+
           '<option value="lt"'+((kop==='lt')?' selected':'')+'>小于 &lt;</option>'+
           '<option value="le"'+((kop==='le')?' selected':'')+'>≤ 小于等于</option>'+
         '</select>';
      h+='<label title="比较阈值: 对 (K-零线) 做该比较; 留空=不过滤(报全部交叉, 默认)。例: 金叉设-10+小于等于 = K≤40低位金叉才报">阈值</label><input type="number" step="1" data-key="threshold" value="'+kth+'" placeholder="留空=全部">';
      h+='<label title="趋势判定均线周期(慢速, 默认60)">趋势均线</label><input type="number" data-key="trend_ma_n" value="'+ktmn+'" style="width:42px">';
      h+='<label title="趋势判定窗口根数(默认30)">趋势窗口</label><input type="number" data-key="trend_lookback" value="'+ktlkb+'" style="width:42px">';
      h+='<select data-key="trend_mode" title="方向匹配=上穿+上升算金叉/下穿+下降算死叉(默认, 与MACD现行口径一致); 趋势驱动=上升中任一交叉算金叉">'+
           '<option value="match"'+((ktmode==='match')?' selected':'')+'>方向匹配</option>'+
           '<option value="trend"'+((ktmode==='trend')?' selected':'')+'>趋势驱动</option>'+
         '</select>';
    }
    if(r.type==='boll'){
      var ipb=r.indicator_params||{};
      var bn=(ipb.n!=null)?ipb.n:20, bp=(ipb.p!=null)?ipb.p:20, bk=(ipb.k!=null)?ipb.k:2;
      h+='<label title="BOLL统计周期N(默认20)">N</label><input type="number" data-key="indicator_n" value="'+bn+'" style="width:42px">';
      h+='<label title="BOLL中轨均线周期P(默认20; 0=同N)">P</label><input type="number" data-key="indicator_p" value="'+bp+'" style="width:42px">';
      h+='<label title="BOLL标准差倍数M(默认2)">M</label><input type="number" step="0.1" data-key="indicator_k" value="'+bk+'" style="width:42px">';
    }
    if(r.type!=='macd_cross' && r.type!=='ma_cross' && r.type!=='kdj_cross' && r.type!=='boll' && r.params && r.params.threshold!=null) h+='<label>阈值</label><input type="number" step="1" data-key="threshold" value="'+r.params.threshold+'">';
    if(r.type!=='boll' && r.params && r.params.recent_bars!=null) h+='<label>近N根</label><input type="number" data-key="recent_bars" value="'+r.params.recent_bars+'">';
    if(r.type!=='boll' && r.params && r.params.n!=null) h+='<label>周期</label><input type="number" data-key="n" value="'+r.params.n+'">';
    h+='</span></div>';
  });
  document.getElementById('fkScanRules').innerHTML=h||'暂无规则';
  fkSyncMacdBandFromRules();
}
function fkSyncMacdBandFromRules(){
  var line=0;
  FK_SCAN.rules.forEach(function(r,i){
    if((r.id==='macd_golden' || r.id==='macd_death') && r.params && r.params.zero_line!=null){
      var cb=document.getElementById('fkRule_'+i);
      if(!cb) return;
      var pEl=cb.parentElement;
      var zlInp=pEl.querySelector('input[data-key="zero_line"]');
      var zl=zlInp?parseFloat(zlInp.value)||0:0;
      if(zl>line) line=zl;
    }
  });
  if(typeof window.fkSetMacdZeroLine==='function') window.fkSetMacdZeroLine(line);
  if(typeof window.fkSetMacdZeroBand==='function') window.fkSetMacdZeroBand(0);
}
function fkHtml(s){return String(s).replace(/[&<>]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;'}[c];});}
function fkHtml(s){return String(s).replace(/[&<>]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;'}[c];});}
/* [2026-10-12] 交易所短码: INE.nr2612 -> nr2612 (WH6 直接可敲); 用 lastIndexOf 兼容 KQ.m@XXX.yyy 双点码; 无前缀原样返回 */
function fkShortCode(real){
  var s=String(real||'');
  var i=s.lastIndexOf('.');
  return i>=0 ? s.slice(i+1) : s;
}
// [2026-11-02 v3] 监控合约列 sub: "临期标的期货合约码(如 m2611) + [临期期权剩余天数(红)]"。
//   代码与天数取自同一条期权记录(t_option_expiry 最近行权日那条的 underlying), 完全同源 -> 可对比校验
//   ("代码月份 vs [天数]是否吻合")。数据来自 /futureskline/api/optdays, 页面全量拉一次缓存+30min刷新。
//   该品种无期权(如中金所国债/股指, 期权库无记录) -> 回落显示前端推导的临近月份合约码(不再显示 N)。
//   返回值已是 HTML(天数红色 span), 调用处不得再套 fkHtml。零额外行情订阅, 不影响速度。
var OPT_DAYS_MAP = null;                       // {prefix(如 SHFE.ag): {d:剩余天数, u:'m2611'}}; null=未加载
/* [2026-11-09] 郑商所合约码统一 4 位年月: t_option_expiry.underlying 存 CZCE.CJ701
   (官方 3 位: 年份末位 7=2027 + 月份 01), 直接截出来显示会变成 CJ701, 与其它交易所
   ag2612 这类 4 位码不一致、也看不出年份。仅归一化【展示文本】, 订阅/复制仍用官方原码。
   跨十年按当前年份推基准(如 2031 年遇 x1 -> 2031), 不再写死补 '2'。 */
function fkNormContractCode(code){
  var s=String(code||'');
  if(/^[A-Za-z]+\d{4}$/.test(s)) return s;              // 已是 4 位年月: 原样
  var m=s.match(/^([A-Za-z]+)(\d)(\d{2})$/);            // 3 位年月: CJ701
  if(!m) return s;                                       // 非标准码: 不猜
  var nowY=new Date().getFullYear();
  var y=Math.floor(nowY/10)*10+Number(m[2]);
  if(y<nowY-1) y+=10;
  return m[1]+String(y%100).padStart(2,'0')+m[3];
}
function fkSubPrefix(s){                       // KQ.m@SHFE.ag / SHFE.ag2508 -> SHFE.ag
  var t=String(s||'');
  var at=t.indexOf('@');
  if(at>=0) t=t.slice(at+1);
  var dot=t.lastIndexOf('.');
  if(dot<0) return '';
  var prod=t.slice(dot+1).replace(/\d+.*$/,''); // 去尾部数字得品种字母
  if(!prod) return '';
  return t.slice(0,dot+1)+prod;
}
function fkOptInfo(pre){
  if(!OPT_DAYS_MAP) return null;
  var v=OPT_DAYS_MAP[pre];
  return (v && typeof v==='object' && typeof v.d==='number') ? v : null;
}
function fkSubLabel(real){
  var s=String(real||'');
  if(!s) return '';
  var pre=fkSubPrefix(s);                      // 品种前缀(如 DCE.m): 天数与 IVP 共用
  var label=fkSubLabelFromMain(s);             // 回落: 前端推导临近月份合约码(兼容真实合约/主连输入)
  var info=fkOptInfo(pre);                     // 同源临期合约(期权日历库)
  var html='';
  if(info){
    var code=fkNormContractCode(info.u || label);  // 代码=临期期权标的期货短码, 郑商所3位统一补4位
    html=fkHtml(code || '');
    if(code && typeof info.d==='number')
      html+='[<span style="color:#ff4d4f;font-weight:600">'+info.d+'</span>]';
  } else {
    html=label?fkHtml(label):'';               // 无期权/未加载 -> 只显示推导合约码, 不再显示 N
  }
  html+=fkIvpHtml(pre);                        // IVP 追加在天数后面, 共用 sub 一列
  return html;
}
// 临近到期期货子合约 label(4位年月, 如 ao2612/TL2612): 真实合约直接取; 主连按品种推导近月
function fkSubLabelFromMain(s){
  var t=String(s||'');
  var i=t.lastIndexOf('.');
  var code=i>=0 ? t.slice(i+1) : t;
  var m=code.match(/^([A-Za-z]+?)(\d{2})(\d{2})$/);   // 真实合约含4位年月: TL2612
  if(m) return m[1]+m[2]+m[3];
  var m3=code.match(/^([A-Za-z]+?)(\d)(\d{2})$/);     // 郑商所3位年月: CJ701 -> 2027-01
  if(m3) return fkNormContractCode(code);
  // 主连(无月份) -> 推导临近月份: 国债/股指取最近季月; 商品取当月15日未过期则当月否则下月
  var at=t.indexOf('@');
  var rest=at>=0 ? t.slice(at+1) : t;        // CFFEX.TL
  var dot=rest.indexOf('.');
  if(dot<0) return '';
  var exch=rest.slice(0,dot), prod=rest.slice(dot+1).replace(/\d+.*$/,'');  // 品种字母去尾数字(防真实合约漏匹配)
  if(!prod) return '';
  var today=new Date(); today.setHours(0,0,0,0);
  var y=today.getFullYear(), mo=today.getMonth()+1;
  var isFin=(exch==='CFFEX' && (prod==='T'||prod==='TF'||prod==='TS'||prod==='TL'
                                ||prod==='IF'||prod==='IH'||prod==='IC'||prod==='IM'));
  var tY, tM;
  if(isFin){
    var qs=[3,6,9,12], q=null;
    for(var k=0;k<qs.length;k++){ if(qs[k]>=mo){ q=qs[k]; break; } }
    if(q===null){ q=3; tY=y+1; } else { tY=y; }
    tM=q;
  } else {
    var d15=fkDeliveryDate(prod, y, mo);
    if(d15 && d15>=today){ tY=y; tM=mo; }
    else { tM=mo+1; tY=y; if(tM>12){tM-=12; tY++;} }
  }
  return prod+String(tY%100).padStart(2,'0')+String(tM).padStart(2,'0');
}
/* [2026-11-18 用户需求] 叉型查询按"页面上实际显示的合约"检索: 返回该行合约列 sub 中
   展示的临期合约码(纯文本, 无 HTML/IVP/天数)。口径与 fkSubLabel 的代码部分完全一致:
   有期权日历记录 -> 用其标的期货码(郑商所3位统一补4位); 否则前端推导近月。
   数据全部来自页面已加载的 OPT_DAYS_MAP + 前端推导, 零 HTTP、零订阅, 不影响速度。
   目的: 输入 t2612 这类快到期合约码时, 能命中对应主连信号行
   (监控池只跑主连, 具体月份只作为合约列展示码)。 */
function fkNearContractPlain(real){
  var s=String(real||'');
  if(!s) return '';
  var label=fkSubLabelFromMain(s);                     // 前端推导近月合约码(主连/真实合约都兼容)
  var pre=fkSubPrefix(s);
  var info=pre?fkOptInfo(pre):null;
  if(info) return fkNormContractCode(info.u || label); // 与 fkSubLabel 显示同源
  var short=fkShortCode(s);                            // 真实合约短码: CFFEX.T2612 -> T2612
  return label || short || '';
}
function fkLoadOptDays(){
  fetch(fkApiBase()+'api/optdays').then(function(r){return r.json();}).then(function(d){
    OPT_DAYS_MAP=(d&&d.data)||{};
  }).catch(function(){});
}
fkLoadOptDays();
setInterval(fkLoadOptDays, 1800000);           // 30min 刷新(期权到期日一天一变, 足够)
/* [2026-11-02] 隐波百分位 IVP(Implied Volatility Percentile): 当前平值IV在过去一年(~250交易日)
   每日平值IV序列中的百分位——80%=比200天都高(偏贵,卖权为主); 接近0%=便宜(买权为主)。
   数据 /futureskline/api/ivp (owner: option_rate 扫描实时IV + t_option_iv_hist 历史落库);
   历史样本 n>=20 才出 IVP(11-12 由 60 放宽, 覆盖新上市期权); 不足时显示 IV 现值(灰色, 等历史积累)。
   不足一年的短样本会在 tooltip 标注实际交易日数。颜色: >=80 红(贵) / <=20 绿(便宜) / 其余灰白。 */
var IVP_MAP = null;                            // {prefix: {iv, ivp, n, live}}; null=未加载
var FK_IVP_PRE_SIG = '';
// [2026-11-05] 当前页/监控池可见品种去重成前缀; 只上报这些, 后端异步插队优先拉取实时 IV。
// 无期权品种(国债 T/TL/TS 等)虽也会上报, 但后端按 80 品种期权表本地过滤, 不会白等订阅。
function fkIvpPriorityPrefixes(){
  var pre=[], seen={};
  try{
    var agg=FK_SCAN.agg||{};
    (agg.long||[]).concat(agg.short||[]).forEach(function(it){
      var p=fkSubPrefix(it&&it.symbol);
      if(p && !seen[p]){ seen[p]=1; pre.push(p); }
    });
  }catch(e){}
  return pre;
}
function fkLoadIvp(){
  var pre=fkIvpPriorityPrefixes();
  var url=fkApiBase()+'api/ivp'+(pre.length?('?p='+encodeURIComponent(pre.join(','))):'');
  fetch(url).then(function(r){return r.json();}).then(function(d){
    var m=(d&&d.data)||{};
    if(m && Object.keys(m).length) IVP_MAP=m;   // 空数据不算拿到, 交给重试
    try{ if(typeof FK_CROSS_OPEN!=='undefined' && FK_CROSS_OPEN) fkCrossRender(); }catch(err){} // IVP 晚到时刷新已开的叉型浮窗
  }).catch(function(){});
}
fkLoadIvp();
setInterval(fkLoadIvp, 120000);              // 2min 跟随(后端全量轮 120s, 且顺带刷新优先池)
// [2026-11-04] 首拉失败(服务重启冷启动慢/瞬时超时)时 15s 快速重试, 最多 40 次(10min),
// 拿到数据即停 —— 否则 IVP 列要干等 30min 才有下一次机会, 用户看到"隐波消失"。
(function(){
  var n=0;
  var t=setInterval(function(){
    n++;
    if((IVP_MAP && Object.keys(IVP_MAP).length) || n>40){ clearInterval(t); return; }
    fkLoadIvp();
  }, 15000);
})();
// [2026-11-05] 监控里出现新产品 -> 签名变化才发起一次上报, 由后端扫描线程插队快扫。
function fkIvpSyncPriority(){
  try{
    var sig=fkIvpPriorityPrefixes().sort().join(',');
    if(sig && sig!==FK_IVP_PRE_SIG){ FK_IVP_PRE_SIG=sig; fkLoadIvp(); }
  }catch(e){}
}
function fkIvpHtml(pre){
  if(!IVP_MAP) return '';
  var v=IVP_MAP[pre];
  if(!v) return '';
  // [2026-11-05] live=false: 费率扫描暖机中, 后端暂用最近交易日收盘 IV 兜底(见 option_rate.get_ivp_map)
  var staleTip = (v.live===false) ? '（实时隐波尚未就绪，暂用最近交易日收盘值；扫描暖机后自动切换）' : '';
  if(typeof v.ivp==='number'){
    var col = v.ivp>=80 ? '#ff4d4f' : (v.ivp<=20 ? '#2fbf71' : '#d9d9d9');
    // [2026-11-12] 短历史品种(新上市期权)标注真实交易日数, 避免被误读为「过去一年」
    var nTip = '过去 '+(v.n||0)+' 个交易日'+((v.n && v.n<250) ? '(不足一年)' : '');
    return ' <span style="color:'+col+';font-weight:600" title="隐波百分位 IVP: 当前平值隐波在'+nTip+'每日隐波序列中的 '
           +v.ivp+'% 分位'+(v.ivp>=80?'，偏贵(卖权为主)':(v.ivp<=20?'，偏便宜(买权为主)':''))+staleTip+'">'+v.ivp+'%</span>';
  }
  if(typeof v.iv==='number')
    return ' <span style="color:#8a93a6" title="平值隐波现值(IVP 历史积累中, 满 20 个交易日后自动切换为百分位)'+staleTip+'">'+(v.iv*100).toFixed(1)+'%</span>';
  return '';
}
function fkDeliveryDate(prod, year, mm){
  // 国债(T/TF/TS/TL)交割日=该月第二个星期五; 股指(IF/IH/IC/IM)最后交易日=该月第三个星期五;
  // 商品期货无统一规则, 近似取该月第15日。返回 Date 或 null。
  try{
    if(prod==='T'||prod==='TF'||prod==='TS'||prod==='TL') return fkNthWeekday(year,mm,2,5);
    if(prod==='IF'||prod==='IH'||prod==='IC'||prod==='IM') return fkNthWeekday(year,mm,3,5);
    return new Date(year, mm-1, 15);
  }catch(e){ return null; }
}
function fkNthWeekday(year, month, n, weekday){ // weekday: 0=Sun..6=Sat
  var first=new Date(year, month-1, 1);
  var offset=(weekday - first.getDay() + 7)%7;
  return new Date(year, month-1, 1+offset + 7*(n-1));
}
/* 点击复制短码: clipboard API 不可用(http 非安全上下文)时回落 execCommand; stopPropagation 避免触发 fkOpenSym */
function fkCopyCode(ev,code){
  if(ev && ev.stopPropagation) ev.stopPropagation();
  if(ev && ev.preventDefault) ev.preventDefault();
  var done=function(){ fkCodeToast('已复制 '+code+'，可直接粘到 WH6'); };
  var fail=function(){
    try{
      var ta=document.createElement('textarea');
      ta.value=code; ta.style.cssText='position:fixed;left:-9999px;top:0';
      document.body.appendChild(ta); ta.select();
      var ok=document.execCommand('copy');
      document.body.removeChild(ta);
      if(ok){ done(); return; }
    }catch(e){}
    fkCodeToast('复制失败，代码: '+code);
  };
  try{
    if(navigator.clipboard && navigator.clipboard.writeText){
      navigator.clipboard.writeText(code).then(done,fail); return;
    }
  }catch(e){}
  fail();
}
function fkCodeToast(msg){
  var el=document.getElementById('fkCodeToast');
  if(!el){ el=document.createElement('div'); el.id='fkCodeToast'; el.className='fk-code-toast'; (document.body||document.documentElement).appendChild(el); }
  el.textContent=msg; el.classList.add('show');
  clearTimeout(el._tm);
  el._tm=setTimeout(function(){ el.classList.remove('show'); },1800);
}
/* [2026-10-12] 合约列悬浮代码提示(用户裁定: 不常驻, 悬停浮现/移开消失)。
   事件委托挂 document, 行每次重渲染无需重绑; 提示层全局单例。
   🔍 15:35 修复: 原实现 mousemove 跟随鼠标 → 鼠标永远追不上复制按钮; 改为出现时定位一次,
   悬停到提示层自身(#fkCodeTip)时保持显示, 离开行且不在提示层上才隐藏。 */
function _fkCodeTipEl(){
  var t=document.getElementById('fkCodeTip');
  if(!t){ t=document.createElement('div'); t.id='fkCodeTip'; t.className='fk-code-tip'; (document.body||document.documentElement).appendChild(t); }
  return t;
}
function fkCodeTipShow(ev){
  var t=ev.target;
  /* 悬停在提示层自身(移动到复制按钮上)时保持显示, 不隐藏不重定位 */
  if(t&&t.closest&&t.closest('#fkCodeTip')) return;
  var td=t&&t.closest?t.closest('.col-sym[data-code]'):null;
  if(!td){ fkCodeTipHide(); return; }
  var code=td.getAttribute('data-code')||'';
  var tip=_fkCodeTipEl();
  tip.innerHTML='交易所代码: <b>'+fkHtml(code)+'</b> ｜ 主连: '+fkHtml(td.getAttribute('data-main')||'')
    +'<span class="fk-tip-copy" onclick="fkCopyCode(event,\''+fkHtml(code)+'\')">⧉ 复制</span>';
  tip.style.display='block';
  /* 定位一次(鼠标右下方), 不再跟随 —— 用户才能把鼠标移到复制按钮上 */
  var x=(ev.clientX||0)+14, y=(ev.clientY||0)+18;
  var r=tip.getBoundingClientRect();
  if(x+r.width>window.innerWidth-8) x=window.innerWidth-8-r.width;
  if(y+r.height>window.innerHeight-8) y=(ev.clientY||0)-r.height-10;
  tip.style.left=x+'px'; tip.style.top=y+'px';
}
function fkCodeTipHide(){ var tip=document.getElementById('fkCodeTip'); if(tip) tip.style.display='none'; }
(function(){
  if(window._fkCodeTipBound) return; window._fkCodeTipBound=true;
  document.addEventListener('mouseover', fkCodeTipShow);
  /* 滚动/切窗时提示层位置会错位, 兜底隐藏 */
  window.addEventListener('scroll', fkCodeTipHide, true);
  window.addEventListener('blur', fkCodeTipHide);
})();
function fkDateStr(d){var p=function(n){return (n<10?'0':'')+n;};return d.getFullYear()+'-'+p(d.getMonth()+1)+'-'+p(d.getDate());}
function fkSetScanMode(m){
  // 切换 实时 / 历史回溯: 实时=后台自动监控(只展示当天交易日信号); 历史=直接读库里已落库信号
  if(FK_SCAN.running){ fkStopScan(); }
  FK_SCAN.mode=m;
  var rt=document.getElementById('fkModeRealtime'), hs=document.getElementById('fkModeHistory');
  var btn=document.getElementById('fkScanBtn'), hint=document.getElementById('fkScanModeHint');
  var histBlock=document.getElementById('fkScanHist');
  if(m==='realtime'){
    if(rt)rt.classList.add('active'); if(hs)hs.classList.remove('active');
    if(histBlock)histBlock.style.display='none';
    if(btn){btn.disabled=false;}
    if(hint){hint.classList.remove('history'); hint.textContent='实时模式：后台自动拉取（交易时段自动启停），只展示当天交易日的信号；更早的到历史回溯看';}
    fkPollToday();
  }else{
    if(hs)hs.classList.add('active'); if(rt)rt.classList.remove('active');
    if(histBlock)histBlock.style.display='flex';
    if(btn){btn.textContent='查询历史'; btn.disabled=false; btn.classList.remove('running');}
    if(hint){hint.classList.add('history'); hint.textContent='历史回溯：直接列出已落库的历史信号，可按日期/周期/方向筛选（不再需要先扫描）';}
    var se=document.getElementById('fkHistEnd'), ss=document.getElementById('fkHistStart');
    var nd=new Date();
    if(se&&!se.value){ se.value=fkDateStr(nd); }
    if(ss&&!ss.value){ ss.value=fkDateStr(new Date(nd.getTime()-6*86400000)); }
    fkHistLoad();
  }
}
function fkToggleScan(){
  if(FK_SCAN.mode==='history'){ fkHistLoad(); }
  else { fkToggleAuto(); }
}
function fkScanIntervalForPeriod(period){
  // 按 K 线周期匹配扫描频率: 分钟线要快, 日线可慢
  var map={'1m':5000,'5m':8000,'15m':12000,'30m':15000,'60m':20000,'day':30000,'week':15000,'month':20000,'quarter':30000};
  return map[period] || 15000;
}
var FK_PERIOD_LABELS={'1m':'1分','5m':'5分','15m':'15分','30m':'30分','60m':'60分','day':'日','week':'周','month':'月','quarter':'季'};
function fkSelectedPeriods(){
  var cbs=document.querySelectorAll('#fkScanPeriods .fk-period-cb');
  var out=[];
  cbs.forEach(function(cb){ if(cb.checked) out.push(cb.value); });
  return out;
}
// [2026-09-28] 周期显示过滤: 仅展示用户在"周期"勾选框里勾选的周期; 取消勾选即在前端隐藏。
// 后端(自动监控)仍全量抓取所有周期 —— 显示过滤不重扫、切换即时生效、重新勾选自我修复。
function fkPeriodVisible(p){
  var sel=fkSelectedPeriods();
  if(!sel.length) return true;            // 极端情况全未勾选时不过滤, 避免空屏
  return sel.indexOf(p)>=0;
}
function fkOnPeriodToggle(cb){
  if(cb && cb.parentElement) cb.parentElement.classList.toggle('on', cb.checked);
  // [2026-10-15] 折叠面板与工具栏是同一套勾选状态 -> 双向同步
  if(typeof fkSyncToolbarPeriods==='function') fkSyncToolbarPeriods(cb ? cb.value : null, cb ? cb.checked : null);
  if(typeof fkUpdatePeriodSummary==='function') fkUpdatePeriodSummary();
  // 即时按新的周期勾选重新渲染(不重扫): 实时面板 + 通知中心
  if(typeof fkRenderAgg==='function') fkRenderAgg();
  if(typeof fkNotifyRender==='function') fkNotifyRender();
}
// ===== [2026-10-15 用户需求] 工具栏周期多选 =====
// 勾选哪些周期, 下方「多头/空头信号」表格就只显示这些周期的数据。
// 设计要点:
//   1) 与折叠面板 #fkScanPeriods 同一套勾选状态(双向同步), 不引入第二份真值;
//   2) 只做【显示过滤】, 后台自动监控仍按模板全量抓取 -> 切换即时生效、不重扫、不占天勤资源;
//   3) 一个周期都没勾 = 不过滤(显示全部), 避免误操作空屏; 想要空屏请用"清空"后再手动全不选语义。
//   4) 优先级: 用户在工具栏的勾选【覆盖】模板自带的周期列表(fkEffectivePeriods 返回 null 时回退模板周期)。
function fkToolbarSelectedPeriods(){
  var box=document.getElementById('fkToolbarPeriods');
  if(!box) return null;                 // 该页无工具栏控件 -> 不干预
  var cbs=box.querySelectorAll('.fk-toolbar-period-cb');
  if(!cbs.length) return null;
  var out=[];
  cbs.forEach(function(cb){ if(cb.checked) out.push(cb.value); });
  return out;                            // 空数组 = 全部不勾
}
function fkSyncToolbarPeriods(period, checked){
  var box=document.getElementById('fkToolbarPeriods');
  if(!box) return;
  box.querySelectorAll('.fk-toolbar-period-cb').forEach(function(cb){
    if(period && cb.value!==period) return;      // 定向同步
    cb.checked=!!checked;
    if(cb.parentElement) cb.parentElement.classList.toggle('on', cb.checked);
  });
}
function fkSetToolbarPeriods(all){
  var box=document.getElementById('fkToolbarPeriods');
  if(!box) return;
  box.querySelectorAll('.fk-toolbar-period-cb').forEach(function(cb){
    cb.checked=!!all;
    if(cb.parentElement) cb.parentElement.classList.toggle('on', !!all);
  });
  // 同步折叠面板那一份
  document.querySelectorAll('#fkScanPeriods .fk-period-cb').forEach(function(cb){
    cb.checked=!!all;
    if(cb.parentElement) cb.parentElement.classList.toggle('on', !!all);
  });
  if(typeof fkUpdatePeriodSummary==='function') fkUpdatePeriodSummary();
  if(typeof fkRenderAgg==='function') fkRenderAgg();
  if(typeof fkNotifyRender==='function') fkNotifyRender();
}
function fkOnToolbarPeriodToggle(cb){
  if(cb && cb.parentElement) cb.parentElement.classList.toggle('on', cb.checked);
  fkSyncToolbarPeriods(cb ? cb.value : null, cb ? cb.checked : null);
  // 同步折叠面板那一份
  document.querySelectorAll('#fkScanPeriods .fk-period-cb').forEach(function(s){
    if(!s || s.value!==cb.value) return;
    s.checked=cb.checked;
    if(s.parentElement) s.parentElement.classList.toggle('on', cb.checked);
  });
  if(typeof fkUpdatePeriodSummary==='function') fkUpdatePeriodSummary();
  if(typeof fkRenderAgg==='function') fkRenderAgg();
  if(typeof fkNotifyRender==='function') fkNotifyRender();
}
// ===== 下拉展开/收起(2026-10-15: 横排太占宽改下拉) =====
// 交互: 点触发按钮开合; 点页面外部收起; 按 Esc 收起。勾选复选框【不】自动收起(便于连勾多个)。
function fkTogglePeriodDrop(ev){
  if(ev && ev.stopPropagation) ev.stopPropagation();
  var box=document.getElementById('fkToolbarPeriods');
  var drop=document.getElementById('fkTpDrop');
  if(!box || !drop) return;
  var open = drop.style.display!=='none';
  drop.style.display = open ? 'none' : 'block';
  box.classList.toggle('open', !open);
  if(!open && typeof fkUpdatePeriodSummary==='function') fkUpdatePeriodSummary();
}
function fkClosePeriodDrop(){
  var box=document.getElementById('fkToolbarPeriods');
  var drop=document.getElementById('fkTpDrop');
  if(!box || !drop) return;
  if(drop.style.display==='none') return;
  drop.style.display='none';
  box.classList.remove('open');
}
function fkUpdatePeriodSummary(){
  var el=document.getElementById('fkTpSummary');
  if(!el) return;
  var sel=fkToolbarSelectedPeriods();
  if(!sel || !sel.length){ el.textContent='不过滤'; return; }
  if(sel.length>=9){ el.textContent='全部'; return; }   // 9 = 全周期全集
  var names=sel.map(function(p){ return (FK_PERIOD_LABELS&&FK_PERIOD_LABELS[p])||p; });
  el.textContent = names.length<=3 ? names.join('/') : names.slice(0,3).join('/')+'…'+(names.length-3);
}
// [2026-10-15] 全局只绑一次: 点外部收起 + Esc 收起(重复注入脚本时用标记防重)。
if(typeof window!=='undefined' && !window.__fkPeriodDropBound){
  window.__fkPeriodDropBound=true;
  document.addEventListener('click', function(e){
    var box=document.getElementById('fkToolbarPeriods');
    if(!box) return;
    if(box.contains && box.contains(e.target)) return;   // 点在控件内不关
    fkClosePeriodDrop();
  }, true);
  document.addEventListener('keydown', function(e){
    if(e.key==='Escape' || e.keyCode===27) fkClosePeriodDrop();
  });
}
function fkStartScan(){
  FK_SCAN.running=true;
  var btn=document.getElementById('fkScanBtn');   // [2026-10-09] 按钮已移除 -> 可为 null
  if(btn){ btn.textContent='停止监控'; btn.classList.add('running'); }
  var periods=fkSelectedPeriods();
  if(!periods.length){document.getElementById('fkScanStatus').textContent='请至少选择一个周期'; fkStopScan(); return;}
  var rules=fkCollectRules();
  var products=FK_SCAN.activeProducts||[];
  var prodHint=products.length?' · 限'+products.length+'品种':'';
  document.getElementById('fkScanStatus').textContent='启动多周期监控…('+periods.length+'个周期'+prodHint+', 一条线程一个周期)';
  var body='periods='+encodeURIComponent(periods.join(','))+'&rules='+encodeURIComponent(JSON.stringify(rules))+'&mode=realtime';
  if(products.length) body+='&products='+encodeURIComponent(products.join(','));
  fetch(fkApiBase()+'api/scan/multi/start',{
    method:'POST',
    headers:{'Content-Type':'application/x-www-form-urlencoded'},
    body:body
  }).then(function(r){return r.json();}).then(function(d){
    if(!d.ok){document.getElementById('fkScanStatus').textContent='启动失败:'+(d.error||''); fkStopScan(); return;}
    FK_SCAN.agg={long:[],short:[],scanned:0,total:0};
    FK_SCAN.lastAlerts={};
    FK_SCAN.alerts=[];
    FK_SCAN.notifyOpen=false;
    fkNotifyRender();
    if(FK_SCAN.timer) clearTimeout(FK_SCAN.timer);
    fkPollMonitor();
    FK_SCAN.timer=setTimeout(fkPollMonitor, 2000);
  }).catch(function(e){document.getElementById('fkScanStatus').textContent='启动异常:'+e; fkStopScan();});
}
function fkStopScan(){
  FK_SCAN.running=false;
  // [2026-10-09] #fkScanBtn(开始/停止监控按钮)已随工具栏整行移除 -> btn 可能为 null。
  // 后台自动监控切模式时会自动调本函数, 原直接解引用 btn.textContent 会抛 TypeError
  // 并中断后续清理(状态文案/timer/停线程), 必须加空值保护。
  var btn=document.getElementById('fkScanBtn');
  if(btn){
    if(FK_SCAN.mode==='history'){ btn.textContent='开始回溯'; }
    else { btn.textContent='开始监控'; btn.classList.remove('running'); }
    btn.disabled=false;
  }
  var stEl=document.getElementById('fkScanStatus'); if(stEl) stEl.textContent='已停止';
  if(FK_SCAN.timer){clearTimeout(FK_SCAN.timer); FK_SCAN.timer=null;}
  if(FK_SCAN.mode!=='history'){ fetch(fkApiBase()+'api/scan/multi/stop',{method:'POST'}).catch(function(){}); }
}
// 历史回溯: 单周期 + 日期区间, 一次性扫描历史 K 线做模型回溯(不报警/不入库)
function fkRunBacktest(){
  if(FK_SCAN.running) return;
  var periods=fkSelectedPeriods();
  if(!periods.length){document.getElementById('fkScanStatus').textContent='请至少选择一个周期'; return;}
  var start=document.getElementById('fkHistStart').value;
  var end=document.getElementById('fkHistEnd').value;
  if(!start||!end){document.getElementById('fkScanStatus').textContent='请选择起始日与结束日'; return;}
  FK_SCAN.running=true;
  var btn=document.getElementById('fkScanBtn'); btn.textContent='回溯中…'; btn.disabled=true;
  document.getElementById('fkScanStatus').textContent='历史回溯中…('+periods.join('/')+', '+start+'~'+end+')';
  var rules=fkCollectRules();
  var products=FK_SCAN.activeProducts||[];
  var body='period='+encodeURIComponent(periods[0])+'&rules='+encodeURIComponent(JSON.stringify(rules))+'&start='+encodeURIComponent(start)+'&end='+encodeURIComponent(end);
  if(products.length) body+='&products='+encodeURIComponent(products.join(','));
  fetch(fkApiBase()+'api/scan/backtest',{
    method:'POST',
    headers:{'Content-Type':'application/x-www-form-urlencoded'},
    body:body
  }).then(function(r){return r.json();}).then(function(d){
    FK_SCAN.running=false; btn.textContent='开始回溯'; btn.disabled=false;
    if(!d.ok){document.getElementById('fkScanStatus').textContent='回溯失败:'+(d.error||''); return;}
    fkRenderBacktest(d);
    var st=d.stats||{};
    document.getElementById('fkScanStatus').textContent='回溯完成: 共'+st.signal_count+'条信号(多'+st.long+'/空'+st.short+'), 耗时'+d.elapsed+'s ('+start+'~'+end+')';
  }).catch(function(e){FK_SCAN.running=false;btn.textContent='开始回溯';btn.disabled=false;document.getElementById('fkScanStatus').textContent='回溯异常:'+e;});
}
function fkRenderBacktest(d){
  var sigs=d.signals||[];
  var longs=sigs.filter(function(s){return s.side==='long';});
  var shorts=sigs.filter(function(s){return s.side==='short';});
  var st=d.stats||{};
  var html='<div class="fk-bt-summary">历史回溯 · '+d.period+' · '+d.start_date+'~'+d.end_date
    +' · 信号'+st.signal_count+'（多'+st.long+'/空'+st.short+'）· 扫描'+st.scanned+'/'+st.total+(st.failed?(' 失败'+st.failed):'')+' · 耗时'+d.elapsed+'s</div>';
  if(d.by_type && Object.keys(d.by_type).length){
    var bt=[]; for(var k in d.by_type) bt.push(k+':'+d.by_type[k]);
    html+='<div class="fk-bt-summary">类型分布: '+bt.join('  ')+'</div>';
  }
  document.getElementById('fkTotalCount').textContent=st.signal_count||0;
  document.getElementById('fkHeadLong').textContent=longs.length;
  document.getElementById('fkHeadShort').textContent=shorts.length;
  document.getElementById('fkLongResult').innerHTML = longs.length? fkRenderHistTable(longs) : '<div class="fk-scan-empty hist">该区间无多头信号</div>';
  document.getElementById('fkShortResult').innerHTML = shorts.length? fkRenderHistTable(shorts) : '<div class="fk-scan-empty hist">该区间无空头信号</div>';
}
/* [2026-10-30] 触发时间统一格式化(用户裁定口径):
   - 日/周/月/季(period 明确): 只保留月日 "10-30"
   - 分钟级(5m/15m/30m/60m): 只保留时分 "11:20" (去日期去秒)
   - 时间戳为零点(天勤日/周/月 bar 时间戳=交易日零点, 2026-09-24 实证)兜底转月日
   - 源本身就是短格式("14:55" / "10-30")原样返回 */
function fkFmtTrigTime(t, period){
  t=String(t||'');
  if(!t) return '';
  var m=t.match(/^(\d{4})-(\d{1,2})-(\d{1,2})[ T](\d{1,2}):(\d{2})(?::\d{2})?/);
  if(!m) return t;
  var md=('0'+m[2]).slice(-2)+'-'+('0'+m[3]).slice(-2);
  var hi=period && ('|day|week|month|quarter|').indexOf('|'+period+'|')>=0;
  if(hi) return md;
  if(m[4]==='00'&&m[5]==='00') return md;
  return ('0'+m[4]).slice(-2)+':'+m[5];
}
function fkRenderHistTable(list){
  var html='<table class="fk-scan-table"><thead><tr>'
    +'<th class="col-num">序号</th><th class="col-period">周期</th><th class="col-sym">合约</th>'
    +'<th class="col-time">触发时间</th><th class="col-price">最新价</th>'
    +'<th class="col-change">涨跌幅</th><th class="col-ma">MA60/20</th><th class="col-dir">方向</th><th class="col-signals">信号</th></tr></thead><tbody>';
  list.forEach(function(s,idx){
    var side=s.side||'long';
    // [2026-11-19 用户需求] 涨跌幅着色按【实际涨跌正负】而非多空方向: 涨红跌绿。
    // 取 changePct 优先, 回落 change; 无数据用空类(中性)。多头跌也标绿, 空头涨也标红。
    var _chg = (s.change_pct!=null&&!isNaN(s.change_pct))?s.change_pct:((s.change!=null&&!isNaN(s.change))?s.change:null);
    var chgCls = (_chg==null)?'':(_chg>0?'up':(_chg<0?'down':''));
    var sym=s.symbol||'';
    var disp=s.display_name||s.real_symbol||sym;
    var tt=s.trigger_time||'';
    // [2026-10-30] 统一走 fkFmtTrigTime: 分钟级=HH:MM(去秒), 日/周/月/季=MM-DD
    var timeHtml=fkFmtTrigTime(tt, s.period)||'—';
    var closeVal=s.close, change=s.change, changePct=s.change_pct;
    var priceHtml=(closeVal!=null&&!isNaN(closeVal))?Number(closeVal).toFixed(2):'—';
    var changeHtml='—', pctHtml='—';
    if(change!=null&&!isNaN(change)){ var sg=change>0?'+':''; changeHtml=sg+Number(change).toFixed(2); }
    if(changePct!=null&&!isNaN(changePct)){ var sg=changePct>0?'+':''; pctHtml=sg+Number(changePct).toFixed(2)+'%'; }
    // [2026-10-12] 合约列: 平时只显示名称/主连码; 悬停浮现代码提示层(与实时监控列表一致)
    var shortCode=fkShortCode(s.real_symbol||'');
    var cellAttr=shortCode?(' data-code="'+fkHtml(shortCode)+'" data-main="'+fkHtml(sym)+'"'):'';
    html+='<tr><td class="col-num">'+(idx+1)+'</td>'
      +'<td class="col-period">'+(FK_PERIOD_LABELS[s.period||'day']||s.period||'')+'</td>'
      +'<td class="col-sym"'+cellAttr+' onclick="fkOpenSym(\''+encodeURIComponent(sym)+'\',\''+(s.period||'day')+'\')">'+fkHtml(disp)+'<span class="sub">'+(fkSubLabel(s.real_symbol) || fkHtml(sym))+'</span></td>'
      +'<td class="col-time">'+timeHtml+'</td>'
      +'<td class="col-price">'+priceHtml+'</td>'
      +'<td class="col-change '+chgCls+'"><div class="pct">'+pctHtml+'</div><div class="pts">('+changeHtml+')</div></td>'
      +'<td class="col-ma">'+fkMaTags(closeVal, s.ma60, s.ma20)+'</td>'
      +'<td class="col-dir '+side+'">'+(side==='short'?'空头':'多头')+'</td>'
      +'<td class="col-signals"><span class="fk-scan-tag '+side+'">'+fkHtml(s.name||s.type||s.rule_name||s.signal_type||'')+'</span></td>'
      +'</tr>';
  });
  return html+'</tbody></table>';
}
// ===== 后台自动监控: 实时 tab 的数据源（不用手点，交易时段后端自动跑）=====
function fkUpdateAutoStatus(){
  var a=FK_SCAN.auto;
  var el=document.getElementById('fkScanStatus');
  var btn=document.getElementById('fkScanBtn');
  if(!a||!el) return;
  var running=(a.periods||[]).map(function(p){return FK_PERIOD_LABELS[p]||p;});
  var head;
  if(a.no_valid_account){ head='⚠ 系统无未到期的天勤账号，无法获取监控数据（请在账户管理中续费或添加有效账号）'; }
  else if(a.backfill&&a.backfill.running){ head='正在补扫启动后的今日信号… '+(a.backfill.progress||''); }
  else if(a.paused){ head='已暂停自动监控（点右侧按钮可恢复）'; }
  else if(a.trading_now){ head='后台自动监控中'+(running.length?(' · '+running.join('/')):' · 正在启动…'); }
  else { head='非交易时段（自动监控收盘后停止，仍展示当天信号）'; }
  if(a.trading_day) head+=' · 交易日 '+a.trading_day;
  if(a.symbols_used) head+=' · 覆盖 '+a.symbols_used+'/'+(a.symbols_total||a.symbols_used)+' 主连 × '+(a.auto_periods||[]).length+' 周期';
  if(a.pool_source) head+=' · 监控池: '+a.pool_source;
  if(a.pool_cut) head+=' · 已按优先级截断 '+a.pool_cut+' 只(会话 K 线预算上限)';
  if(a.budget_cap) head+=' · 会话 K 线对象 '+(a.budget||0)+'/'+a.budget_cap;
  el.textContent=head;
  if(btn && FK_SCAN.mode==='realtime'){
    btn.textContent = a.paused ? '恢复自动监控' : '暂停自动监控';
    if(a.paused){ btn.classList.remove('running'); } else { btn.classList.add('running'); }
  }
}
function fkToggleAuto(){
  var a=FK_SCAN.auto||{};
  var q=a.paused?'0':'1';
  var el=document.getElementById('fkScanStatus');
  if(el) el.textContent=(a.paused?'正在恢复自动监控…':'正在暂停自动监控…');
  fetch(fkApiBase()+'api/scan/auto?pause='+q,{method:'POST'}).then(function(r){return r.json();}).then(function(d){
    FK_SCAN.auto=d.auto||null; fkUpdateAutoStatus();
  }).catch(function(e){ if(el) el.textContent='操作异常:'+e; });
}
/* [2026-10-21 初版 / 2026-10-22 修订] 幻影信号合并: 未闭合 bar 上成立的交叉(用户裁定:
   实时性优先, 照样放出来, 但与正式信号区分 -> 换色 + 标注"幻影金叉/幻影死叉")。
   [2026-10-22] 用户新裁定: 幻影叉【不移除】—— 闭合后保留幻影, 同时由正式链路新出
   真实金叉/死叉, 两者同屏展示(幻影=虚线紫标, 真实=实标)。故移除"已有正式信号则丢弃
   幻影"的旧去重逻辑, 幻影始终并入(除非该标的周期未在下发范围)。
   [2026-10-22 二次裁定] 虚惊(unconfirmed=收盘未确认)改为【过滤】: 不并入、不展示、不报警;
   仅 pending(成型中)与 confirmed(收盘被真叉确认)两类幻影保留展示。 */
/* [2026-11-09] 幻影行指标首屏兜底: 后端 MA 预热缓存尚未就绪时, 从同一 symbol 的
   正式信号行借用同口径指标(MA60/20=本周期末根, 日线两列=日线方向), 让幻影行一进
   页面就有参考数据; 后端缓存热了以后 e.* 精确值优先, 不再借用。 */
function fkBorrowInd(it, r, side){
  if(!r) return it;
  var pool=(r[side]||[]).concat(r[side==='short'?'long':'short']||[]);
  // [2026-11-10] 涨跌同样借用(后端昨结算缓存未热时首屏不留空); 后端精确值一到即优先
  var keys=['ma60','ma20','day_ma20_dir','day_ma60_dir',
            'boll_u_dir','boll_m_dir','boll_l_dir','change','change_pct','live_price'];
  for(var i=0;i<pool.length;i++){
    var o=pool[i];
    if(!o||o.edge||o.symbol!==it.symbol) continue;
    for(var j=0;j<keys.length;j++){
      var k=keys[j];
      if(it[k]==null && o[k]!=null) it[k]=o[k];
    }
    if(it.ma60!=null && it.boll_u_dir!=null) break;
  }
  return it;
}
function fkMergeEdge(results, edges){
  if(!edges||!edges.length||!results) return 0;
  var n=0;
  edges.forEach(function(e){
    // [2026-10-22] 虚惊(unconfirmed=盘中曾闪过交叉但收盘未确认的真叉)不再展示, 直接过滤掉:
    //   用户裁定"虚惊改为过滤" —— 幻影只保留 pending(成型中)与 confirmed(收盘被真叉确认)两类,
    //   unconfirmed 既不并入表格也不触发报警。
    if(e.edge_status==='unconfirmed') return;
    var p=e.period, r=results[p];
    if(!r) return;
    var side=(e.side==='short')?'short':'long';
    // [2026-10-22] display_name 取后端回传的中文合约名(如 胶合板主连), 回退 e.symbol 防缺字段
    var item={symbol:e.symbol, real_symbol:e.real_symbol||e.symbol, display_name:e.display_name||e.symbol,
              period:p, side:side, edge:true, edge_status:e.edge_status||'pending', close:e.close,
              // [2026-11-13] 检出时刻(真实落库时间)。与 trigger_time(K线柱起点)严格区分:
              //   11-13 实锤「9:57 才出现 9:55 的死叉」= bar 起点 09:55, 价格走到 MACD
              //   交叉阈值才在 09:57:03 落库, 属波动等待而非计算延迟。页面据此加小字说明。
              detected_at:e.detected_at||null,
              // [2026-11-10] 涨跌点数必须挂上: fkRenderRow 读 item.change, 旧版只挂 pct -> 恒 —
              change:(e.change!=null?e.change:null), change_pct:(e.change_pct!=null?e.change_pct:null),
              // [2026-11-09] 后端 api_scan_edge 已补 MA60/20 + 日MA20/60 + BOLL方向, 不再写死 null
              ma60:(e.ma60!=null?e.ma60:null), ma20:(e.ma20!=null?e.ma20:null),
              day_ma20_dir:e.day_ma20_dir, day_ma60_dir:e.day_ma60_dir,
              boll_u_dir:e.boll_u_dir, boll_m_dir:e.boll_m_dir, boll_l_dir:e.boll_l_dir,
              signals:[{type:e.type, rule_id:e.rule_id, name:e.rule_name||e.type,
                        side:side, trigger_time:e.trigger_time, bar_time:e.bar_time}]};
    r[side]=r[side]||[];
    fkBorrowInd(item, r, side);   // 冷启动首屏: 同 symbol 正式信号行借用同口径指标
    r[side].push(item);
    n++;
  });
  return n;
}
function fkPollToday(){
  if(FK_SCAN.mode!=='realtime'){ return; }
  Promise.all([
    fetch(fkApiBase()+'api/scan/multi/today').then(function(r){return r.json();}),
    fetch(fkApiBase()+'api/scan/edge').then(function(r){return r.json();})
                 .catch(function(){ return {edge:(FK_SCAN.lastEdges||[])}; })
  ]).then(function(res){
    var d=res[0]||{}, ed=(res[1]&&res[1].edge)||[];
    if(!d.ok) return;
    FK_SCAN.lastEdges=ed;   // [2026-10-22] 记住本轮成功结果, 下轮失败时沿用, 防幻影闪没
    if(d.auto) FK_SCAN.auto=d.auto;
    var first=!FK_SCAN.alertArmed;   // 首轮只渲染不报警: 避免一开页面把当天历史信号全弹一遍
    FK_SCAN.agg={long:[],short:[],scanned:0,total:0};
    var results=d.results||{};
    fkMergeEdge(results, ed);        // 幻影信号并入(未闭合即报)
    Object.keys(results).forEach(function(p){
      var r=results[p]; if(r&&r.ok) fkMergeResult(r,p,first);   // first=首拍: 只登记基线不响铃
    });
    fkRenderAgg();
    fkIvpSyncPriority();          // [2026-11-05] 新产品出现才上报优先池(签名去重, 不重复请求)
    fkUpdateAutoStatus();
    if(first) FK_SCAN.alertArmed=true;
  }).catch(function(e){});
}
// ===== 历史回溯: 直接读库里已落库信号 =====
function fkHistLoad(){
  var st=document.getElementById('fkHistStart'), en=document.getElementById('fkHistEnd');
  var pd=document.getElementById('fkHistPeriod'), sd=document.getElementById('fkHistSide');
  var el=document.getElementById('fkScanStatus');
  var qs='limit=500&offset=0';
  if(st&&st.value) qs+='&start='+encodeURIComponent(st.value+' 00:00');
  if(en&&en.value) qs+='&end='+encodeURIComponent(en.value+' 23:59');
  if(pd&&pd.value) qs+='&period='+encodeURIComponent(pd.value);
  if(sd&&sd.value) qs+='&side='+encodeURIComponent(sd.value);
  if(el) el.textContent='查询历史信号…';
  fetch(fkApiBase()+'api/scan/history?'+qs).then(function(r){return r.json();}).then(function(d){
    if(!d.ok){ if(el) el.textContent='查询失败:'+(d.error||''); return; }
    var rows=d.rows||[];
    // [2026-10-15] 工具栏周期多选: 历史回溯同样只显示勾选周期的数据(未指定单周期时生效)
    var tb=fkToolbarSelectedPeriods();
    if(tb && tb.length && !(pd&&pd.value)){
      rows=rows.filter(function(r){ return tb.indexOf(r.period)>=0; });
    }
    var longs=rows.filter(function(r){return r.side==='long';});
    var shorts=rows.filter(function(r){return r.side==='short';});
    document.getElementById('fkTotalCount').textContent=longs.length+shorts.length;
    document.getElementById('fkHeadLong').textContent=longs.length;
    document.getElementById('fkHeadShort').textContent=shorts.length;
    document.getElementById('fkLongResult').innerHTML = longs.length? fkRenderHistTable(longs) : '<div class="fk-scan-empty hist">该条件下无多头历史信号</div>';
    document.getElementById('fkShortResult').innerHTML = shorts.length? fkRenderHistTable(shorts) : '<div class="fk-scan-empty hist">该条件下无空头历史信号</div>';
    if(el) el.textContent='历史信号 共'+(longs.length+shorts.length)+'条（本页 '+rows.length+'，多 '+longs.length+' / 空 '+shorts.length+'）';
  }).catch(function(e){ if(el) el.textContent='查询异常:'+e; });
}
// 多周期监控: 后端每条线程一个周期持续扫描并异步入库, 前端每 2s 轮询渲染(不阻塞、不影响扫描速度)
function fkPollMonitor(){
  if(!FK_SCAN.running) return;
  var base=fkApiBase();
  Promise.all([
    fetch(base+'api/scan/multi/latest').then(function(r){return r.json();}),
    fetch(base+'api/scan/multi/status').then(function(r){return r.json();})
  ]).then(function(arr){
    var latest=arr[0], status=arr[1];
    FK_SCAN.agg={long:[],short:[],scanned:0,total:0};
    var anyNoLive=false, anyLive=false;
    // 当前盘次提示(日盘/夜盘/休市); 盘结束后实时面板清空, 数据到历史回溯查看
    var sess=(latest&&latest.session)?latest.session:null;
    var sessTxt='';
    if(sess){ sessTxt = sess.id ? (' · 本盘:'+sess.label) : ' · 休市(本盘已清理, 数据见历史回溯)'; }
    if(latest && latest.ok){
      var results=latest.results||{};
      Object.keys(results).forEach(function(p){
        var d=results[p]; if(d&&d.ok){ fkMergeResult(d,p); if(d.live_only && !d.live_data) anyNoLive=true; if(d.live_data) anyLive=true; }
      });
    }
    fkRenderAgg();
    var st=status&&status.status?status.status:{};
    var parts=[];
    Object.keys(st).forEach(function(p){
      var s=st[p];
      parts.push((FK_PERIOD_LABELS[p]||p)+':'+(s.last_scan?('✓'+s.last_count):'…')+(s.last_error?'⚠':''));
    });
    if(anyNoLive && !anyLive){
      document.getElementById('fkScanStatus').textContent='休市/无实时行情（实时模式仅监控当前 bar，不扫描历史）'+sessTxt;
    } else {
      document.getElementById('fkScanStatus').textContent='监控中 '+Object.keys(st).length+' 周期 | '+parts.join('  ')+sessTxt;
    }
  }).catch(function(e){ /* 单次轮询异常忽略, 下次继续 */ });
  if(FK_SCAN.running) FK_SCAN.timer=setTimeout(fkPollMonitor, 2000);
}
function fkCollectRules(){
  var rules=[];
  FK_SCAN.rules.forEach(function(r,i){
    var cb=document.getElementById('fkRule_'+i);
    var rule=JSON.parse(JSON.stringify(r)); rule.enabled=cb&&cb.checked;
    var row=cb?cb.parentElement:null;
    if(row){
      if(!rule.indicator_params) rule.indicator_params={};
      var inputs=row.querySelectorAll('input[data-key], select[data-key]');
      inputs.forEach(function(inp){
        var k=inp.getAttribute('data-key'), v=inp.value;
        if(k.indexOf('indicator_')===0){
          var ik=k.substring(10);
          rule.indicator_params[ik]= (v==='')?null:(v.indexOf('.')>=0?parseFloat(v):parseInt(v,10));
        } else {
          if(inp.tagName==='SELECT'){ rule.params[k]=v; }
          else if(v===''){ rule.params[k]=null; }
          else if(v.indexOf('.')>=0) rule.params[k]=parseFloat(v); else rule.params[k]=parseInt(v,10);
        }
      });
    }
    rules.push(rule);
  });
  return rules;
}
function fkRunBatch(){
  if(!FK_SCAN.running) return;
  if(FK_SCAN.scanning){ FK_SCAN.timer=setTimeout(fkRunBatch, FK_SCAN.interval); return; }
  FK_SCAN.scanning=true;
  var periods=fkSelectedPeriods();
  if(!periods.length){ fkStopScan(); return; }
  document.getElementById('fkScanStatus').textContent='扫描中…('+periods.length+'个周期)';
  var rules=fkCollectRules();
  var base=fkApiBase();
  var promises=periods.map(function(p){
    return fetch(base+'api/scan?period='+encodeURIComponent(p),{
      method:'POST',
      headers:{'Content-Type':'application/x-www-form-urlencoded'},
      body:'rules='+encodeURIComponent(JSON.stringify(rules))
    }).then(function(r){return r.json();}).then(function(d){ if(d&&d.ok) fkMergeResult(d,p); return d; })
      .catch(function(e){return null;});
  });
  Promise.all(promises).then(function(results){
    FK_SCAN.scanning=false;
    var agg={scanned:0,total:0};
    results.filter(Boolean).forEach(function(d){ if(d.stats){agg.scanned+=(d.stats.scanned||0);agg.total+=(d.stats.total||0);} });
    document.getElementById('fkScanStatus').textContent='上次:'+new Date().toLocaleTimeString()+' 共'+(FK_SCAN.agg.long.length+FK_SCAN.agg.short.length)+' 多'+FK_SCAN.agg.long.length+' 空'+FK_SCAN.agg.short.length+' ('+periods.join('/')+')';
    fkRenderAgg();
    if(FK_SCAN.running) FK_SCAN.timer=setTimeout(fkRunBatch, FK_SCAN.interval);
  });
}
function fkMergeResult(d,period,armOnly){
  // [2026-11-25] 首拍也要登记去重基线: 旧版首拍 silent=true 直接跳过 fkCheckAlertsItem,
  //   导致 lastAlerts 全空, 第二拍把当天全部信号当新增一次性响铃(含滴滴滴)。
  //   armOnly=true = 只写 lastAlerts 不响铃; 之后真实新增才触发声音。
  (d.long||[]).forEach(function(it){ it.period=period; FK_SCAN.agg.long.push(it); fkCheckAlertsItem(it,'long',period,armOnly); });
  (d.short||[]).forEach(function(it){ it.period=period; FK_SCAN.agg.short.push(it); fkCheckAlertsItem(it,'short',period,armOnly); });
}
// ===== [2026-10-09] 模板视图过滤 + 非当前模板数据提示 =====
function fkCurTpl(){
  var id=FK_SCAN.curTemplateId;
  if(id==null||id==='') return null;
  var ts=FK_SCAN.userTemplates||[];
  for(var i=0;i<ts.length;i++){ if(String(ts[i].id)===String(id)) return ts[i]; }
  return null;
}
function fkRenderTplSelect(){
  var sel=document.getElementById('fkTplSelect');
  if(!sel) return;
  var ts=FK_SCAN.userTemplates||[];
  var cur=FK_SCAN.curTemplateId||'';
  var html='<option value="">全部模板(并集)</option>';
  ts.forEach(function(t){ html+='<option value="'+t.id+'">'+fkHtml(t.name)+'</option>'; });
  sel.innerHTML=html;
  sel.value=cur;
}
function fkOnTplSelect(sel){
  var v = sel ? sel.value : '';
  FK_SCAN.curTemplateId = v;
  try{ localStorage.setItem('fkCurTpl', v); }catch(e){}
  if(FK_SCAN.mode==='history'){ fkHistLoad(); }
  else { fkRenderAgg(); }
}
function fkSelectTpl(id){
  var sel=document.getElementById('fkTplSelect');
  if(sel) sel.value=String(id);
  fkOnTplSelect(sel||{value:String(id)});
}
function fkTplSymMatch(sym, tpl){
  if(!tpl || !tpl.products || !tpl.products.length) return true;
  var norm=(sym||'').split('@').pop();
  for(var i=0;i<tpl.products.length;i++){
    var p=tpl.products[i];
    if(p===sym || p===norm || (sym&&sym.indexOf(p)>=0)) return true;
  }
  return false;
}
function fkEffectivePeriods(tpl){
  // [2026-10-15 用户需求] 工具栏周期勾选优先级最高: 用户手动勾了哪些周期, 表格就只显示哪些。
  // 未做任何勾选(全不勾)时回退原口径(模板周期 -> 页面勾选框), 避免误操作导致空屏。
  var tb=fkToolbarSelectedPeriods();
  if(tb && tb.length) return tb;
  if(tpl && tpl.periods && tpl.periods.length) return tpl.periods;
  return fkSelectedPeriods();   // 全部模板模式: 沿用页面周期勾选框
}
function fkTplItemMatch(it, tpl, effPeriods){
  if(!fkTplSymMatch(it.symbol, tpl)) return false;
  if(effPeriods && effPeriods.length && effPeriods.indexOf(it.period)<0) return false;
  return true;
}
function fkTplSigMatch(item, sig, tpl){
  if(!tpl) return true;
  if(tpl.rules && tpl.rules.length){
    var rids={};
    for(var i=0;i<tpl.rules.length;i++){ var r=tpl.rules[i]; if(r&&r.id!=null) rids[r.id]=1; }
    if(!rids[sig.rule_id]) return false;
  }
  return true;
}
var FK_TPL_TOAST_COOLDOWN=30000;
function fkTplCheckOthers(agg){
  var cur=fkCurTpl();
  if(!cur) return;   // 全部模板模式不提示
  var others=(FK_SCAN.userTemplates||[]).filter(function(t){ return String(t.id)!==String(cur.id); });
  var now=Date.now();
  others.forEach(function(t){
    if(!t.products || !t.products.length) return;   // 无品种范围的模板不提示
    var cnt=0;
    (agg.long||[]).concat(agg.short||[]).forEach(function(it){
      if(fkTplSymMatch(it.symbol,t) && (!t.periods||!t.periods.length || t.periods.indexOf(it.period)>=0)) cnt++;
    });
    if(cnt>0){
      var last=FK_SCAN._tplToastLast[t.id]||0;
      if(now-last > FK_TPL_TOAST_COOLDOWN){
        FK_SCAN._tplToastLast[t.id]=now;
        fkTplToastShow(t, cnt);
      }
    }
  });
}
function fkTplToastShow(t, cnt){
  var wrap=document.getElementById('fkTplToastWrap');
  if(!wrap){ wrap=document.createElement('div'); wrap.id='fkTplToastWrap'; wrap.className='fk-tpl-toast-wrap'; (document.body||document.documentElement).appendChild(wrap); }
  var el=document.createElement('div');
  el.className='fk-tpl-toast';
  el.innerHTML='<span class="t-ico">🔔</span><span class="t-msg">模板 <b>'+fkHtml(t.name)+'</b> 有 '+cnt+' 条信号（点击切换查看）</span>';
  el.onclick=function(){ fkSelectTpl(t.id); if(el.parentNode) el.parentNode.removeChild(el); };
  wrap.appendChild(el);
  setTimeout(function(){ if(el.parentNode) el.parentNode.removeChild(el); }, 8000);
}
function fkRenderAgg(){
  // [2026-10-09] 模板视图过滤: 当前模板决定品种/周期口径(规则在 fkFlattenByTime 层过滤)
  var tpl=fkCurTpl();
  var effPeriods=fkEffectivePeriods(tpl);
  var _hp=fkIsHidePhantom();   // [2026-11-18] 「不看幻影」: 过滤 MACD 幻影行与纯 KDJ 幻影行
  var longs=[], shorts=[];
  (FK_SCAN.agg.long||[]).forEach(function(it){ if(_hp && !fkItemHasVisibleSig(it)) return; if(fkTplItemMatch(it,tpl,effPeriods)) longs.push(it); });
  (FK_SCAN.agg.short||[]).forEach(function(it){ if(_hp && !fkItemHasVisibleSig(it)) return; if(fkTplItemMatch(it,tpl,effPeriods)) shorts.push(it); });
  fkTplCheckOthers(FK_SCAN.agg);   // 非当前模板有数据 -> 左上角聚合提示
  var total=longs.length+shorts.length;
  document.getElementById('fkTotalCount').textContent=total;
  document.getElementById('fkHeadLong').textContent=longs.length;
  document.getElementById('fkHeadShort').textContent=shorts.length;
  document.getElementById('fkLongResult').innerHTML = longs.length? fkRenderTable(longs,'long') : '<div class="fk-scan-empty">暂无多头信号</div>';
  document.getElementById('fkShortResult').innerHTML = shorts.length? fkRenderTable(shorts,'short') : '<div class="fk-scan-empty">暂无空头信号</div>';
  // [2026-11-10] 叉型查询浮窗开着时跟随页面 3s 轮询刷新: 纯内存重建, 零额外 HTTP
  if(typeof FK_CROSS_OPEN!=='undefined' && FK_CROSS_OPEN &&
     typeof fkCrossBuildRows==='function'){ fkCrossBuildRows(); fkCrossRender(); }
}
function fkRenderScanResult(d){
  var longs=d.long||[], shorts=d.short||[], total=longs.length+shorts.length;
  document.getElementById('fkTotalCount').textContent=total;
  document.getElementById('fkHeadLong').textContent=longs.length;
  document.getElementById('fkHeadShort').textContent=shorts.length;
  longs.sort(function(a,b){ return fkFirstTime(b)-fkFirstTime(a); });
  shorts.sort(function(a,b){ return fkFirstTime(b)-fkFirstTime(a); });
  document.getElementById('fkLongResult').innerHTML = longs.length? fkRenderTable(longs,'long') : '<div class="fk-scan-empty">暂无多头信号</div>';
  document.getElementById('fkShortResult').innerHTML = shorts.length? fkRenderTable(shorts,'short') : '<div class="fk-scan-empty">暂无空头信号</div>';
}
function fkFirstTime(item){
  var t=(item.signals&&item.signals[0]&&item.signals[0].trigger_time)||item.trigger_time||'';
  return String(t).replace(/[^0-9]/g,'')||'0';
}
function fkFlattenByTime(list){
  /* 2026-09-24 15:28 用户裁定: 一条 = 一个品种 x 一个触发时间 x 一个状态(信号),
     完全不合并 —— 同一时间点有几个信号就几行, 每行只显示一个信号;
     全局按触发时间倒序(近的在上), 同一时刻按品种名稳定排序。
     [2026-10-09] 选中模板时, 仅保留该模板规则命中的信号(三要素全用, 规则维度在此层过滤)。 */
  var tpl=fkCurTpl();
  var _hp=fkIsHidePhantom();   // [2026-11-18] 「不看幻影」: 逐条滤掉 KDJ 幻影叉(sg.phantom); 历史视图同走此层
  var rows=[];
  var markSort=!!(typeof FK_SCAN!=='undefined' && FK_SCAN.markSort);
  (list||[]).forEach(function(item){
    var sigs=(item.signals||[]);
    if(_hp){ sigs = sigs.filter(function(s){ return !s.phantom; }); }
    if(tpl){ sigs = sigs.filter(function(s){ return fkTplSigMatch(item, s, tpl); }); }
    sigs.forEach(function(s){
      // [2026-11-16] 标注优先: 每行只算一次方向★(O(n)), 作为排序主键; 不额外查询/HTTP。
      //   [2026-11-24] 矛盾行(看空遇多头/看多遇空头)此前 fkViewMarkSide 返回空->不置顶;
      //     改为: 有任意标注(fkViewMarkAny)即置顶, 同向★(bull/bear)仍排在矛盾行之前。
      //   排序键取三档: 2=同向★ / 1=仅标注(含矛盾) / 0=无标注, 兼容旧 bool 判断(非0即置顶)。
      var mk=0;
      if(markSort){
        var _sym=item.real_symbol||item.symbol;
        if(typeof fkViewMarkAny==='function' && fkViewMarkAny(_sym)){
          mk=1;                                      // 有标注(含矛盾行)->置顶
          var st=(typeof fkCrossSigState==='function')?fkCrossSigState(s):'';
          if(!st){ var sd=s.side==='short'?'short':'long'; st=(sd==='short')?'death':'golden'; }
          var _side=(typeof fkViewMarkSide==='function')?fkViewMarkSide(_sym, st):'';
          if(_side) mk=2;                            // 同向★优先于矛盾行
        }
      }
      rows.push({item:item, time:s.trigger_time||'', sig:s, _mk:mk});
    });
  });
  rows.sort(function(a,b){
    // 标注行置顶(2026-11-24): _mk 三档 2=同向★ / 1=仅标注(含矛盾行) / 0=无标注;
    //   同向★排最前, 矛盾标注行次之, 无标注垫底; 同档内再走原时间倒序口径。
    if(markSort){
      var ma=a._mk||0, mb=b._mk||0;
      if(ma!==mb) return mb-ma;
    }
    var ka=String(a.time).replace(/[^0-9]/g,''), kb=String(b.time).replace(/[^0-9]/g,'');
    if(ka!==kb) return ka<kb?1:-1;
    var na=String(a.item.display_name||a.item.symbol||''), nb=String(b.item.display_name||b.item.symbol||'');
    if(na!==nb) return na<nb?-1:1;
    return (b.item.close||0)-(a.item.close||0);
  });
  return rows;
}
function fkRenderTable(list, side){
  var rows=fkFlattenByTime(list);
  var html='<table class="fk-scan-table fk-rt-table"><thead><tr>'+
    '<th class="col-num">序号</th>'+
    '<th class="col-period">周期</th>'+
    '<th class="col-sym" title="合约列第二行显示临近子合约/剩余天数, 其后为平值隐波百分位 IVP(≥80%偏贵卖权为主, ≤20%偏便宜买权为主); 灰色 IV=历史积累中(满60交易日自动切百分位)">合约</th>'+
    '<th class="col-time" title="触发时间=该K线柱的起点; 幻影信号下方灰色小字为实际检出时刻, 两者相差属价格走到交叉阈值的等待">触发时间</th>'+
    '<th class="col-price">最新价/涨跌</th>'+
    '<th class="col-ma">MA60/20</th>'+
    '<th class="col-dma">日MA20/60</th>'+
    '<th class="col-boll" title="三个箭头依次为 BOLL 上/中/下轨方向, 按本行周期计算(5分钟行=5分钟BOLL)">BOLL方向</th>'+
    '<th class="col-signals">触发信号</th>'+
    '<th class="col-colset" title="列显示设置"><span class="fk-colset-btn" onclick="fkOpenColVis(event)">⚙</span></th>'+
    '</tr></thead><tbody>';
  rows.forEach(function(row,idx){
    html+=fkRenderRow(row.item, idx+1, side, row.time, row.sig);
  });
  return html+'</tbody></table>';
}
/* [2026-10-16] MA60/MA20 标签(涨跌幅旁): 均线高于现价=绿↓, 低于现价=红↑,
   与参考端口径一致(已用参考图13行x2标签实测对账: MA高于现价->绿, 低于->红)。
   title 悬浮显示均线绝对值与距现价差值, 平时不占版面。 */
function fkMaTag(label, ma, close){
  if(ma==null||close==null||isNaN(ma)||isNaN(close)) return '';
  var diff=ma-close, cls='ma-f', arrow='';
  if(diff>0){ cls='ma-g'; arrow='↓'; }
  else if(diff<0){ cls='ma-r'; arrow='↑'; }
  var tip='MA'+label+': '+Number(ma).toFixed(2);
  tip += diff>0 ? ' (高于现价 '+diff.toFixed(2)+')' : (diff<0 ? ' (低于现价 '+(-diff).toFixed(2)+')' : ' (与现价持平)');
  return '<span class="fk-ma-tag '+cls+'" title="'+tip+'">'+label+arrow+'</span>';
}
function fkMaTags(close, ma60, ma20){
  return fkMaTag('60', ma60, close)+fkMaTag('20', ma20, close);
}
/* [2026-10-27] 日线 MA20/60 方向 + BOLL 三轨方向两列。
   两列均为【日线口径的方向】(用户原始需求: "每个信号的日线的MA60/MA20的方向;
   BOLL线上中下轨的趋势方向"), 数据来自后端 pub_day_ind_map(300s 缓存, 全模板池)。
   样式与左侧 MA60/20 列同款 fk-ma-tag: ↑红(向上) ↓绿(向下) →灰(持平)。 */
function fkDayArrow(v,hot){
  var hc=hot?' fk-boll-hot':'';
  return v>0?'<span class="fk-ma-tag ma-r'+hc+'">↑</span>'
        :(v<0?'<span class="fk-ma-tag ma-g'+hc+'">↓</span>'
        :'<span class="fk-ma-tag'+hc+'" style="color:var(--muted)">→</span>');
}
function fkDayMaCell(it){
  if(it.day_ma20_dir==null&&it.day_ma60_dir==null) return '<span style="color:var(--muted)">—</span>';
  return '<span class="fk-ma-tag '+(it.day_ma20_dir>0?'ma-r':(it.day_ma20_dir<0?'ma-g':''))+'" '
    +'title="日线MA20方向: '+(it.day_ma20_dir>0?'向上':(it.day_ma20_dir<0?'向下':'持平'))+'">20'
    +(it.day_ma20_dir>0?'↑':(it.day_ma20_dir<0?'↓':'→'))+'</span>'
    +'<span class="fk-ma-tag '+(it.day_ma60_dir>0?'ma-r':(it.day_ma60_dir<0?'ma-g':''))+'" '
    +'title="日线MA60方向: '+(it.day_ma60_dir>0?'向上':(it.day_ma60_dir<0?'向下':'持平'))+'">60'
    +(it.day_ma60_dir>0?'↑':(it.day_ma60_dir<0?'↓':'→'))+'</span>';
}
function fkDayBollCell(it){
  if(it.boll_u_dir==null) return '<span style="color:var(--muted)">—</span>';
  var u=it.boll_u_dir, m=it.boll_m_dir, l=it.boll_l_dir;
  // [2026-11-19 用户需求] "上下下"(上↑中↓下↓) 或 "上上下"(上↑中↑下↓) 时三个箭头加粗。
  // 即: 上轨向上(u>0) 且 下轨向下(l<0) 且 中轨非持平(m!=0) —— 布林张口/多头排列。
  var hot = (u>0 && l<0 && m!==0 && m!=null);
  return fkDayArrow(u,hot)+fkDayArrow(m,hot)+fkDayArrow(l,hot);
}
function fkRenderRow(item,idx,side,oneTime,oneSig){
  var side=side||item.side||'long';
  var sym=item.symbol;
  var change=item.change, changePct=item.change_pct;
  // [2026-11-19 用户需求] 涨跌着色按实际涨跌正负(涨红跌绿), 不再按多空: 多头跌标绿, 空头涨标红。
  var _chg = (changePct!=null&&!isNaN(changePct))?changePct:((change!=null&&!isNaN(change))?change:null);
  var chgCls = (_chg==null)?'':(_chg>0?'up':(_chg<0?'down':''));
  var changeHtml='—', pctHtml='—';
  if(change!=null && !isNaN(change)){
    var s=change>0?'+':'';
    changeHtml=s+Number(change).toFixed(2);
  }
  if(changePct!=null && !isNaN(changePct)){
    var s=changePct>0?'+':'';
    pctHtml=s+Number(changePct).toFixed(2)+'%';
  }
  // 2026-09-24 15:28 用户裁定: 一条信号一行(单个 tag); 「方向」列删除(多空本就分两个面板)
  var sg=oneSig||{};
  var ss=sg.side==='short'?'short':(sg.side==='both'?'both':'long');
  var tag;
  if(item.edge){
    // [2026-10-21] 幻影信号(未闭合 bar 上成立): 换醒目色 + 明确标注, 让用户自己判断
    // [2026-10-22] 收盘状态三态: pending(成型中, 紫标); confirmed(收盘被真叉确认, 紫标);
    //   unconfirmed(收盘无真叉=盘中闪过交叉的虚惊) —— 已在 fkMergeEdge 处过滤, 不展示;
    //   此分支保留为防御(极端情况下若 edge_status 直达此处, 仍按虚惊灰标呈现, 不报错)。
    var st=item.edge_status||'pending';
    var lbl, tip2, cls2;
    if(st==='unconfirmed'){
      lbl=(ss==='short')?'虚惊·死叉':'虚惊·金叉';
      tip2='盘中曾闪过交叉, 但该K线收盘未确认, 属虚惊(已过滤不展示)';
      cls2='edge-unconfirmed';
    } else {
      lbl=(ss==='short')?'幻影死叉':'幻影金叉';
      tip2='该信号所在K线尚未收盘/或收盘已被正式信号确认, 数值以正式信号为准';
      cls2='edge';
    }
    tag='<span class="fk-scan-tag '+cls2+' '+ss+'" title="'+tip2+'">'+lbl+'</span>';
  } else {
    var _lbl=fkHtml(sg.name||sg.type||sg.rule_name||sg.signal_type||'');
    // [2026-11-18] KDJ 幻影叉: 判定侧 sig.phantom=true 时标签前加"幻"字 + 琥珀虚线框,
    //   与正常 KDJ 叉(实线红/绿)、MACD 幻影叉(紫色虚线)三者一眼可分。只影响展示,
    //   不改排序/去重键, phantom_reasons(逆势叉/粘合叉)放 title 供悬停查看。
    if(sg.phantom){
      var _pr=(sg.phantom_reasons||[]).join('/')||'幻影';
      tag='<span class="fk-scan-tag kdj-phantom '+ss+'" title="KDJ幻影叉('+fkHtml(_pr)+'): 逆势/粘合区间的交叉, 质量存疑, 供参考">幻'+_lbl+'</span>';
    } else {
      tag='<span class="fk-scan-tag '+ss+'">'+_lbl+'</span>';
    }
  }
  var t=oneTime||'';
  // [2026-10-30] 统一走 fkFmtTrigTime(分钟=HH:MM 去秒, 日/周/月/季=MM-DD);
  //   旧实现两坑: ①整串时间戳的分钟行把秒一并显示("11:20:00");
  //   ②零点判断 "00:00:00".replace(':','')==='0000' 只替换首个冒号恒为 false, 日线路径永远显示不出月日
  var timeHtml=t?(fkFmtTrigTime(t, item.period)||'—'):'—';
  // [2026-11-13] 幻影行在触发时间下追加「检出 HH:MM:SS」。
  //   trigger_time = K线柱起点(09:55), detected_at = 交叉真正成立并落库的时刻(09:57:03);
  //   两者差 1~2 分钟是价格走到阈值的等待, 不是结果算得慢。只加小字 + tooltip,
  //   不改列结构、不改排序键、不改去重键(仍用 trigger_time)。
  // [2026-11-26] 补齐 KDJ 幻影: MACD 幻影走独立幻影表(本就带 detected_at), KDJ 幻影走正式
  //   信号表, 后端已把 scan_time 注入 sg.detected_at。两类幻影都显示; 普通金叉/死叉不显示。
  var detHtml='', detTitle='';
  var _detAt = item.edge ? item.detected_at : (sg.phantom ? sg.detected_at : null);
  if(_detAt){
    var dm=String(_detAt).match(/(\d{1,2}):(\d{2}):(\d{2})/);
    if(dm){
      var ds=('0'+dm[1]).slice(-2)+':'+dm[2]+':'+dm[3];
      detHtml='<div style="font-size:10px;line-height:1.1;color:var(--muted);white-space:nowrap;margin-top:2px">检出 '+ds+'</div>';
      detTitle='触发时间K线柱起点 '+fkHtml(timeHtml)+'，实际检出 '+fkHtml(ds)+'；差值是价格走到交叉阈值的等待，不是计算延迟';
    }
  }
  // [2026-10-12] 合约列: 平时只显示名称/主连码; 悬停浮现代码提示层(交易所码可复制/主连码), 移开消失
  var shortCode=fkShortCode(item.real_symbol||'');
  var cellAttr=shortCode?(' data-code="'+fkHtml(shortCode)+'" data-main="'+fkHtml(sym)+'"'):'';
  // [2026-11-16] 多空标注星号: 信号方向 ss(long=金叉/short=死叉) 与用户标注同向才显示。
  //   sigState 用信号自身的交叉语义(sg.type/name 含 golden/金叉 -> golden; death/死叉 -> death),
  //   而非面板 side —— 面板 long/short 是聚合分组, 单行信号 direction 以 sg 为准。
  var _sigState=(typeof fkCrossSigState==='function')?fkCrossSigState(sg):'';
  if(!_sigState) _sigState=(ss==='short')?'death':(ss==='long'?'golden':'');
  var _vmStar=fkViewMarkHtml(item.real_symbol||sym, _sigState);
  var _vmRowCls=fkViewMarkRowCls(item.real_symbol||sym, _sigState);
  var _vmWarn=fkViewMarkWarnHtml(item.real_symbol||sym, _sigState);
  var _vmConflict=(typeof fkViewMarkConflict==='function'&&fkViewMarkConflict(item.real_symbol||sym,_sigState))?'fk-vm-conflict':'';
  var _rowCls=[item.edge?'fk-edge-row':'', _vmRowCls, _vmConflict].filter(Boolean).join(' ');
  return '<tr'+(_rowCls?' class="'+_rowCls+'"':'')+'>'+
    '<td class="col-num">'+idx+'</td>'+
    '<td class="col-period">'+FK_PERIOD_LABELS[item.period||'day']+'</td>'+
    '<td class="col-sym"'+cellAttr+' onclick="fkOpenSym(\''+encodeURIComponent(sym)+'\',\''+(item.period||'day')+'\')">'+_vmWarn+_vmStar+fkHtml(item.display_name||item.real_symbol||sym)+'<span class="sub">'+(fkSubLabel(item.real_symbol) || fkHtml(sym))+'</span></td>'+
    // [2026-11-05] IVP 已由 fkSubLabel() 追加在合约列 sub(天数后面), 不再单开一列
    '<td class="col-time"'+(detTitle?' title="'+detTitle+'"':'')+'>'+timeHtml+detHtml+'</td>'+
    // [2026-10-27] 最新价+涨跌幅合并一列腾宽度(用户裁定): 价在上, 涨跌%(点数)在下
    // [2026-11-19 方案A] 最新价/涨跌改实时口径: live_price(后端实时 last)优先, 回落 bar 末根 close
    '<td class="col-price"><div>'+(item.live_price!=null?Number(item.live_price).toFixed(2):(item.close!=null?Number(item.close).toFixed(2):'—'))+'</div>'
      +'<div class="'+chgCls+'" style="font-size:11px;white-space:nowrap">'+pctHtml+'('+changeHtml+')</div></td>'+
    '<td class="col-ma">'+fkMaTags(item.live_price!=null?item.live_price:item.close, item.ma60, item.ma20)+'</td>'+
    '<td class="col-dma">'+fkDayMaCell(item)+'</td>'+
    '<td class="col-boll">'+fkDayBollCell(item)+'</td>'+
    '<td class="col-signals">'+tag+'</td>'+
    '<td class="col-colset"></td>'+
    '</tr>';
}
function fkCheckAlertsItem(item,side,period,armOnly){
  if(!fkPeriodVisible(period)) return;   // [2026-09-28] 未勾选周期: 不推送/不响铃(后端仍全量抓取)
  // [2026-11-25] 闭市静默: 服务重启/数据抖动仍会产生新 key, 收盘后不该响。
  //   true = 只登记去重基线(不响铃/不弹通知), 保证开市首拍不因基线陈旧误报。
  var _closed = !!(FK_SCAN.auto && FK_SCAN.auto.trading_now===false);
  var _silent = !!armOnly || _closed;
  (item.signals||[]).forEach(function(sig){
    if(side!=='both' && sig.side && sig.side!==side)return;
    // 用触发时间(或 idx 兜底)作为去重键: idx 会随 K 线窗口滚动而变, trigger_time 稳定
    var key=period+'|'+item.symbol+'|'+sig.type+'|'+(sig.trigger_time||sig.idx||'');
    if(FK_SCAN.lastAlerts[key]) return;
    FK_SCAN.lastAlerts[key]=Date.now();
    if(_silent) return;                   // 基线照记, 但不响铃/不弹通知
    fkScanAlert(item,sig,side,period);
  });
  var now=Date.now();
  for(var k in FK_SCAN.lastAlerts){ if(now-FK_SCAN.lastAlerts[k]>3600000) delete FK_SCAN.lastAlerts[k]; }
}
function fkScanAlert(item,sig,side,period){
  var c=side==='short'?'#19c37d':'#ef4444';
  var pl=FK_PERIOD_LABELS[period]||period||'';
  var rec={
    ts:Date.now(),
    symbol:item.symbol||'',
    realSymbol:item.real_symbol||'',
    display:item.display_name||item.real_symbol||item.symbol||'',
    period:period||'', periodLabel:pl,
    side:side||'', sigName:sig.name||'', desc:sig.desc||'',
    trigger:sig.trigger_time||'', value:(sig.value!=null?sig.value:null)
  };
  fkNotifyPush(rec);

  // 预警不再以独立 toast 框弹出(避免左上角堆叠挡住图表), 统一折叠进通知中心徽标:
  // 徽标默认收起只显示 "N 条信号通知", 点击展开列表; 声音提示保留。
  fkScanPlaySound();
  // [2026-11-25] 同向标注信号额外「滴滴滴」: 看多遇金叉/看空遇死叉(即有★、非标黄矛盾行)。
  //   去重沿用 fkCheckAlertsItem 的 lastAlerts(周期|合约|类型|触发时间), 同一根K线只响一次。
  try{
    var _st=(typeof fkCrossSigState==='function')?fkCrossSigState(sig):'';
    if(_st && typeof fkViewMarkSide==='function' &&
       fkViewMarkSide(item.real_symbol||item.symbol, _st)){
      fkScanPlayMarkSound();
    }
  }catch(e){}
}

/* ===== 通知中心: 折叠存储 + 按时段分组展开 + 点击跳转K线 ===== */
function fkNotifyPush(rec){
  if(!FK_SCAN.alerts) FK_SCAN.alerts=[];
  FK_SCAN.alerts.unshift(rec);                       // 最新在前
  if(FK_SCAN.alerts.length>(FK_SCAN.notifyCap||200)) FK_SCAN.alerts.length=FK_SCAN.notifyCap;
  fkNotifyRender();
}
function fkNotifyBucket(ts){
  var d=new Date(ts);
  var hh=('0'+d.getHours()).slice(-2), mm=('0'+d.getMinutes()).slice(-2);
  return hh+':'+mm;                                  // 按"分钟"作为时段分组
}
function fkNotifyRender(){
  var nc=document.getElementById('fkNotifyCenter');
  var cnt=document.getElementById('fkNotifyCount');
  var list=document.getElementById('fkNotifyList');
  var rs=document.getElementById('fkNotifyRestore');
  var rsn=document.getElementById('fkNotifyRestoreN');
  if(!nc||!cnt||!list) return;
  // [2026-09-28] 通知中心同样按勾选周期过滤(未勾选周期不进徽标计数/列表)
  var arr=(FK_SCAN.alerts||[]).filter(function(a){return fkPeriodVisible(a.period);});
  cnt.textContent=String(arr.length);
  // [2026-11-16] 用户手动关闭后: 徽标隐藏, 改在左上角显示极小铃铛(带累积条数), 点击可恢复。
  if(FK_SCAN.notifyDismissed){
    nc.style.display='none';
    list.style.display='none';
    if(rsn) rsn.textContent=String(arr.length);
    if(rs) rs.style.display=arr.length?'flex':'none';
    return;
  }
  if(rs) rs.style.display='none';
  nc.style.display=arr.length?'flex':'none';
  if(!arr.length){ list.style.display='none'; FK_SCAN.notifyOpen=false; return; }
  if(!FK_SCAN.notifyOpen){ list.style.display='none'; return; }

  // 按时段(分钟)分组
  var groups=[], map={};
  for(var i=0;i<arr.length;i++){
    var b=fkNotifyBucket(arr[i].ts);
    if(!map[b]){ map[b]=[]; groups.push(b); }
    map[b].push(arr[i]);
  }
  var h='';
  for(var g=0;g<groups.length;g++){
    var bk=groups[g], items=map[bk];
    h+='<div class="fk-notify-group-title"><span>时段 '+bk+'</span><span>'+items.length+' 条</span></div>';
    for(var j=0;j<items.length;j++){
      var it=items[j];
      var cls=(it.side==='short')?'short':'long';
      var dir=(it.side==='short')?'空':'多';
      h+='<div class="fk-notify-item '+cls+'" data-sym="'+fkHtml(it.symbol||it.realSymbol)+'" data-p="'+fkHtml(it.period)+'" onclick="fkGotoSymbol(this.getAttribute(\'data-sym\'),this.getAttribute(\'data-p\'))">'
        +'<div class="fk-ni-head"><span class="fk-ni-name">'+dir+' '+fkHtml(it.sigName)+'</span>'
        +'<span style="color:var(--muted)">'+(it.periodLabel?fkHtml(it.periodLabel)+' · ':'')+fkHtml(it.display)+'</span></div>'
        +'<div class="fk-ni-desc">'+fkFmtTrigTime(it.trigger, it.period)+'</div>'
        +'</div>';
    }
  }
  h+='<div class="fk-notify-foot"><button onclick="fkNotifyClear(event)">清空全部</button>'
    +'<button onclick="fkNotifyToggle(event)">收起</button></div>';
  list.innerHTML=h;
  list.style.display='block';
}
function fkNotifyToggle(e){
  if(e){ e.stopPropagation(); }
  FK_SCAN.notifyOpen=!FK_SCAN.notifyOpen;
  var ar=document.getElementById('fkNotifyArrow');
  if(ar) ar.innerHTML=FK_SCAN.notifyOpen?'&#9652;':'&#9662;';
  fkNotifyRender();
}
// [2026-11-16] 手动关闭通知徽标: 会话内记忆, 左上角留小铃铛恢复入口
function fkNotifyDismiss(e){
  if(e){ e.stopPropagation(); }
  FK_SCAN.notifyDismissed=true;
  FK_SCAN.notifyOpen=false;
  try{ sessionStorage.setItem('fkNotifyDismissed','1'); }catch(err){}
  fkNotifyRender();
}
function fkNotifyRestore(e){
  if(e){ e.stopPropagation(); }
  FK_SCAN.notifyDismissed=false;
  try{ sessionStorage.setItem('fkNotifyDismissed','0'); }catch(err){}
  fkNotifyRender();
}
function fkNotifyClose(){
  FK_SCAN.notifyOpen=false;
  var ar=document.getElementById('fkNotifyArrow');
  if(ar) ar.innerHTML='&#9662;';
  var list=document.getElementById('fkNotifyList');
  if(list) list.style.display='none';
}
function fkNotifyClear(e){
  if(e){ e.stopPropagation(); }
  FK_SCAN.alerts=[];
  fkNotifyClose();
  fkNotifyRender();
}
// 合约名点击: 独立监控页有 fkMonPopup 则弹K线窗, 详情/列表页保持整页跳转
function fkOpenSym(sym,period){
  if(typeof fkMonPopup==='function'){ try{ fkMonPopup(sym,period); }catch(err){} return; }
  var u='?symbol='+encodeURIComponent(sym);
  if(period) u+='&period='+encodeURIComponent(period);
  location.href=u;
}
// 跳转到该合约对应周期的K线: 详情页站内异步切换(保留监控运行), 列表页整页跳转
function fkGotoSymbol(symbol,period){
  if(!symbol) return;
  try{
    if(typeof FK_SYMBOL!=='undefined' && typeof fkLoad==='function'){
      FK_SYMBOL=symbol;
      if(period) FK_PERIOD=period;
      FK_EARLIEST=false; FK_EARLIEST_DT=null; FK_LOADED_COUNT=0; FK_ZOOM={start:0,end:100};
      fkLoad(FK_PERIOD);
      var t=document.querySelector('.page-title');
      if(t) t.innerHTML=fkHtml(symbol)+' <span style="font-size:13px;color:var(--muted)">'+fkHtml(symbol)+'</span>';
      fkNotifyClose();
      return;
    }
  }catch(err){}
  var u='?symbol='+encodeURIComponent(symbol);
  if(period) u+='&period='+encodeURIComponent(period);
  location.href=u;
}
// 点击通知中心以外的区域时收起列表
document.addEventListener('click',function(e){
  var nc=document.getElementById('fkNotifyCenter');
  if(!nc||!FK_SCAN.notifyOpen) return;
  if(nc.contains(e.target)) return;
  fkNotifyClose();
});
function fkScanPlaySound(){
  try{
    if(!FK_SCAN.audioCtx)FK_SCAN.audioCtx=new (window.AudioContext||window.webkitAudioContext)();
    var ctx=FK_SCAN.audioCtx, osc=ctx.createOscillator(), gain=ctx.createGain();
    osc.type='sine'; osc.frequency.setValueAtTime(880,ctx.currentTime);
    osc.frequency.exponentialRampToValueAtTime(440,ctx.currentTime+0.15);
    gain.gain.setValueAtTime(0.3,ctx.currentTime); gain.gain.exponentialRampToValueAtTime(0.01,ctx.currentTime+0.25);
    osc.connect(gain); gain.connect(ctx.destination); osc.start(); osc.stop(ctx.currentTime+0.25);
  }catch(e){}
}
// [2026-11-25] 同向标注信号专属「滴滴滴」三连音: 看多遇金叉/看空遇死叉时叠加,
//   区别于普通信号的单声滑音; 标黄的矛盾行(fkViewMarkConflict)不触发。
function fkScanPlayMarkSound(){
  try{
    if(!FK_SCAN.audioCtx)FK_SCAN.audioCtx=new (window.AudioContext||window.webkitAudioContext)();
    var ctx=FK_SCAN.audioCtx, t0=ctx.currentTime;
    for(var i=0;i<3;i++){
      var osc=ctx.createOscillator(), gain=ctx.createGain(), s=t0+i*0.18;
      osc.type='square'; osc.frequency.setValueAtTime(1320,s);
      gain.gain.setValueAtTime(0.0001,s);
      gain.gain.exponentialRampToValueAtTime(0.16,s+0.015);
      gain.gain.exponentialRampToValueAtTime(0.0001,s+0.12);
      osc.connect(gain); gain.connect(ctx.destination); osc.start(s); osc.stop(s+0.13);
    }
  }catch(e){}
}
function fkRefreshTemplateList(){
  fetch(fkApiBase()+'api/scan/templates').then(function(r){return r.json();}).then(function(d){
    if(!d.ok) return;
    FK_SCAN.userTemplates = d.user_templates||[];
    var box=document.getElementById('fkTplChips');
    if(!box) return;
    // 首次进入默认全选(若用户已手动调整过则保留)
    if(!FK_SCAN.selectedTemplateIds || !FK_SCAN.selectedTemplateIds.length){
      FK_SCAN.selectedTemplateIds = FK_SCAN.userTemplates.map(function(t){return t.id;});
    }
    var html='';
    (FK_SCAN.userTemplates||[]).forEach(function(t){
      var on=(FK_SCAN.selectedTemplateIds.indexOf(t.id)>=0)?' active':'';
      html+='<span class="fk-tpl-chip'+on+'" data-id="'+t.id+'" onclick="fkOnTemplateChange('+t.id+')" title="点击切换是否纳入监控(默认全选)">'+fkHtml(t.name)+'</span>';
    });
    if(!html) html='<span class="fk-tpl-hint">暂无模板，点右上「⚙ 设置」新建</span>';
    box.innerHTML=html;
  }).catch(function(e){});
}
function fkOnTemplateChange(tid){
  // 多选切换: 点击在「纳入 / 剔除」间切换(2026-09-23 用户诉求: 模版默认全选、可手动增减)
  tid=parseInt(tid);
  var i=FK_SCAN.selectedTemplateIds.indexOf(tid);
  if(i>=0) FK_SCAN.selectedTemplateIds.splice(i,1);
  else FK_SCAN.selectedTemplateIds.push(tid);
  var box=document.getElementById('fkTplChips');
  if(box){
    box.querySelectorAll('.fk-tpl-chip').forEach(function(c){
      var id=parseInt(c.getAttribute('data-id'));
      c.classList.toggle('active', FK_SCAN.selectedTemplateIds.indexOf(id)>=0);
    });
  }
  var sel=FK_SCAN.userTemplates.filter(function(t){return FK_SCAN.selectedTemplateIds.indexOf(t.id)>=0;});
  fkApplySelectedTemplates(sel);
}
function _fkRuleKey(r,prefix){
  // 有 id 的规则按 id 归并(同 id 模板覆盖默认); 无 id 的自定义规则各自独立(加前缀防撞)
  if(r && r.id!=null) return String(r.id);
  return prefix+'|name|'+(r&&r.name!=null?r.name:(''+Math.random()));
}
function fkApplySelectedTemplates(templates){
  // 条件并集(2026-09-23 用户诉求: 勾选的条件全抓取):
  //   默认规则 + 可选预设 打底; 所选模板中 enabled(勾选)的规则按 id 覆盖(模板参数优先);
  //   模板里未勾选(enabled=false)的规则【不纳入】。
  var ruleMap={};
  (FK_SCAN.defaultRules||[]).forEach(function(r){ ruleMap[_fkRuleKey(r,'d')]=JSON.parse(JSON.stringify(r)); });
  (FK_SCAN.optionalRules||[]).forEach(function(r){ var k=_fkRuleKey(r,'o'); if(!(k in ruleMap)) ruleMap[k]=JSON.parse(JSON.stringify(r)); });
  (templates||[]).forEach(function(t){
    (t.rules||[]).forEach(function(r){
      if(r.enabled===false) return;            // 模板没勾选 -> 不抓取
      ruleMap[_fkRuleKey(r,'t')]=JSON.parse(JSON.stringify(r));
    });
  });
  FK_SCAN.rules=Object.keys(ruleMap).map(function(k){return ruleMap[k];});
  // 品种并集: 任一所选模板 products 为空(未勾品种) -> 全市场([])
  var anyEmpty=false, ps={};
  (templates||[]).forEach(function(t){
    var arr=t.products||[];
    if(!arr.length) anyEmpty=true;
    arr.forEach(function(p){ ps[p]=true; });
  });
  FK_SCAN.activeProducts = anyEmpty? [] : Object.keys(ps);
  fkRenderScanRules();
  var ph=document.getElementById('fkScanStatus');
  if(ph) ph.textContent='已套用模板('+(templates||[]).length+' 个, 默认全选): 条件 '+FK_SCAN.rules.length+' 项 · 品种 '+(FK_SCAN.activeProducts.length?FK_SCAN.activeProducts.length+' 只':'全市场');
}
// (已移除旧的 fkApplyTemplate / fkOnTemplateChange 单选逻辑; 改为 fkApplySelectedTemplates 多选并集)
function fkSaveTemplate(){
  var name=prompt('请输入模板名称（重复名称会新建）:');
  if(!name) return;
  var periods=fkSelectedPeriods();
  var rules=fkCollectRules();
  var products=FK_SCAN.activeProducts||[];
  var body='name='+encodeURIComponent(name)+'&periods='+encodeURIComponent(periods.join(','))+'&rules='+encodeURIComponent(JSON.stringify(rules));
  if(products.length) body+='&products='+encodeURIComponent(products.join(','));
  fetch(fkApiBase()+'api/scan/template/save',{
    method:'POST',
    headers:{'Content-Type':'application/x-www-form-urlencoded'},
    body:body
  }).then(function(r){return r.json();}).then(function(d){
    if(!d.ok){ document.getElementById('fkScanStatus').textContent='保存失败:'+(d.error||''); return; }
    fkRefreshTemplateList();
    document.getElementById('fkScanStatus').textContent='已保存模板: '+fkHtml(d.name||name);
  }).catch(function(e){ document.getElementById('fkScanStatus').textContent='保存异常:'+e; });
}
function fkDeleteTemplate(){
  var sel=document.getElementById('fkScanTemplate');
  var tid=sel.value;
  if(!tid){ alert('请先选择一个模板'); return; }
  if(!confirm('确定删除该模板吗？')) return;
  fetch(fkApiBase()+'api/scan/template/delete/'+encodeURIComponent(tid),{method:'POST'}).then(function(r){return r.json();}).then(function(d){
    if(!d.ok){ document.getElementById('fkScanStatus').textContent='删除失败:'+(d.error||''); return; }
    sel.value='';
    fkRefreshTemplateList();
    document.getElementById('fkScanStatus').textContent='已删除模板';
  }).catch(function(e){ document.getElementById('fkScanStatus').textContent='删除异常:'+e; });
}
function fkToggleSched(){ var b=document.getElementById('fkSchedBody'); b.style.display=(b.style.display==='none')?'block':'none'; if(b.style.display==='block') fkLoadSched(); }
function fkLoadSched(){
  fetch(fkApiBase()+'api/scan/schedule/list').then(function(r){return r.json();}).then(function(d){
    if(!d.ok) return;
    document.getElementById('fkSchedNow').textContent='当前北京时间: '+(d.now||'')+(d.now?'（自动按窗口启停监控）':'');
    var tplSel=document.getElementById('fkSchedTpl');
    if(tplSel && tplSel.options.length<=1){
      fetch(fkApiBase()+'api/scan/templates').then(function(r){return r.json();}).then(function(td){
        (td.user_templates||[]).forEach(function(t){ var o=document.createElement('option'); o.value=t.id; o.textContent=t.name; tplSel.appendChild(o); });
      }).catch(function(e){});
    }
    var list=document.getElementById('fkSchedList');
    var html='';
    (d.schedules||[]).forEach(function(s){
      var cls=s.running?'on':'off';
      var days=fkDaysText(s.days_bit);
      html+='<div class="fk-sched-row '+cls+'"><div><div class="fk-sched-name">'+fkHtml(s.name)+(s.running?' <span style="color:#19c37d">●运行中</span>':'')+'</div>'+
        '<div class="fk-sched-meta">模板:'+(s.template_name||'默认')+' | '+s.start_hm+'–'+s.end_hm+' | 周'+days+'</div></div>'+
        '<button onclick="fkToggleSchedItem('+s.id+','+(s.enabled?0:1)+')">'+(s.enabled?'停':'启')+'</button>'+
        '<button onclick="fkDelSched('+s.id+')">删</button></div>';
    });
    if(!(d.schedules||[]).length) html='<div class="fk-sched-meta">暂无定时任务，点上方「+ 新增定时任务」</div>';
    list.innerHTML=html;
    document.getElementById('fkSchedCount').textContent=(d.schedules||[]).length?('('+(d.schedules||[]).length+')'):'';
  }).catch(function(e){});
}
function fkDaysText(bit){
  var names=['一','二','三','四','五','六','日']; var arr=[];
  for(var i=0;i<7;i++){ if(bit & (1<<i)) arr.push(names[i]); }
  return arr.join('');
}
function fkShowSchedForm(){ document.getElementById('fkSchedForm').style.display='flex'; }
function fkHideSchedForm(){ document.getElementById('fkSchedForm').style.display='none'; }
function fkSaveSched(){
  var name=document.getElementById('fkSchedName').value.trim();
  if(!name){ alert('请填写任务名称'); return; }
  var tpl=document.getElementById('fkSchedTpl').value;
  var start=document.getElementById('fkSchedStart').value;
  var end=document.getElementById('fkSchedEnd').value;
  if(!start||!end){ alert('请选择起止时间'); return; }
  var days=[]; document.querySelectorAll('.fk-sched-day:checked').forEach(function(c){ days.push(c.value); });
  var body='name='+encodeURIComponent(name)+'&template_id='+encodeURIComponent(tpl)+
    '&start_hm='+encodeURIComponent(start)+'&end_hm='+encodeURIComponent(end)+
    '&days='+encodeURIComponent(days.join(','))+'&enabled=1';
  fetch(fkApiBase()+'api/scan/schedule/save',{method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},body:body})
    .then(function(r){return r.json();}).then(function(d){
      if(!d.ok){ alert('保存失败:'+(d.error||'')); return; }
      fkHideSchedForm(); fkLoadSched();
    }).catch(function(e){ alert('保存异常:'+e); });
}
function fkToggleSchedItem(sid,en){
  fetch(fkApiBase()+'api/scan/schedule/toggle/'+sid+'?enabled='+en,{method:'POST'}).then(function(r){return r.json();}).then(function(d){ fkLoadSched(); }).catch(function(e){});
}
function fkDelSched(sid){
  if(!confirm('确定删除该定时任务吗？')) return;
  fetch(fkApiBase()+'api/scan/schedule/delete/'+sid,{method:'POST'}).then(function(r){return r.json();}).then(function(d){ fkLoadSched(); }).catch(function(e){});
}
fkInitScanPanel();
// 实时 tab 由后台自动监控驱动: 打开页面即轮询「当天信号」, 不需要点「开始监控」
setTimeout(function(){ fkPollToday(); }, 800);
FK_SCAN.timerToday=setInterval(fkPollToday, 3000);
// ===== 叉型查询: 本交易日【页面已加载】的金叉/死叉信号(纯本地过滤, 零 HTTP) =====
// [2026-11-10 用户裁定] 旧实现首次打开打 api/macd_state 查全历史(9 周期串行 SQL),
//   GIL 风暴下 9~15s 才有内容; 现直接读 fkPollToday() 已填充的 FK_SCAN.agg,
//   每字符 filter 毫秒级, 且随页面 3s 轮询(fkRenderAgg)自动刷新, 不再有独立定时器。
//   口径随之变为「本交易日页面已显示的金叉/死叉信号」, 不含跨日延续的历史状态。
var FK_CROSS={period:'',state:'all',rows:[]};   // period=''=全部周期(默认置空)
var FK_CROSS_TYPE='';      // 用户输入缓冲(名称/代码模糊匹配)
var FK_CROSS_OPEN=false;   // 弹窗是否已开(控制是否跟随页面轮询刷新)
// [2026-11-18 性能] 输入防抖: 每敲一个字符原本会全量重建行 + 整表 innerHTML 重写两遍,
//   中间态关键词(i/if)命中上百行时浏览器反复销毁/布局这些<tr> -> 逐字卡顿。
//   改为定时器合并: 连续输入只在停手后渲染一次(空关键词仍立即渲染), 零 HTTP。
var FK_CROSS_RENDER_TIMER=null;
function fkCrossScheduleRender(delay){
  if(FK_CROSS_RENDER_TIMER){ clearTimeout(FK_CROSS_RENDER_TIMER); FK_CROSS_RENDER_TIMER=null; }
  var ms=(delay==null?90:delay);
  if(ms<=0){ fkCrossRender(); return; }
  FK_CROSS_RENDER_TIMER=setTimeout(function(){ FK_CROSS_RENDER_TIMER=null; fkCrossRender(); }, ms);
}
function fkCrossSigState(sg){
  // 正式信号 type/rule_id 与幻影 signal_type 都是 macd_golden/macd_death; 中文名兜底
  if(!sg) return '';
  // 拼接全部候选字段再判, 避免 type 是别的分类名时短路掉含「金叉/死叉」的中文名
  var k=[sg.type,sg.signal_type,sg.rule_id,sg.name,sg.rule_name].join(' ').toLowerCase();
  if(k.indexOf('death')>=0 || k.indexOf('死叉')>=0) return 'death';
  if(k.indexOf('golden')>=0 || k.indexOf('金叉')>=0) return 'golden';
  return '';
}
function fkCrossBuildRows(){
  // FK_SCAN.agg = 页面当天信号(含幻影), 一条金叉/死叉信号一行; 同 symbol+周期+状态+时间
  // 的幻影/正式重复只留一条(正式优先), 避免弹窗里同一事件出现两遍。全程纯内存。
  var out=[], seen={};
  var _hp=fkIsHidePhantom();   // [2026-11-18] 「不看幻影」: 弹窗结果同样过滤两类幻影
  var agg=(typeof FK_SCAN!=='undefined' && FK_SCAN.agg)?FK_SCAN.agg:{};
  ['long','short'].forEach(function(side){
    (agg[side]||[]).forEach(function(it){
      if(_hp && !fkItemHasVisibleSig(it)) return;   // MACD 幻影行/纯幻影行整行跳过
      (it.signals||[]).forEach(function(sg){
        if(_hp && sg.phantom) return;               // KDJ 幻影叉逐条跳过
        var st=fkCrossSigState(sg);
        if(!st) return;
        var tt=sg.trigger_time||sg.bar_time||'';
        var key=[it.symbol||'',it.period||'',st,tt].join('|');
        // [2026-11-18 用户需求] 附加"页面上显示的合约码": 合约列 sub 的临期合约(如 t2612)
        //   与合约短码。仅来自页面本地函数, 零 HTTP; 供下方模糊查询按"页面有的数据"命中。
        var near=(typeof fkNearContractPlain==='function')?fkNearContractPlain(it.real_symbol||it.symbol||''):'';
        var row={state:st, symbol:it.symbol||'', display_name:it.display_name||it.symbol||'',
                 near:near,
                 period:it.period||'', trigger_time:tt,
                 // [2026-11-19 方案A] 显示价实时口径优先(live_price), 回落 bar close/信号 close
                 close:(it.live_price!=null?it.live_price:(it.close!=null?it.close:sg.close)),
                 change_pct:(it.change_pct!=null?it.change_pct:sg.change_pct),
                 edge:!!it.edge};
        var old=seen[key];
        if(old==null){ seen[key]=out.length; out.push(row); }
        else if(!row.edge && out[old].edge){ out[old]=row; }   // 正式信号覆盖幻影
      });
    });
  });
  FK_CROSS.rows=out;
  return out;
}
function fkCrossOpen(){
  var m=document.getElementById('fkCrossModal'); if(!m) return;
  var first=!FK_CROSS_OPEN;   // [2026-11-18 性能] 只有真正首次打开才全量重建行;
  m.classList.add('on');      //   逐字输入时弹窗已开, 集群化跳过重建(数据由 3s 轮询刷新)
  FK_CROSS_OPEN=true;
  if(first) fkCrossBuildRows();
  fkCrossScheduleRender(0);   // 首次打开立刻渲染, 不防抖
}
function fkCrossClose(){
  var m=document.getElementById('fkCrossModal'); if(m) m.classList.remove('on');
  if(FK_CROSS_RENDER_TIMER){ clearTimeout(FK_CROSS_RENDER_TIMER); FK_CROSS_RENDER_TIMER=null; } // 取消未落地的防抖渲染
  FK_CROSS_OPEN=false;
  FK_CROSS_TYPE='';
  FK_CROSS.period='';       // 2026-11-04: 关闭即重置周期, 下次进来默认置空(全部周期)
  var psel=document.getElementById('fkCrossPeriod'); if(psel) psel.value='';
  var inp=document.getElementById('fkCrossSearch'); if(inp){ inp.value=''; if(inp.blur) inp.blur(); }
  var kw=document.getElementById('fkCrossKw'); if(kw){ kw.textContent='输入以模糊查询…'; kw.className='fk-cross-kw empty'; }
  fkCrossRender();
}
function fkCrossSetState(st){
  FK_CROSS.state=st;
  var map={all:'fkCrossTabAll',golden:'fkCrossTabGolden',death:'fkCrossTabDeath'};
  for(var k in map){ var b=document.getElementById(map[k]); if(b) b.className=(k===st)?'on':''; }
  fkCrossRender();
}
function fkCrossOnPeriod(){
  var sel=document.getElementById('fkCrossPeriod');
  FK_CROSS.period=(sel?sel.value:'')||'';
  fkCrossBuildRows();      // 本地重建, 无网络
  fkCrossRender();
}
function fkCrossEmpty(msg){
  var b=document.getElementById('fkCrossBody'); if(b) b.innerHTML='<div class="fk-cross-empty">'+fkHtml(msg)+'</div>';
}
function fkCrossSyncType(){           // 回填隐藏输入框 + 更新关键词展示 + 防抖重渲染
  var inp=document.getElementById('fkCrossSearch'); if(inp) inp.value=FK_CROSS_TYPE;
  var kw=document.getElementById('fkCrossKw');
  if(kw){
    if(FK_CROSS_TYPE){ kw.textContent='搜索「'+FK_CROSS_TYPE+'」'; kw.className='fk-cross-kw'; }
    else { kw.textContent='输入以模糊查询…'; kw.className='fk-cross-kw empty'; }
  }
  fkCrossScheduleRender(90);          // [2026-11-18 性能] 逐字输入合并为停手后一次渲染
}
function fkCrossOnInput(){            // 隐藏输入框 input 事件(中文 IME 提交走这里)
  var inp=document.getElementById('fkCrossSearch');
  FK_CROSS_TYPE=(inp?inp.value:'')||'';
  fkCrossSyncType();
}
function fkCrossRender(){
  var st=FK_CROSS.state, pd=FK_CROSS.period;
  // [2026-11-04] 模糊查询: 按 名称/代码 过滤; [2026-11-10] 数据源改为页面本地
  //   FK_SCAN.agg 构建出的 FK_CROSS.rows(本交易日金叉/死叉信号), 周期下拉直接本地过滤。
  //   [2026-11-18 用户裁定] 改为"只按页面上显示的数据查": 除名称/主连码外, 把合约列 sub
  //   显示的临期合约码(如 t2612 / T2612)也纳入 hay —— 用户看到页面上写着 t2612, 输入
  //   就应查到该行, 不再局限主连码。纯内存匹配, 零 HTTP。
  //   搜不到 -> 说明本交易日页面信号里没有该代码, 明确提示, 不捞出无关品种。
  var kw=FK_CROSS_TYPE.trim().toLowerCase();
  var list=FK_CROSS.rows.filter(function(r){
    if(st!=='all' && r.state!==st) return false;
    if(pd && r.period!==pd) return false;
    if(kw){
      var hay=((r.display_name||'')+' '+(r.symbol||'')+' '+(r.code||'')+' '+(r.near||'')).toLowerCase();
      if(hay.indexOf(kw)<0) return false;
    }
    return true;
  });
  var cnt=document.getElementById('fkCrossCount');
  if(cnt) cnt.textContent=list.length+' 条信号'+(kw?(' (匹配「'+kw+'」)'):'');
  if(!list.length){
    if(kw) fkCrossEmpty('本交易日页面信号中未找到「'+kw+'」匹配的金叉/死叉');
    else if(pd) fkCrossEmpty('本交易日该周期页面暂无金叉/死叉信号');
    else fkCrossEmpty('本交易日页面暂无金叉/死叉信号');
    return;
  }
  // [2026-11-18 用户裁定] 查询面板只保留到「现价」: 删掉其后的 涨跌幅 / 隐波 两列,
  //   窄下来后一版即可显示全部数据。类型/品种/代码(含临期合约显示码)/周期/触发时间/现价 全保留。
  var h='<table><thead><tr><th>类型</th><th>品种</th><th>代码</th><th>周期</th><th>触发时间</th><th>现价</th></tr></thead><tbody>';
  list.forEach(function(r){
    var cls=r.state==='golden'?'golden':'death';
    var txt=r.state==='golden'?'金叉':'死叉';
    var _vmCls=fkViewMarkRowCls(r.symbol, r.state);
    var _vmConflict=(typeof fkViewMarkConflict==='function'&&fkViewMarkConflict(r.symbol,r.state))?'fk-vm-conflict':'';
    var _vmRowCls=[_vmCls,_vmConflict].filter(Boolean).join(' ');
    h+='<tr'+(_vmRowCls?' class="'+_vmRowCls+'"':'')+' onclick="fkOpenSym(\''+encodeURIComponent(r.symbol)+'\',\''+(r.period||FK_CROSS.period)+'\')">'
      +'<td><span class="fk-cross-badge '+cls+'">'+txt+'</span></td>'
      +'<td>'+fkViewMarkWarnHtml(r.symbol, r.state)+fkViewMarkHtml(r.symbol, r.state)+fkHtml(r.display_name||r.symbol)+'</td>'
      +'<td style="color:var(--muted)">'+fkHtml(r.symbol)
        +(r.near?('<div style="font-size:10.5px;color:var(--accent)">'+fkHtml(r.near)+'</div>'):'')+'</td>'
      +'<td style="color:var(--muted)">'+fkHtml(r.period||'—')+'</td>'
      +'<td>'+fkHtml(fkFmtTrigTime(r.trigger_time, r.period)||'—')+'</td>'
      +'<td>'+(r.close==null?'—':r.close)+'</td></tr>';
  });
  h+='</tbody></table>';
  var b=document.getElementById('fkCrossBody'); if(b) b.innerHTML=h;
}
// [2026-11-04] 全局"输入即搜": 页面任意位置敲字符/数字 -> 右下角浮窗 + 回填 + 模糊查询(后端已限监控池)。
document.addEventListener('keydown', function(e){
  if(e.key==='Escape'){ fkCrossClose(); return; }                 // 退出优先(不受输入框焦点影响)
  var ae=document.activeElement;
  if(ae && (ae.tagName==='INPUT'||ae.tagName==='TEXTAREA'||ae.tagName==='SELECT')) return; // 尊重真实输入控件
  if(e.metaKey||e.ctrlKey||e.altKey) return;
  var inp=document.getElementById('fkCrossSearch');
  if(e.key && (e.key.length===1 || e.key==='Process')){
    if(inp) inp.focus({preventScroll:true});                     // 承接后续中文 IME 提交
    if(e.key.length===1 && e.key!==' '){                          // 可打印单字符(排除空格, 避免误触)
      FK_CROSS_TYPE += e.key;
      fkCrossOpen();
      fkCrossSyncType();
      e.preventDefault();
    }
  }
});
</script>
'''




def _no_cache_page(html):
    """[2026-11-16] 页面禁缓存: 标注/监控脚本迭代后刷新即拿新版, 避免旧脚本缓存导致功能异常。"""
    resp = make_response(html)
    resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    resp.headers["Pragma"] = "no-cache"
    resp.headers["Expires"] = "0"
    return resp


def scan_monitor_page():
    """全市场信号监控 - 独立整页：搬运期货K线页内悬浮监控面板，浮层改整页。"""
    root_css = ":root{--bg:#0b1120;--surface:#111827;--surface2:#1b2538;--border:#1e2d4a;--text:#e6edf7;--muted:#94a3b8;--accent:#38bdf8;--accent2:#f472b6;--violet:#c084fc;--up:#ef4444;--down:#19c37d;}"
    mon_css = (
        "<style>"
        "html,body{margin:0;padding:0;height:100%;background:var(--bg);color:var(--text);"
        "font-family:-apple-system,'Microsoft YaHei',sans-serif;overflow:hidden}"
        ".fk-mon-root{display:flex;flex-direction:column;height:100vh;box-sizing:border-box}"
        ".fk-mon-frame{flex:1;min-height:0;display:flex;flex-direction:column;padding:10px 12px 12px}"
        "#fkScanFloat.fk-monitor{position:static;right:auto;bottom:auto;z-index:auto;max-width:none;min-width:0;flex:1;min-height:0;display:flex;flex-direction:column}"
        "#fkScanFloat.fk-monitor .fk-scan-panel{position:relative;left:auto;right:auto;bottom:auto;height:auto!important;flex:1;min-height:0;display:flex;flex-direction:column;border-top:none;box-shadow:none}"
        "#fkScanFloat.fk-monitor.expanded .fk-scan-panel{height:auto}"
        "#fkScanFloat.fk-monitor .fk-scan-toggle{display:none}"
        "#fkScanFloat.fk-monitor .fk-scan-resizer{display:none}"
        "#fkScanFloat.fk-monitor .fk-scan-close{display:none}"
        "#fkScanFloat.fk-monitor .fk-fs-btn{display:none}"
        "#fkMonModal{position:fixed;inset:0;background:rgba(3,8,18,.74);z-index:9999;display:none;align-items:center;justify-content:center}"
        "#fkMonModal.on{display:flex}"
        ".fk-mon-dlg{width:92vw;height:92vh;background:var(--bg);border:1px solid var(--border);border-radius:10px;overflow:hidden;position:relative;display:flex;flex-direction:column;box-shadow:0 12px 48px rgba(0,0,0,.55)}"
        ".fk-mon-dlg-bar{display:flex;align-items:center;gap:10px;padding:8px 12px;background:var(--surface);border-bottom:1px solid var(--border);flex-shrink:0;font-size:13px;color:var(--text)}"
        ".fk-mon-dlg-bar .t{font-weight:700}"
        ".fk-mon-dlg-bar .x{margin-left:auto;cursor:pointer;color:var(--muted);font-size:18px;line-height:1;padding:0 4px}"
        ".fk-mon-dlg-bar .x:hover{color:var(--text)}"
        ".fk-mon-dlg iframe{flex:1;width:100%;border:0;background:var(--bg)}"
        "</style>"
    )
    # 复用 K 线页内悬浮监控面板 HTML，注入整页类（默认展开，屏蔽浮层/收起/拖拽手柄）
    panel = _fk_scan_panel_html().replace('<div id="fkScanFloat">', '<div id="fkScanFloat" class="expanded fk-monitor">', 1)
    doc = '<!DOCTYPE html><html lang="zh"><head><meta charset="UTF-8"><title>期货监控</title>'
    doc += '<style>' + root_css + '</style>'
    doc += _FK_STYLE
    doc += mon_css
    doc += '</head><body>'
    doc += '<div class="fk-mon-root">'
    doc += '<div class="fk-mon-frame">'
    doc += panel
    doc += '</div></div>'
    doc += ('<div id="fkMonModal"><div class="fk-mon-dlg">'
            '<div class="fk-mon-dlg-bar"><span class="t" id="fkMonTitle"></span>'
            '<span style="color:var(--muted)">期货K线</span>'
            '<span class="x" onclick="fkMonClose()" title="关闭 (Esc)">\u2715</span></div>'
            '<iframe id="fkMonIfr" src="about:blank"></iframe>'
            '</div></div>')
    # 2026-10-09 需求: 监控整页右下角加悬浮按钮「期货K线」-> 跳转原主连列表/K线页(?view=list)
    # [2026-10-09 用户裁定] 开【新标签页】跳转(target=_blank), 不在当前页把监控整页顶掉。
    # 同时保留 href 真实地址(便于中键/右键新窗口打开), onclick 仅做兜底拦截。
    doc += ('<a class="fk-goto-kline" id="fkGotoKline" target="_blank" '
            'href="javascript:void(0)" '
            'onclick="return fkGotoKline();" title="新标签页打开期货K线行情页">'
            '<span class="ico">📈</span><span class="txt">期货K线</span></a>')
    doc += ('<style>'
            # [2026-10-10 用户裁定] 默认收拢贴死右边缘(半胶囊, 右侧平贴边框), 移上去展开文字, 移开收回贴边。
            # 关键: 右边缘 right:0 全程固定不动(只改 border-radius/文字宽度), 避免 hover 时元素左移导致鼠标脱离->抖动。
            '.fk-goto-kline{position:fixed;right:0;bottom:18px;z-index:9998;display:flex;'
            'align-items:center;gap:0;padding:10px;border-radius:12px 0 0 12px;'
            'background:linear-gradient(135deg,#2563eb,#38bdf8);color:#fff;text-decoration:none;'
            'font-size:13px;font-weight:700;box-shadow:0 6px 20px rgba(37,99,235,.45);'
            'border:1px solid rgba(255,255,255,.18);border-right:none;'
            'transition:border-radius .22s ease,transform .15s,box-shadow .15s}'
            '.fk-goto-kline:hover{border-radius:26px;border-right:1px solid rgba(255,255,255,.18);'
            'transform:translateY(-2px);box-shadow:0 10px 26px rgba(37,99,235,.6)}'
            '.fk-goto-kline .txt{display:inline-block;max-width:0;opacity:0;margin-left:0;'
            'overflow:hidden;white-space:nowrap;transition:max-width .25s ease,opacity .2s ease,margin-left .25s ease}'
            '.fk-goto-kline:hover .txt{max-width:120px;opacity:1;margin-left:6px}'
            '.fk-goto-kline .ico{font-size:15px;line-height:1}'
            '</style>')
    doc += ('<script>'
            'function fkScanBase(){return location.pathname.replace(/scan-monitor.*$/,"");}'
            # [2026-10-09 用户裁定] 点「期货K线」= 开【新标签页】跳主连列表页(?view=list),
            # 不再当前页跳转(原来 location.href 会把监控整页顶掉, 用户原话"应该跳转到新的界面,
            # 不是在期货K线模板这里显示")。用 target=_blank 由浏览器新标签承载。
            'function fkGotoKline(){'
            'var w=window.open(fkScanBase()+"?view=list","_blank");'
            'if(!w){ location.href=fkScanBase()+"?view=list"; }/* 弹窗被拦 -> 同页兜底 */'
            'return false;}'
            'function fkMonPopup(sym,period){'
            'var m=document.getElementById("fkMonModal");if(!m)return;'
            'var base=fkScanBase();'
            'document.getElementById("fkMonIfr").src=base+"?symbol="+encodeURIComponent(sym||"")+"&period="+encodeURIComponent(period||"day");'
            'document.getElementById("fkMonTitle").textContent=sym||"";'
            'm.className="on";}'
            'function fkMonClose(){var m=document.getElementById("fkMonModal");if(!m)return;m.className="";'
            'document.getElementById("fkMonIfr").src="about:blank";}'
            'document.addEventListener("keydown",function(e){if(e.key==="Escape")fkMonClose();});'
            '</script>')
    doc += _fk_scan_script()
    doc += '</body></html>'
    return _no_cache_page(doc)


# ==================== Flask 路由 ====================

def futures_kline_page():
    symbol = request.args.get("symbol", "").strip()
    if not symbol:
        # 2026-10-09 需求裁定: 打开期货K线默认落地【全市场信号监控整页】(原右下角"监控"
        # 按钮对应的界面); 原主连列表/K线行情退居 ?view=list, 由监控页悬浮按钮跳转进入。
        if request.args.get("view", "").strip() == "list":
            return _no_cache_page(_build_list_html())
        return scan_monitor_page()   # 内部已 _no_cache_page 包装
    # 支持 ?symbol=X&period=5m : 通知中心跳转时带上信号所属周期
    period = request.args.get("period", "").strip()
    mark_ts = request.args.get("mark_ts", "").strip()
    return _build_detail_html(symbol, period or DEFAULT_PERIOD, mark_ts)


def api_kline_data():
    symbol = request.args.get("symbol", "").strip()
    period = request.args.get("period", DEFAULT_PERIOD).strip()
    if not symbol:
        return jsonify({"ok": False, "error": "缺少 symbol 参数"}), 400
    if period not in PERIODS:
        period = DEFAULT_PERIOD
    raw_count = request.args.get("count", "").strip()
    req_count = int(raw_count) if raw_count.isdigit() else None
    if req_count is not None:
        req_count = min(req_count, MAX_KLINE_COUNT)
    raw_end = request.args.get("end_dt", "").strip()
    end_dt = None
    if raw_end.isdigit():
        try:
            ns = int(raw_end)
            end_dt = pd.to_datetime(ns, unit="ns", utc=True).tz_convert("Asia/Shanghai").tz_localize(None).to_pydatetime()
        except Exception:
            end_dt = None
    slot = _get_slot()
    if slot is None:
        return jsonify({"ok": False, "error": "未分配有效账户"}), 503
    try:
        payload = _build_kline_payload(slot, symbol, period, req_count=req_count, end_dt=end_dt)
    except Exception as e:
        payload = {"ok": False, "error": f"K线生成异常: {e}", "trace": traceback.format_exc()}
    return jsonify(payload)


def api_quotes_data():
    """期货主连列表实时行情 API。?warm=1 时等待数据到达(首次), 否则直接读缓存。"""
    slot = _get_slot()
    if slot is None:
        return jsonify({"ok": False, "error": "未分配有效账户"}), 503
    warm = request.args.get("warm", "") == "1"
    main_contracts = _get_main_contracts()
    symbols = [s for s, _, _, _ in main_contracts]
    try:
        payload = _quote_payload(symbols, slot, wait_ready=warm)
        # 注入 exchange/code 便于前端筛选
        meta = {s: {"exchange": ex, "code": pc, "name": nm} for s, ex, pc, nm in main_contracts}
        for q in payload.get("quotes", []):
            sym = q.get("symbol", "")
            if sym in meta:
                q["exchange"] = meta[sym]["exchange"]
                q["code"] = meta[sym]["code"]
                q["name"] = meta[sym]["name"]
            q.pop("error", None)
            _enrich_change(q)
        payload["quotes"] = sorted(payload.get("quotes", []), key=lambda x: (x.get("exchange", ""), x.get("name", "")))
    except Exception as e:
        payload = {"ok": False, "error": f"行情获取异常: {e}", "trace": traceback.format_exc()}
    return jsonify(payload)


def api_contracts_data():
    """某品种下的月份合约列表 API。参数: exchange, code, quotes(=1 时附带实时行情)。
    返回 [{symbol, name, contract_month, expire_date, ...实时字段}, ...]。
    月份合约是标准可订阅期货代码, 与主连同源, 实时字段完全对齐主表标题。"""
    exchange = request.args.get("exchange", "").strip()
    code = request.args.get("code", "").strip()
    if not exchange or not code:
        return jsonify({"ok": False, "error": "缺少 exchange 或 code 参数"}), 400
    try:
        contracts = _get_product_contracts(exchange, code)
        # 附带实时行情: 月份合约与主连同源, 订阅后轮询线程持续推送
        if request.args.get("quotes", "") == "1" and contracts:
            slot = _get_slot()
            if slot is not None:
                syms = [c["symbol"] for c in contracts]
                warm = request.args.get("warm", "") == "1"
                try:
                    p = _quote_payload(syms, slot, wait_ready=warm)
                    qmap = {q.get("symbol"): q for q in p.get("quotes", [])}
                    quote_fields = ("last_price", "change", "change_pct", "bid_price1",
                                    "bid_volume1", "ask_price1", "ask_volume1", "volume",
                                    "open_interest", "day_increase", "open", "high", "low",
                                    "pre_settlement", "amplitude")
                    for c in contracts:
                        q = qmap.get(c["symbol"])
                        if q:
                            _enrich_change(q)
                            q.pop("error", None)
                            for fld in quote_fields:
                                if fld in q:
                                    c[fld] = q[fld]
                        c.setdefault("exchange", exchange)
                        c.setdefault("code", code)
                except Exception as e:
                    print(f"[合约行情] {exchange}.{code} 实时行情获取失败: {e}")
        return jsonify({"ok": True, "exchange": exchange, "code": code, "count": len(contracts), "contracts": contracts})
    except Exception as e:
        return jsonify({"ok": False, "error": f"读取合约列表异常: {e}", "trace": traceback.format_exc()}), 500


def api_scan_data():
    """期货全市场扫描接口。
    POST / GET 参数:
      symbols: 用逗号分隔的合约列表(可选, 默认主力合约)
      period: 扫描周期(默认 day)
      rules: JSON 字符串, 用户配置的规则数组
      max_workers: 并发数(默认 8, 上限 16)
      mode: realtime / history(默认 realtime); 仅 realtime 才写入历史复盘表
    返回: {ok, long:[{symbol,close,signals}], short:[...], stats, scan_time}
    """
    slot = _get_slot()
    if slot is None:
        return jsonify({"ok": False, "error": "未分配有效账户"}), 503

    period = request.args.get("period") or request.form.get("period") or "day"
    if period not in PERIODS:
        period = "day"

    # symbols 处理
    symbols = []
    raw_symbols = request.args.get("symbols", "") or request.form.get("symbols", "")
    if raw_symbols:
        symbols = [s.strip() for s in raw_symbols.split(",") if s.strip()]
    if not symbols:
        # 默认取主力合约; 为防止过多, 截断到前 300
        symbols = [s for s, _, _, _ in _get_main_contracts()][:300]

    # 品种白名单过滤
    raw_products = request.args.get("products", "") or request.form.get("products", "")
    products = [p.strip() for p in raw_products.split(",") if p.strip()] if raw_products else []
    if products:
        symbols = _filter_symbols_by_products(symbols, products)

    # rules 处理
    rules = None
    raw_rules = request.args.get("rules", "") or request.form.get("rules", "")
    if raw_rules:
        try:
            rules = json.loads(raw_rules)
        except Exception:
            rules = None

    max_workers = request.args.get("max_workers", type=int) or request.form.get("max_workers", type=int) or 8
    max_workers = max(1, min(16, int(max_workers)))

    mode = (request.args.get("mode") or request.form.get("mode") or "realtime").strip()
    if mode not in ("realtime", "history"):
        mode = "realtime"

    try:
        result = scan_engine.scan_symbols(symbols, slot, period=period, rules=rules, max_workers=max_workers)
        # 异步写入历史表, 不阻塞 HTTP 返回; 仅 realtime 模式入库
        if result and result.get("ok") and mode == "realtime":
            try:
                threading.Thread(
                    target=scan_history_db.save_scan_signals,
                    args=(result,),
                    daemon=True
                ).start()
            except Exception as e:
                print(f"[api_scan_data] 启动历史入库线程失败: {e}")
        return jsonify(result)
    except Exception as e:
        return jsonify({"ok": False, "error": f"扫描异常: {e}", "trace": traceback.format_exc()}), 500


# ===== 多周期异步并发监控接口 =====
_MULTI_MON = None

def _get_multi_monitor():
    global _MULTI_MON
    if _MULTI_MON is None:
        _MULTI_MON = scan_engine.MultiPeriodMonitor(max_workers=24)
    return _MULTI_MON


# ==================== 后台自动监控（需求 2026-09-22） ====================
# 不用手点「开始监控」：交易时段(日盘 09:00-15:00 / 夜盘 21:00-02:30)自动起、收盘自动停；
# 面板「实时」只展示当天(交易日)信号，更早的到「历史回溯」里看。
# 会话安全：天勤单会话的 K 线对象有隐形预算(skill tqsdk-kline-pump-safe 实测 ~500 后静默)，
# 87 主连 × 7 组对象 ≈ 600 会超，故按 AUTO_TICK_SECONDS"每拍只起一个周期"渐进启动 + 预算守卫。
AUTO_PERIODS = ["1m", "5m", "15m", "30m", "60m", "day", "week", "month", "quarter"]
# 🔴 [2026-10-20 用户裁定] 后台实际监控的周期全集 = AUTO_PERIODS 去掉 1m。
#
#   背景/实锤: 2026-10-19 派生制重构只在【补扫】侧排除了 1m, 实时侧仍按"模板并集"
#   起周期 -> 库里唯一模板 id=14「测试产品过滤2」periods 勾了全部 9 个, 于是实时
#   照旧起 1m: 页面显示"9 周期", coverage 1m 111 只, 今日实落 4270 根 / 79 只。
#
#   为什么剔除 1m:
#     ① 1m 是唯一【无法从 5m 派生】的独立对象(比 5m 更细), 每只主连多占 1 个 K 线对象
#        -> 87 只 x 3 = 261 个, 而只订 5m+day 只需 174 个(派生制改造的核心收益);
#     ② 监控信号全部由 5m 及以上周期判定, 1m 不产生任何增量信息, 只抢带宽与订阅容量。
#
#   为什么是"全集"而不是"跟着模板走"(与 2026-10-09 口径的差异, 用户已确认):
#     模板 periods 的语义是【查询/展示口径】(页面看哪些周期), 不是后台订阅口径。
#     后台固定全查 8 个周期 -> 模板随时改勾选【不需重启、也不需重建订阅】,
#     前端仍按模板并集裁剪载荷(_filter_periods_payload), 两套口径各司其职。
#   备份: tmp/backups_20261020/futures_kline.py (改造前原样保留)
AUTO_MONITOR_PERIODS = [p for p in AUTO_PERIODS if p != "1m"]
# 🔴 [PM] 临时诊断开关(2026-10-20, 跑完必须拆): 打印就绪循环未通过的诊断信息
PM_PROBE_DIAG = str(os.environ.get("PM_PROBE_DIAG", "1")).strip().lower() not in (
    "0", "false", "no", "off")
# MACD(12,26,9) 种子纪律: 少于 45 根不出 dif/dea(与 scan_store.MIN_BARS /
# kline_store.MACD_SEED_MIN 同源; PVC 假金叉教训的底线)。就绪判据用它做"够用"门槛。
MACD_SEED_MIN = 45


def _effective_rows(k):
    """kline 对象里【真正有数据】的根数(datetime>0 且 close>0 的行数)。

    🔴 [2026-10-20 18:25] 天勤对"历史天然不足"的合约, 请求 count 根时只填一部分,
    其余是永久 NaN 占位 —— len() 仍是 count(NaN 也占位), 但有效行数远少于 count。
    实测: 真实合约 SHFE.ag2701 请求 2000 根日线 -> len=2000 但有效仅 181 根。
    返回有效行数; 读不到列时退化为 len(k)(保守, 等价于老行为)。
    """
    try:
        dt = k["datetime"]
        cl = k["close"]
        n = 0
        for dv, cv in zip(dt.tolist(), cl.tolist()):
            if dv == dv and dv > 0 and cv == cv and cv > 0:
                n += 1
        return n
    except Exception:
        try:
            return len(k)
        except Exception:
            return 0
# ---- 会话 K 线对象预算(硬约束) ----
# 天勤单会话的"图表预算"实测约 500 个 K 线对象(见 skill tqsdk-kline-pump-safe: 超过后
# set_chart 静默失效, 甚至整条会话连行情/指数推送一起冻死)。页面图表与监控共用同一槽位,
# 故自动监控只吃其中一部分, 留余量给正在浏览的 K 线与自选订阅。
# 2026-09-24 18:05 实锤: 技术分析页预热对象(5 指数×6 周期=30 个)被监控订阅挤掉后,
# 页面 api/data 重建订阅等待 30s 超时 -> 整页 "no quote data"(实测同款请求 162ms vs 30s)。
# 2026-09-28 隔离: 监控改用独立账户(monitor 角色)连接, 与技术分析账户物理隔离,
# 不再与分析抢同一条连接的订阅容量 -> 预算恢复 420(监控池 cap 自动 60 只), 分析连接 100% 干净。
AUTO_BUDGET_OBJS = 420
# 🔴 [2026-10-19 派生制重构] 每个标的占用的 K 线对象数, 由【源周期】决定, 与模板勾了几个周期无关:
#   1m  1 个(600 根)                      —— 1m 比 5m 更细, 无法派生, 模板勾了才起
#   5m  1 个(3600 根)                     —— 15m/30m/60m 全部由它本地派生(实测逐根一致)
#   day 1 个(2000 根)                     —— 周/月/季 全部由它本地重采样
#   派生周期(15m/30m/60m/week/month/quarter) = 0 个, 复用源对象
#   => 每只主连最多 3 个对象(勾了 1m 时)/ 2 个(只勾 5m+day) / 1 个(只勾日线系)
#   全市场 87 只主连 x 2 = 174 个对象, 相对旧的 "60 只 x 7 = 420 打满" 覆盖扩大 45%。
AUTO_OBJS_PER_SYMBOL = 2
# 启动某周期时"每个标的"新增的对象数(派生周期复用源周期对象, 不额外占用)
_AUTO_COST_BY_PERIOD = {"1m": 1, "5m": 1, "15m": 0, "30m": 0, "60m": 0,
                        "day": 1, "week": 0, "month": 0, "quarter": 0}
# 周期 -> 其源周期(2026-10-19 派生制; 口径与 scan_store.SRC_OF 一致, 此处独立定义避免循环 import)
_SOURCE_OF_PERIOD = {"15m": "5m", "30m": "5m", "60m": "5m",
                     "week": "day", "month": "day", "quarter": "day"}
# [2026-10-09] 周期起动优先级(重→轻, 数字小=先起)。仅影响"同一拍起哪个周期"的顺序,
# 不改模板勾选口径、不改是否监控。原因见 _auto_tick 内 todo 处的注释:
#   派生周期 cost=0(复用源对象)最便宜 -> 最先; 1m/5m/day 各占 1 个对象最贵 -> 最后。
_AUTO_PERIOD_PRIORITY = ["day", "5m", "week", "month", "quarter",
                        "60m", "30m", "15m", "1m"]


def _auto_period_priority(periods_cfg=None):
    """按【重→轻】优先级返回本轮该起的周期顺序(AUTO_STAGGER 每拍取第一个)。

    入参 periods_cfg 为本拍已算出的周期并集(2026-10-20 起后台口径 = 固定全集
    AUTO_MONITOR_PERIODS, 与模板勾选无关), 只重排先后:
      * 并集内的周期按 _AUTO_PERIOD_PRIORITY 排;
      * 并集里若有不在优先级表中的新周期(将来新增), 稳定地排在末尾, 不会漏起。
    periods_cfg 为空时回落【后台口径全集】(便于单测/兜底)。
    """
    if periods_cfg is None:
        try:
            periods_cfg = list(AUTO_MONITOR_PERIODS)
        except Exception as e:
            print("[自动监控] 周期口径回落失败, 用默认优先级:", e)
            periods_cfg = list(AUTO_MONITOR_PERIODS)
    rank = {p: i for i, p in enumerate(_AUTO_PERIOD_PRIORITY)}
    return sorted(periods_cfg, key=lambda p: rank.get(p, len(rank)))
AUTO_MAX_SYMBOLS = 0        # 0 = 按预算自动适配合约数; >0 = 手动钉死上限
AUTO_TICK_SECONDS = 20      # 守护轮询间隔(秒)
AUTO_STAGGER = True         # True = 每拍只启动一个周期，渐进建立 K 线对象
KLINE_BUDGET = AUTO_BUDGET_OBJS  # 运行期守卫: 已建对象 + 本轮新增 > 它 则暂停新增周期

# ============================================================
# 子合约纳入(2026-10-14 用户拍板"把子合约也弄进去")
# 背景: 监控池长期落在"主连档"(模板并集 87 品种 × 活跃月份 = 853 > cap=60),
#   所以子合约(jd2610 之类具体月份)**从未被监控** —— 用户看盘看的是子合约。
# 物理约束: 天勤单会话 K线对象上限 ~500(AUTO_BUDGET_OBJS=420 留余量),
#   全市场 936 只 × 7 周期 ≈ 6000+ 对象, 全月份档物理不可行。
# 本次方案(B 混合档):
#   主连池(60, 兜底全市场主连) + 子合约(模板品种的活跃月份, 只订【关键周期】省对象)
#   - [2026-10-15] 子合约周期跟设置走(_sub_periods()=模板勾选并集), 勾几个跑几个
#     而非 7 个, 同样预算能多纳约 2.3 倍只数;
#   - 子合约按"距到期近"排序(近月流动性最好、最贴近看盘), 再按品种轮转保公平;
#   - 池指纹带子合约, 模板变更能触发重建。
# 开关: AUTO_SUB_ENABLED=0 可一键回退到纯主连(环境变量, 便于排错对比)。
# 🔴 [2026-10-19 用户裁定: "不要子合约了"] AUTO_SUB_ENABLED=False, 监控池只留主连。
#   起因(多晶硅 ps 实锤): 子合约按"最近到期月"选(ps2610 已临近交割、今日零成交平线),
#   而 ps 主力月早已切到 2611 -> 监控跑在僵尸合约上, 天勤显示的 11:15 金叉永远报不出来
#   (我们实算 ps2611 同根 DIF 63.34/DEA 55.56 与天勤逐位一致, 算法无误, 是覆盖缺口)。
#   主连 KQ.m@EX.PC 天生跟随换月(它就是当前主力的行情), 无需选月, 天然规避该问题。
AUTO_SUB_ENABLED = False
# [2026-10-15 用户裁定] 子合约周期不再硬编码 30m/60m/day 三档, 改为【跟着设置走】:
#   取"模板已勾选的周期"(扫描面板勾什么就监控什么), 再按对象预算裁剪;
#   若模板勾了全部 9 周期, 9 个都跑(预算够), 若只勾 1m/5m, 子合约就只跑 1m/5m。
# 预算不足时按 _AUTO_PERIOD_PRIORITY 的逆序(轻->重: month/quarter/day 最便宜)保留,
# 保证"设置里勾了且预算允许"的周期全部生效。
SUB_PERIODS_FALLBACK = ["30m", "60m", "day"]   # 读不到模板勾选时的兜底(原硬编码口径)
SUB_MAX_SYMBOLS = 40 # 子合约数量上限(占预算: 40×3=120 个对象)
SUB_PER_PRODUCT = 3   # 每个品种最多取几个活跃月份(近月优先), 防单品种吃满
SUB_KEEP_MIN = 12     # 子合约保底只数(预算冲突时优先保子合约, 减到这么多就不减了)
MAIN_KEEP_MIN = 40    # 主连保底只数(子合约让位后的下限)

_AUTO_LOCK = threading.Lock()
_AUTO_THREAD = None
_AUTO_STARTED = False
_AUTO_STATE = {
    "enabled": True,        # 总开关（False = 完全交回手动）
    "paused_day": None,     # 手动停止 -> 暂停到该交易日结束
    "sources": {},          # period -> 'auto' | 'manual'
    "last_tick": None,
    "last_action": "等待交易时段",
    "last_error": "",
    "budget": 0,
    "budget_cap": 0,
    "symbols_total": 0,
    "symbols_used": 0,
    "pool_source": "",      # 监控池来源: '' / 全市场 / 模板并集(N 品种)
    "pool_products": 0,     # 模板并集里的品种数(0 = 全市场)
    "pool_cut": 0,          # 因会话 K 线预算被截断的合约数
    # --- 混合档(2026-10-14 子合约) ---
    "pool_mode": "",        # 'main' | 'all-contracts' | 'mixed'
    "pool_sub_count": 0,    # 混合档里的子合约只数
    "pool_main_count": 0,   # 混合档里的主连只数
    "pool_sub_periods": [], # 子合约只订的周期(省 K 线对象)
    "pool_sig": "",         # 上一次的池指纹(逗号串), 用于检测模板变更
    "pool_change_at": 0,    # 上次因池变化重建的时刻(60s 冷却, 防抖动)
}


def _sub_contract_symbols(cand_products, budget_objs_left, per_objs=None):
    """按【混合档】挑子合约(具体月份), 返回 symbol 列表。

    选取口径(用户 2026-10-14 要求"把子合约也弄进去"; 2026-10-15 追加"范围跟着设置走"):
      1. 只从【模板勾选品种】里挑(空模板 -> 全市场, 但那样数量太大, 故只取主连);
      2. 每个品种取最近到期的 N 个活跃月份(SUB_PER_PRODUCT), 近月流动性最好、最贴近看盘;
      3. 对象预算守恒: 子合约每只占 per_objs 个对象(调用方按【实际周期成本】算好传入;
         月/季 cost=0 与日线共用对象, 不能简单用周期个数), 故可纳只数 <= budget_objs_left / per_objs;
      4. 品种间轮转取, 避免前几个品种吃满额度(一个模板品种1~10个近月时也能轮到后面)。

    返回 [] 表示预算不足/无模板/开关关闭 —— 调用方回退纯主连。
    """
    if not AUTO_SUB_ENABLED or not cand_products:
        return []
    if str(os.environ.get("AUTO_SUB_ENABLED", "1")).strip().lower() in ("0", "false", "no", "off"):
        return []
    if not per_objs:
        per_objs = _objs_for_periods(_sub_periods())
    n_period = max(1, per_objs)
    max_n = SUB_MAX_SYMBOLS if SUB_MAX_SYMBOLS > 0 else budget_objs_left // n_period
    if max_n <= 0:
        return []
    # 2026-10-14 修正: 模板品种是按代码字母序排的, 前 N 个常同属一个交易所(SHFE...)，
    # 直接顺序取会让子合约全落在一个交易所、覆盖极差(实测 20 只全是 SHFE)。
    # 改为【按交易所轮转】: 先按交易所分组, 再交易所内取近月, 各交易所轮流取,
    # 保证每个交易所都有机会上。
    by_ex = {}
    for code in cand_products:
        ex, _, pc = code.partition(".")
        if not ex or not pc:
            continue
        by_ex.setdefault(ex, []).append(pc)
    # 交易所轮转顺序: 按该交易所能贡献的合约数降序(贡献多的一轮里先出), 同数按字母序
    ex_order = sorted(by_ex.keys(), key=lambda e: (-len(by_ex[e]), e))
    picked = []
    # 每个交易所内部: 只取 SUB_PER_PRODUCT 个近月品种(先算好缓存)
    per_ex_lists = {}
    for ex in ex_order:
        acc = []
        for pc in by_ex[ex]:
            if len(acc) >= SUB_PER_PRODUCT:
                break
            try:
                rows = _get_product_contracts(ex, pc, from_today=True)
            except Exception:
                continue
            if not rows:
                continue
            # 2026-10-14: 每品种只取【1 个最近月】用于跨交易所轮转, 保证覆盖面;
            #   若某交易所只有 1 个品种可取, 下面第二轮会再补它第 2/3 个近月。
            #   (原来一次取 3 个, 导致轮转前几轮就把额度吃掉, 只覆盖到 6 个品种)
            cnt = 0
            for r in rows:
                sym = (r or {}).get("symbol")
                if not sym or sym.startswith("KQ.m@"):
                    continue
                if sym in acc:
                    continue
                # 同月份优先标准合约(跳过 F 月均变体), 与深度补齐口径一致
                _cm = (r or {}).get("contract_month")
                if _cm and sym.endswith("F") and not _cm.endswith("F"):
                    _has_std = any(((x or {}).get("contract_month") == _cm)
                                   and not ((x or {}).get("symbol") or "").endswith("F")
                                   for x in rows)
                    if _has_std:
                        continue
                acc.append(sym)
                cnt += 1
                break
        per_ex_lists[ex] = acc
    # 品种深度: 每个交易所轮流取时, 按轮次给同一交易所换品种(而不是一直取同一品种的
    # 多个近月), 这样 40 只子合约能覆盖到 40 个不同品种/近月, 而不是 6 个品种 × 3 个月。
    # 实现: 一次把每个交易所可贡献的符号全列出来(按品种顺序), 轮转时按下标推进。
    for ex in ex_order:
        acc = per_ex_lists.get(ex) or []
        if len(acc) >= max_n:
            continue
        pc_list = by_ex.get(ex) or []
        taken = set(acc)
        for pc in pc_list:
            if len(acc) >= max_n:
                break
            try:
                rows = _get_product_contracts(ex, pc, from_today=True)
            except Exception:
                continue
            if not rows:
                continue
            for r in rows[:SUB_PER_PRODUCT]:
                sym = (r or {}).get("symbol")
                if not sym or sym.startswith("KQ.m@") or sym in taken:
                    continue
                # 2026-10-14: 同一 contract_month 优先标准合约, 跳过 "F" 月均变体
                #   (DCE 的月均结价合约, 如 DCE.v2611F/月均PVC2611, 与标准 v2611 同月份)。
                #   用户看盘看的是标准合约; 月均变体占额度且易混。
                _cm = (r or {}).get("contract_month")
                if _cm and sym.endswith("F") and not _cm.endswith("F"):
                    _has_std = any(((x or {}).get("contract_month") == _cm)
                                   and not ((x or {}).get("symbol") or "").endswith("F")
                                   for x in rows)
                    if _has_std:
                        continue
                acc.append(sym)
                taken.add(sym)
                if len(acc) >= max_n:
                    break
        per_ex_lists[ex] = acc
    # 轮转取, 每次每个交易所出一个
    idx = {ex: 0 for ex in ex_order}
    while len(picked) < max_n:
        progressed = False
        for ex in ex_order:
            if len(picked) >= max_n:
                break
            i = idx[ex]
            lst = per_ex_lists.get(ex) or []
            if i < len(lst):
                sym = lst[i]
                idx[ex] = i + 1
                if sym not in picked:
                    picked.append(sym)
                    progressed = True
        if not progressed:
            break
    return picked


def _interleave_by_exchange(main_syms):
    """主连列表按【交易所轮转】交错重排(第 1 轮每交易所各出 1 只, 第 2 轮再各出 1 只…)。

    🔴 [2026-10-19] 纯主连池按【固定交易所顺序】截断会导致"后面的交易所整族饿死":
      _get_main_contracts() 的 order = [SHFE, INE, DCE, CZCE, GFEX, CFFEX],
      而 K 线对象预算 420 / 每只 7 对象 -> 上限 60 只, 实测 SHFE20+INE5+DCE15+CZCE20
      刚好吃满 60, **GFEX(多晶硅/工业硅/碳酸锂)与 CFFEX(股指/国债)一个主连都进不了池**
      —— 多晶硅主连 KQ.m@GFEX.ps 缺席, 只能靠子合约施舍名额, 而那正是僵尸月问题的来源。
      改为轮转交错后, 任意前缀都保证各交易所有覆盖, 截断不再饿死尾部交易所。
    """
    by_ex = {}
    for s in main_syms or []:
        ex = str(s).split("@", 1)[-1].partition(".")[0] or "?"
        by_ex.setdefault(ex, []).append(s)
    out, idx, progressed = [], 0, True
    while progressed:
        progressed = False
        for ex, lst in by_ex.items():
            if idx < len(lst):
                out.append(lst[idx])
                progressed = True
        idx += 1
    return out


def _new_objs_cost(running, want, n_syms):
    """本轮启动 want 这些周期会【真正新建】多少个 K 线对象 = 新增源周期数 x 标的数。

    派生制(2026-10-19)的口径纪律: 判定读的是源周期的对象, 所以:
      * 已在跑周期占用的源周期 -> 不重复计(15m/30m/60m 共用同一个 5m 对象);
      * want 里的派生周期若其源尚未被任何在跑周期覆盖 -> 计入(该派生线程会自己去取源);
      * 同一源在 want 内出现多次 -> 只计一次。
    """
    covered = {_SOURCE_OF_PERIOD.get(p, p) for p in (running or [])}
    new_src = set()
    for p in (want or []):
        src = _SOURCE_OF_PERIOD.get(p, p)
        if src not in covered:
            new_src.add(src)
    return len(new_src) * max(0, int(n_syms or 0))


def _source_periods_of(periods):
    """一组周期实际需要向天勤订阅的【源周期】集合(派生制: 15m/30m/60m -> 5m, 周/月/季 -> day)。

    这是对象预算核算的唯一依据: 同一只标的被 6 个周期共享, 也只占 1~2 个 K 线对象。
    """
    out = []
    for p in periods or []:
        src = _SOURCE_OF_PERIOD.get(p, p)
        if src and src not in out:
            out.append(src)
    return out


def _objs_for_periods(periods):
    """这些周期一共要占多少个 K 线对象 = 源周期个数(1m/5m/day 各 1 个)。"""
    return max(1, len(_source_periods_of(periods)))


def _monitor_symbols():
    """监控标的池 —— 自动监控与手动监控共用的【唯一口径】。

    🔴 [2026-10-19 派生制重构, 用户裁定"全市场去取, 按模板返回对应值"]
      旧实现把"代码侧固定顺序截断"当成了取数范围(前 60 只主连), 结果尾部交易所
      (GFEX 多晶硅/工业硅/碳酸锂、CFFEX 股指国债)整族饿死 —— ps2611 11:15 金叉漏报
      的根因就在这里(见 tmp/probe_ps_main_signal.py 全链实锤)。
      派生制后每只主连只占 1~2 个对象(15m/30m/60m 全部由 5m 派生, 周/月/季 由 day 派生),
      87 只 x 2 = 174 个对象, 相对旧的"60 只 x 7 = 420 打满"覆盖扩大 45%,
      **因此不再需要为了预算而砍标的**。

    取数范围口径(按优先级):
      1) 模板勾选了品种 -> 只取这些品种的主连(用户需求: 按模板返回对应值);
      2) 模板没勾/读不到 -> 全市场主连(用户需求: 监控所有的期货);
      3) 品种少到"全部活跃月份合约"也装得下 -> 用月份合约(看盘更贴近具体月份);
      4) 仍超预算 -> 交易所轮转截断(保证尾部交易所不被整族饿死), 并在日志/state 里报出砍了多少。
    """
    try:
        mc = [s for s, _n, _e, _c in _get_main_contracts()]
    except Exception as e:
        print(f"[监控池] 取主连失败: {e}")
        return []
    total = len(mc)
    prods = []
    try:
        from services import scan_template_db as _std
        prods = _std.monitor_products() or []
    except Exception as e:
        print(f"[监控池] 读模板品种失败(退回全市场): {str(e)[:120]}")

    pers = _periods_for_symbol("KQ.m@X")
    objs_each = _objs_for_periods(pers)
    if AUTO_MAX_SYMBOLS and AUTO_MAX_SYMBOLS > 0:
        cap = AUTO_MAX_SYMBOLS
    else:
        cap = max(1, AUTO_BUDGET_OBJS // max(1, objs_each))
    budget = AUTO_BUDGET_OBJS

    # ---- 1) 按模板勾选品种过滤主连(全取, 不再按固定顺序截断) ----
    if prods:
        want = {str(x).strip().upper() for x in prods if x}
        want_pc = {w.split(".", 1)[-1] for w in want}     # 只按品种代码匹配(模板存 "SHFE.au" 形式)
        cand_main = []
        for s in mc:
            code = str(s).split("@", 1)[-1]               # 例: GFEX.ps
            if not code or "." not in code:
                continue
            ex, pc = code.split(".", 1)
            if code.upper() in want or pc.upper() in want_pc:
                cand_main.append(s)
        cand, src0 = cand_main, "模板并集"
        if not cand_main:
            print(f"[监控池] 模板勾了 {len(want)} 个品种但主连一个都没匹配上, 退回全市场主连")
            cand, src0 = list(mc), "全市场"
    else:
        cand, src0 = list(mc), "全市场"

    # ---- 2) 月份合约档: 候选品种的活跃月份总数装得下就全上(模板品种少时自然生效) ----
    month_syms = []
    for code in cand:
        ex, _, pc = str(code).split("@", 1)[-1].partition(".")
        if not ex or not pc:
            continue
        try:
            for c in _get_product_contracts(ex, pc):
                month_syms.append(c["symbol"])
        except Exception:
            pass
    month_syms = sorted(set(month_syms))

    mode, syms, src, subs = "main", list(cand), src0 + "主连", []
    if month_syms and len(month_syms) <= cap:
        syms, src, mode = month_syms, "%s全部月份合约(%d)" % (src0, len(month_syms)), "all-contracts"
        print(f"[监控池] 月份合约档: {src} (cap={cap}, 每只 {objs_each} 对象)")
    else:
        # ---- 3) 混合档(仅当模板品种存在且子合约开关打开; 2026-10-19 用户裁定关掉了) ----
        subs = _sub_contract_symbols(
            [str(c).split("@", 1)[-1] for c in cand],
            max(0, budget - len(cand) * objs_each), per_objs=objs_each)
        if subs:
            mode = "mixed"
            while subs and ((len(cand) + len(subs)) * objs_each) > budget:
                if len(subs) > SUB_KEEP_MIN:
                    subs = subs[:-1]
                elif len(cand) > MAIN_KEEP_MIN:
                    cand = cand[:-1]
                else:
                    break
            syms = list(cand) + list(subs)
            src = "%s主连%d+子合约%d" % (src0, len(cand), len(subs))
            print("[监控池] 混合档: %s (对象 %d/%d)" % (
                src, (len(cand) + len(subs)) * objs_each, budget))
        else:
            # 纯主连档: 只有真的超预算才截断, 且按交易所轮转(不再按固定顺序)
            if len(cand) > cap:
                cut = len(cand) - cap
                cand = _interleave_by_exchange(cand)[:cap]
                print(f"[监控池] 主连档: {src0} {len(cand)} 只 > cap={cap}, "
                      f"按交易所轮转保留 {cap} 只(砍 {cut} 只), 每只 {objs_each} 对象")
            else:
                print(f"[监控池] 主连档: {src0} {len(cand)} 只全部纳入 "
                      f"(cap={cap}, 对象 {len(cand) * objs_each}/{budget})")

    if mode != "mixed":
        cut = max(0, len(syms) - cap)
        if cut:
            syms = _interleave_by_exchange(syms)[:cap]
    else:
        cut = 0
    with _AUTO_LOCK:
        _AUTO_STATE["symbols_total"] = total
        _AUTO_STATE["symbols_used"] = len(syms)
        _AUTO_STATE["pool_source"] = src
        _AUTO_STATE["pool_products"] = len(prods)
        _AUTO_STATE["pool_cut"] = cut
        _AUTO_STATE["pool_mode"] = mode
        _AUTO_STATE["pool_sub_count"] = len(subs)
        _AUTO_STATE["pool_main_count"] = len(syms) - len(subs)
        _AUTO_STATE["pool_sub_periods"] = list(_sub_periods()) if subs else []
    return syms


def _auto_symbols():
    """自动监控标的池 = 统一口径 `_monitor_symbols()`(模板并集 / 全市场, 按预算截断)。"""
    return _monitor_symbols()


def _sub_periods():
    """子合约实际要监控的周期集合。

    🔴 [2026-10-20 用户裁定] 改为跟随【后台监控固定全集】(去 1m), 不再跟模板勾选走。
    改造前是 `模板勾选并集 ∩ AUTO_PERIODS`(2026-10-15 "跟着设置走"), 但 2026-10-20
    后台口径已改为固定全集, 这里必须同步, 否则子合约周期与主连不一致 ->
    同一标的"主连跑 8 周期、子合约只跑模板勾的几个", 预算与口径都失真。
    """
    return list(AUTO_MONITOR_PERIODS)


def _periods_for_symbol(sym):
    """某标的在【混合档实时监控池】里实际被监控的周期集合。

    🔴 [2026-10-20 用户裁定] 主连与子合约统一返回【后台监控固定全集】(去 1m),
    与 _sub_periods() 同源, 且【不再跟模板勾选走】。
    改造前 = 模板勾选并集 ∩ AUTO_PERIODS(不一致时回落 AUTO_PERIODS 全集, 含 1m)。
    本函数同时被补扫 `_today_backfill_work` 用作"该标的该周期是否要补"的口径,
    必须与实时监控严格一致, 否则会产出"实时根本不监控的周期"的孤立信号
    (T2706 5m 假金叉事故同源)。
    """
    return list(AUTO_MONITOR_PERIODS)


def _intraday_bar_closed(trigger_ns, period_duration, now_ns):
    """补扫过滤用: 日内周期的触发 bar 是否已收盘(bar_time + duration <= now)。

    非日内(day/week/month/quarter, duration>=86400)恒返回 True —— 这些"bar"跨整个周期、
    盘中恒为"形成中", 不应按收盘裁掉(否则日线及以上永远出不了信号)。
    用于拦截"正在形成 bar"的半截数据判出的次日消失假信号(TL2612 30m 09:30 事故同源)。
    """
    _dur = int(period_duration or 86400)
    if _dur >= 86400:
        return True
    return (int(trigger_ns) + _dur * 1_000_000_000) <= int(now_ns)


def _monitor_rules():
    """自动监控 / 手动 merge 用的【条件并集】: DEFAULT_RULES + 全部模板已勾选(enabled)规则。

    见 scan_template_db.monitor_rules 口径: 模版默认全选、勾选的条件全抓取。
    返回 None 表示"读取失败 -> 回落默认规则"(scan_engine 内部 rules=None 会用 DEFAULT_RULES)。

    🔴 [2026-10-21 设计裁定] 本监控规则**刻意不启用 persist 防抖**:
        - 信号记录(落库)必须"全报"——用户对照 MACD 图表能看见的交叉(含鞭梢/抖动交叉)一个都不能少,
          否则会出现"图上明明有死叉你为什么不报"的无法自圆其说的质疑。
        - persist 防抖实现源码【保留不删】在 scan_engine.py(DEFAULT_RULES 两处 persist:2 + detect_signals
          的 371-380 行逻辑 + 实时模式开关), 用户后续若要在"提醒/推送层"降噪, 可随时从这里接。
        - ⚠️ 落库记录层**永远不要**加 persist; 若日后要降鞭梢噪声, 只在提醒/推送层单独节流, 不动记录。
    """
    try:
        from services import scan_template_db as _std
        rules = _std.monitor_rules()
        return rules if rules else None
    except Exception as e:
        print(f"[监控池] 读模板条件失败(退回默认): {str(e)[:120]}")
        return None


def _rules_sig(rules):
    """规则的稳定签名(按 id 排序), 用于自动监控"条件变化即重建"判定。"""
    try:
        ids = sorted([str(r.get("id")) for r in (rules or []) if r.get("id") is not None])
        return "|".join(ids)
    except Exception:
        return ""


def _monitor_rules_by_symbol(symbols):
    """逐标的"最严规则"映射封装: 失败回落 {}（调用方再退默认规则）。

    见 scan_template_db.monitor_rules_by_symbol 口径: 每标的用对应模板规则,
    多模板重叠按"最严"合并去重。"""
    try:
        return scan_template_db.monitor_rules_by_symbol(symbols) or {}
    except Exception as e:
        print(f"[监控池] 读模板逐标的规则失败(退回默认): {str(e)[:120]}")
        return {}


def _kline_objs(slot):
    """会话里已建立的 K 线对象数（即"图表预算"占用）。"""
    try:
        return len(getattr(slot, "_kline_cache", {}) or {})
    except Exception:
        return 0


def auto_monitor_state():
    """给前端的状态快照。"""
    try:
        _ensure_today_backfill()   # 2026-09-24: 今天库空则后台补扫(内部幂等+节流)
    except Exception as _e:
        print(f"[自动监控] 补扫评估异常: {_e}")
    mon = _get_multi_monitor()
    with _AUTO_LOCK:
        st = dict(_AUTO_STATE)
        st["sources"] = dict(_AUTO_STATE.get("sources") or {})
    try:
        st["trading_now"] = scan_engine.is_trading_now()
        st["trading_day"] = str(scan_engine.trading_day_of())
        st["today_range"] = [str(x) for x in scan_engine.trading_day_range()]
    except Exception:
        st["trading_now"] = None
        st["trading_day"] = None
        st["today_range"] = None
    st["paused"] = bool(st.get("paused_day") and st["paused_day"] == st.get("trading_day"))
    st["running"] = mon.is_running()
    st["periods"] = mon.running_periods()
    # 🔴 [2026-10-20] "覆盖 N 周期"改为按【后台监控固定全集】(去 1m)上报。
    #   改造前取模板并集(模板勾满 9 个 -> 前端显示 9 周期, 与实际"去 1m 后只跑 8 个"脱节)。
    #   注意: 模板 periods 仍是【展示/查询口径】, 由 _filter_periods_payload 在返回
    #   信号时按模板裁剪; 这里上报的是"后台实际监控的周期"。
    st["auto_periods"] = list(AUTO_MONITOR_PERIODS)
    # 模板并集单独下发, 前端"已选周期"高亮/筛选用(与后台口径解耦)
    _allow = _allowed_periods_or_none()
    st["template_periods"] = list(_allow) if _allow else list(AUTO_MONITOR_PERIODS)
    st["session"] = mon.session_info()
    slot = _get_slot()
    st["budget"] = _kline_objs(slot) if slot is not None else 0
    st["budget_cap"] = KLINE_BUDGET
    st["objs_per_symbol"] = _objs_for_periods(list(AUTO_MONITOR_PERIODS))
    # 2026-09-24 用户需求: 系统里一个未到期的天勤账号都没有 -> 不给看监控数据
    # (槽也没有且库中无有效账号; slot 非 None 时短路不查库)
    st["no_valid_account"] = bool(slot is None and not _any_valid_account_cached())
    with _BACKFILL_LOCK:
        st["backfill"] = {
            "date": _BACKFILL.get("date"),
            "running": bool(_BACKFILL.get("running")),
            "progress": _BACKFILL.get("progress") or "",
            "error": _BACKFILL.get("error") or "",
        }
    # 🔴 [2026-10-20 20:45] monitor 槽诊断(一票命中"为什么没在扫"):
    #   19:20 重启后空转 10 分钟那次事故, 就是因为接口上看不到 slot 的节流/冷却状态,
    #   只能靠猜。现在把 _AUTO_SLOT 的节流/冷却剩余 + monitor slot 状态直接下发。
    try:
        _mslot = _MONITOR_SLOT
        st["monitor_slot"] = {
            "user": getattr(_mslot, "tq_user", None) if _mslot else None,
            "status": getattr(_mslot, "status", None) if _mslot else None,
            "cooldown_left": {u: round(max(0.0, v - time.time()), 1)
                              for u, v in (_AUTO_SLOT.get("failed") or {}).items()},
            "throttle_left": round(max(0.0, float(_AUTO_SLOT.get("tried_at") or 0) + 60 - time.time()), 1),
            "last_ok_user": _AUTO_SLOT.get("last_ok_user"),
        }
    except Exception:
        st["monitor_slot"] = None
    # 🔴 [2026-10-20 21:00] 多账户并行补数线程状态(前端/排错一眼看清"补数在哪一步")
    try:
        from services import backfill_worker as _bfw2
        st["backfill_worker"] = _bfw2.get_worker().status()
    except Exception:
        st["backfill_worker"] = None
    return st


def set_auto_monitor(enabled=None, pause=None):
    """暂停/恢复自动监控。

    pause=True  -> 暂停到当前交易日结束（用户手动「停止」时调用）
    pause=False -> 立即恢复
    """
    with _AUTO_LOCK:
        if enabled is not None:
            _AUTO_STATE["enabled"] = bool(enabled)
        if pause is True:
            try:
                _AUTO_STATE["paused_day"] = str(scan_engine.trading_day_of())
            except Exception:
                _AUTO_STATE["paused_day"] = "?"
        elif pause is False:
            _AUTO_STATE["paused_day"] = None
    try:
        _auto_tick()
    except Exception as e:
        print(f"[自动监控] 手动干预后评估异常: {e}")
    return auto_monitor_state()


def _auto_stop(mon, periods, why):
    if not periods:
        return
    try:
        mon.stop(periods)
    except Exception as e:
        print(f"[自动监控] 停止 {periods} 失败: {e}")
        return
    with _AUTO_LOCK:
        for p in periods:
            _AUTO_STATE["sources"].pop(p, None)
        _AUTO_STATE["last_action"] = f"{why}，已停 {','.join(periods)}"
    print(f"[自动监控] {why} -> 已停周期 {periods}")


def _auto_tick():
    """守护线程的每一拍：交易时段自动起（每拍最多起一个周期），休市/暂停则停自动起的周期。"""
    try:
        _ensure_today_backfill()   # 2026-09-24 16:55: 服务启动即补今日数据(独立会话, 不占实时)
    except Exception:
        pass
    mon = _get_multi_monitor()
    try:
        now = scan_engine._now_bj_naive()
        trading = scan_engine.is_trading_now(now)
        tday = str(scan_engine.trading_day_of(now))
    except Exception as e:
        trading, tday = False, None
        print(f"[自动监控] 判定交易时段失败: {e}")

    with _AUTO_LOCK:
        enabled = bool(_AUTO_STATE["enabled"])
        paused = bool(_AUTO_STATE["paused_day"] and _AUTO_STATE["paused_day"] == tday)
        srcs = dict(_AUTO_STATE.get("sources") or {})
        _AUTO_STATE["last_tick"] = datetime.now().strftime("%H:%M:%S")

    running = mon.running_periods()
    active = bool(enabled and trading and not paused)

    # 1) 该停的：自动起的，且(总开关关 / 休市 / 已暂停)
    # 🔴 [2026-10-20 17:45 用户纠正] 休市时【不能一刀切全停】。
    #   用户口径: "如果上一个盘未完结, 要补; 如果上一个盘完结了, 则判定当前是否开盘,
    #              如果开盘了, 也要补; 如果没开盘, 则补根数功能就可以不用走了, 直接监控。"
    #   -> 休市期仍有【未完结标的】的周期必须留着跑(去补数), 否则永远补不上。
    #   实锤: day 周期 84 只停在 10-19(day 是独立源, 未完结) —— 原来休市一刀切停掉
    #   day 线程, 导致它永远没有机会补。
    #   现在: 休市时逐周期判断, 只有【该周期全部标的都已完结】才停;
    #         有未完结标的的周期继续留着(它内部会走完结短路, 只对缺口取数)。
    if not active:
        stop_list = []
        for p in running:
            if srcs.get(p) != "auto":
                continue
            if enabled and not paused and not trading:
                # 休市: 该周期若还有未完结标的 -> 留着补数; 全完结 -> 停(省 CPU)
                try:
                    from services import scan_store as _sst1
                    if _sst1.has_pending_backfill(_monitor_symbols(), p):
                        continue
                    # 🔴 [2026-10-22] 末根 drain 缓冲: 刚收盘的盘次, 末根此时才刚变为
                    #   "已收盘"(其 _closed_cutoff 在收盘前永远差一个周期), 实时判定线程
                    #   若在收盘瞬间被停, 末根永远没机会被判定(只能等数小时后 backfill,
                    #   页面长期误报"虚惊")。收盘后 grace 分钟内保留线程(走
                    #   idle-skip-ingest 只判定末根), 判完即无事可做。
                    if _sst1._session_close_grace(p):
                        continue
                except Exception:
                    continue      # 判断不了 -> 保守留着
            stop_list.append(p)
        if stop_list:
            why = "总开关关闭" if not enabled else ("已暂停到收盘" if paused else "非交易时段")
            _auto_stop(mon, stop_list, why)
        elif not enabled:
            pass
        # 🔴 休市但有未完结周期需要起 -> 不 return, 继续往下走"该起的"逻辑
        if not (enabled and not paused and not trading):
            return

    # 🔴 [2026-10-20 用户裁定] 后台监控周期 = 固定全集(去 1m), 【不再跟模板勾选走】。
    #   改造前: _periods_cfg = 模板并集 or 全集, 即"模板勾了才起"。实锤模板勾满 9 个 ->
    #   实时照旧起 1m(页面显示 9 周期), 1m 今日实落 4270 根 / 79 只, 而它对信号没有
    #   任何增量价值, 且比 5m 更细无法派生 -> 每只主连白占 1 个对象(174 -> 261)。
    #   改造后: 后台恒定查 AUTO_MONITOR_PERIODS(8 个), 模板 periods 仅用于
    #           前端载荷裁剪(_filter_periods_payload)与"覆盖 N 周期"展示。
    #   收益: ① 回到 174 个对象(派生制的设计收益); ② 用户改模板勾选不需要
    #         停/起周期重建订阅(改口径只在展示层生效)。
    _periods = scan_template_db.monitor_periods()      # 保留: 仅供 1.5 的停机判定与展示
    _periods_cfg = list(AUTO_MONITOR_PERIODS)

    # 1.5) [2026-10-09 用户裁定 / 2026-10-20 调整] 该停的(之二)。
    # 背景: 原逻辑只在"休市/暂停/关总开关"时停, 模板勾选变更对【已在跑】的周期无效 ->
    # 取消勾选'周'后 week 线程仍在扫描并继续落库(实锤: 模板 update_time=15:38:54,
    # 而 week 信号 scan_time 仍到 15:00:46)。
    # 2026-10-20: 后台口径已改为固定全集, 故这里【不再因模板取消勾选而停周期】
    #   (那会让"改勾选"重新变成"停/起订阅", 与本次裁定冲突);
    #   但仍保留一条: 【1m 已从后台口径剔除】, 若历史上起过 1m 则停掉。
    # 只停 source=="auto" 的, 手动起的周期(用户显式 start)不代用户停。
    _stale = [p for p in running if p not in _periods_cfg and srcs.get(p) == "auto"]
    if _stale:
        _auto_stop(mon, _stale, "不在后台监控周期口径内")
        return      # 本拍只做停, 下一拍再补起需要的周期(避免同拍先停后起的竞争)

    # 2) 该起的：逐拍补一个周期(周期口径 = 固定全集, 与模板勾选无关)
    # [2026-10-09 修复] 按【重→轻】固定优先级排, 不再用模板勾选顺序:
    #   实锤根因: AUTO_STAGGER 每拍只起 todo[:1], 而原顺序 = monitor_periods() 返回序
    #   = 模板 JSON 里勾选顺序 -> month/quarter 常排第 7/8 位, 日内基本轮不到。
    #   实测库里 month/quarter 各仅 236 条(5m=12万/ week=8.9万), 相差 500 倍量级。
    #   排序依据(2026-10-19 派生制更新): 派生周期(15m/30m/60m/周/月/季)零额外对象,
    #   但它们依赖源对象(5m / day)已建立 —— 若先起派生周期, 它会在第一拍自建源对象,
    #   效果等价; 仍把【源周期】排前面, 让源对象先就位, 派生线程随后零成本搭车。
    #   1m 无法从 5m 派生(比 5m 更细), 是唯一独立对象, 且用户最不常用 -> 排最后。
    #   只重排顺序, 不增删任何周期 -> 模板勾选口径与已起周期完全不受影响。
    # 🔴 [2026-10-20 17:45 用户纠正] 休市时【只起"有未完结标的"的周期】:
    #   上一盘未完结 -> 该周期要补 -> 必须起;
    #   上一盘已完结 -> 无需补 -> 不起(等开盘, 由"该起的"在开盘时统一起)。
    #   实锤: day 周期 84 只停在 10-19, 休市时必须起 day 线程才能补上。
    _idle_mode = bool(enabled and not paused and not trading)
    if _idle_mode:
        _pend_periods = []
        for p in _periods_cfg:
            try:
                from services import scan_store as _sst2
                if _sst2.has_pending_backfill(_monitor_symbols(), p):
                    _pend_periods.append(p)
            except Exception:
                pass
        todo = [p for p in _auto_period_priority(_pend_periods) if p not in running]
    else:
        todo = [p for p in _auto_period_priority(_periods_cfg) if p not in running]
    if not todo:
        with _AUTO_LOCK:
            if not _AUTO_STATE["last_action"].startswith("监控中"):
                _AUTO_STATE["last_action"] = "监控中（%d 个周期全部就位）" % len(_periods_cfg)
        return

    # 技术分析页优先(2026-09-24): 页面活跃期间暂不新建监控周期订阅(已起周期照常评估,
    # 不新建对象), 让页面预热/取数独占会话带宽; 页面停访 12s 后自动恢复逐拍补齐。
    if tech_active():
        with _AUTO_LOCK:
            _AUTO_STATE["last_action"] = "技术分析页优先中, 监控新起延后"
        return

    slot = _get_auto_slot()   # 2026-09-24: 含第⑤级自动挑号(库中有效账号), 不再干等网关注入
    if slot is None:
        with _AUTO_LOCK:
            _AUTO_STATE["last_error"] = "未分配有效账户"
            _AUTO_STATE["last_action"] = "等待有效天勤账户"
        return

    want = todo[:1] if AUTO_STAGGER else todo
    symbols = _auto_symbols()
    if not symbols:
        with _AUTO_LOCK:
            _AUTO_STATE["last_error"] = "主连列表为空"
        return
    # ---- 2026-10-14 混合档: 子合约只订关键周期(省 K 线对象), 与主连分批启动 ----
    # 监控池现在是 [主连...]+[子合约...] 拼接; [2026-10-15] 两者周期同源(跟设置走)。
    # 不分批的话子合约会跟着起全周期 -> 对象数翻倍超预算 -> 全盘崩。
    _sub_cnt = 0
    with _AUTO_LOCK:
        _sub_cnt = int(_AUTO_STATE.get("pool_sub_count") or 0)
    _main_syms, _sub_syms = symbols, []
    if _sub_cnt > 0:
        _main_syms, _sub_syms = symbols[:len(symbols) - _sub_cnt], symbols[len(symbols) - _sub_cnt:]
    # [2026-10-15 用户裁定"范围跟着设置走"] 自本轮起, 子合约周期 = 主连周期 = 模板勾选并集
    #   (_sub_periods() 与 _periods_for_symbol() 同源), 因此【不存在"共享周期"之分】:
    #   任何周期都要【主连+子合约同周期同线程】一起起。
    #   (此前"共享周期才起全池、非共享只起主连"的前提是子合约只跑 30m/60m/day, 现已不成立;
    #    若保留旧分支, 用户只勾 1m/5m 时子合约会被主连排除在起周期之外 -> 子合约无数据。)
    _cur_syms = symbols
    # 逐标的"最严规则"映射(用户裁定: 每模板监控自己的规则, 重叠标的取最严一套去重);
    # 读取失败返回 {} -> 该标的回落 DEFAULT_RULES。数据仍按标的各取自带 slot(不重复取)。
    # 2026-10-15 修复: 规则按【全池】读一次, 起周期只用本拍 _cur_syms 的子集;
    # 指纹(_sig)也必须按全池算 —— 否则 _cur_syms 随 want[0] 在主连/子合约间切换时,
    # 规则签名换口径 -> sig 抖 -> "池/条件变化"误触发 -> 第3拍(day)停掉重来,
    # 永远走不到第4个周期(实锤: 220 次重启循环, K线对象恒0, 实时ingest零写入)。
    _pool_rules = _monitor_rules_by_symbol(symbols)
    if _pool_rules:
        _cur_set = set(_cur_syms)
        _symbol_rules = {k: v for k, v in _pool_rules.items() if k in _cur_set}
    else:
        _symbol_rules = _monitor_rules_by_symbol(_cur_syms)   # 读失败兜底(与原行为一致)
    # [2026-10-10] 自动监控"条件变化即重建"指纹改用逐标的规则映射签名;
    # 任一款标的规则/阈值变化 -> 签名变 -> 停掉自动起的周期, 下一拍按新口径重建。
    # 周期并集变化同样纳入指纹(修复"未勾周期仍被监控")。
    # 目的: 用户改完模板/删模板/改勾选后【无需重启服务】, 一个 tick(20s) 内自动换池/换条件/换周期。
    # 60s 冷却: 防止读库瞬断导致的"全市场 <-> 模板并集"抖动引发反复重建。
    # 🔴 指纹三要素(标的串/全池规则签名/周期并集)必须【与拍次无关】地稳定:
    #    任何一项随 want[0] 切换口径, "条件变化即重建"就会退化成"每拍都变"的死循环。
    # 🔴 [2026-10-20] 指纹里的"周期并集"改用【后台口径固定全集】, 不再用模板并集。
    #   否则用户改模板勾选(纯展示口径)会让 _sig 变化 -> 误判"池/条件变化" ->
    #   停掉全部 auto 周期再重建 —— 而后台根本不跟模板走, 这次重建纯属自伤。
    _sig = ",".join(symbols) + "#" + scan_template_db._rules_by_symbol_sig(_pool_rules or _symbol_rules) + "#" + (
        ",".join(_periods_cfg))
    _now_t = time.time()
    with _AUTO_LOCK:
        _prev_sig = _AUTO_STATE.get("pool_sig") or ""
        _AUTO_STATE["pool_sig"] = _sig
        _last_chg = float(_AUTO_STATE.get("pool_change_at") or 0)
    if _prev_sig and _prev_sig != _sig and (_now_t - _last_chg) > 60:
        with _AUTO_LOCK:
            _AUTO_STATE["pool_change_at"] = _now_t
            _src_now = _AUTO_STATE.get("pool_source") or ""
        _stop_list = [p for p in running if srcs.get(p) == "auto"]
        if _stop_list:
            _auto_stop(mon, _stop_list, "监控池/条件变化(%s)" % _src_now)
            print("[自动监控] 监控池/条件变化 -> 停 %s, 下一拍按新口径(%d 只)重建"
                  % (_stop_list, len(symbols)))
            return
    used = _kline_objs(slot)
    with _AUTO_LOCK:
        _AUTO_STATE["budget"] = used
        _AUTO_STATE["budget_cap"] = KLINE_BUDGET
    # 预算守卫: 本轮启动【真正会新建】的对象数。派生制下不能直接用
    #   len(syms) * _AUTO_COST_BY_PERIOD[want[0]] —— 因为"派生周期线程自己会去取源周期"
    #   (模板只勾 15m 不勾 5m 时, 15m 线程仍会建 5m 对象), 而 cost 表里 15m=0 会漏计,
    #   多周期同源也要去重(15m+30m+60m 只建 1 个 5m 对象)。故按"新增的源周期集合"核算。
    cost = _new_objs_cost(running, want, len(_cur_syms))
    if KLINE_BUDGET and used + cost > KLINE_BUDGET:
        with _AUTO_LOCK:
            _AUTO_STATE["last_action"] = ("会话 K 线对象 %d + 本轮 %d 超预算 %d，暂停新增周期"
                                          % (used, cost, KLINE_BUDGET))
        print(f"[自动监控] K 线对象 {used} + 本轮 {cost} > 预算 {KLINE_BUDGET}，暂不新增周期")
        return
    try:
        mon.start(want, _cur_syms, None, mode="realtime",
                  symbol_rules=_symbol_rules, symbol_tpl=_symbol_rules)
    except Exception as e:
        with _AUTO_LOCK:
            _AUTO_STATE["last_error"] = str(e)[:200]
        print(f"[自动监控] 启动 {want} 失败: {e}")
        return
    with _AUTO_LOCK:
        for p in want:
            _AUTO_STATE["sources"][p] = "auto"
        _AUTO_STATE["last_error"] = ""
        _kind = "主连+子合约" if (_sub_syms and _cur_syms is symbols) else (
            "子合约" if (_sub_syms and _cur_syms is _sub_syms) else "主连")
        _AUTO_STATE["last_action"] = "已自动启动 %s（%d %s，待起 %d 个周期）" % (
            ",".join(want), len(_cur_syms), _kind, max(0, len(todo) - len(want)))
    print(f"[自动监控] 交易时段自动启动 {want} × {len(_cur_syms)} {_kind}（K线对象 {used}）"
          + (" [主连%d+子合约%d]" % (len(_main_syms), len(_sub_syms)) if _sub_syms else ""))


def _auto_loop():
    while True:
        try:
            _auto_tick()
        except Exception as e:
            print(f"[自动监控] 循环异常: {e}")
        time.sleep(AUTO_TICK_SECONDS)


def start_auto_monitor():
    """启动后台自动监控守护线程（幂等）。在 register_routes 调用一次。"""
    global _AUTO_THREAD, _AUTO_STARTED
    if _AUTO_STARTED:
        return
    _AUTO_STARTED = True
    _AUTO_THREAD = threading.Thread(target=_auto_loop, daemon=True, name="auto-monitor")
    _AUTO_THREAD.start()
    print("[自动监控] 后台守护已启动：交易时段自动拉取(全周期×主连)，无需手动开始"
          f"（每 {AUTO_TICK_SECONDS}s 一拍，渐进启动）")


def _parse_periods(src):
    """从 query/form/JSON 解析周期列表(支持逗号串或数组)。"""
    if isinstance(src, list):
        return [str(p) for p in src]
    if isinstance(src, str):
        return [p.strip() for p in src.split(",") if p.strip()]
    return []


def api_scan_multi_start():
    """启动多周期监控: 每个周期一条守护线程, 按自身节奏循环扫描并异步入库。"""
    mon = _get_multi_monitor()
    slot = _get_slot()
    if slot is None:
        return jsonify({"ok": False, "error": "未分配有效账户"}), 503

    periods = _parse_periods(
        request.args.get("periods") or request.form.get("periods")
    )
    if not periods and request.is_json:
        j = request.get_json(silent=True) or {}
        periods = _parse_periods(j.get("periods"))
    if not periods:
        periods = ["day"]
    # 🔴 [2026-10-20 用户裁定] 手动 start 也走【后台监控周期口径】, 保持单一口径。
    #   实锤: 改造后台口径(AUTO_MONITOR_PERIODS 去 1m)后, 1m 仍在跑 —— 根因是本路径的
    #   periods 直接取自前端请求参数, 未经后台口径过滤, 前端传 1m 就起 1m
    #   (2026-10-20 16:18 日志末尾仍是 per=1m 的 ingest 埋点, 每只耗满 15 秒)。
    #   环境变量 MONITOR_ALLOW_1M=1 可放开(若将来用户要恢复 1m 监控)。
    if not str(os.environ.get("MONITOR_ALLOW_1M", "0")).strip().lower() in (
            "1", "true", "on", "yes"):
        _dropped = [p for p in periods if p not in AUTO_MONITOR_PERIODS]
        if _dropped:
            periods = [p for p in periods if p in AUTO_MONITOR_PERIODS]
            print("[监控] 手动启动: 已按后台口径剔除 %s(1m 不进后台监控)" % _dropped)

    # scope: merge(默认) = 与自动监控同一口径(全部模板品种并集 / 全市场);
    #        single = 按显式传参跑(单模板试跑), 保留原行为。
    scope = (request.args.get("scope") or request.form.get("scope") or "merge").strip()
    raw_syms = request.args.get("symbols", "") or request.form.get("symbols", "")
    if raw_syms:
        symbols = [s.strip() for s in raw_syms.split(",") if s.strip()]
    elif scope == "single":
        symbols = [s for s, _, _, _ in _get_main_contracts()][:300]
    else:
        symbols = _monitor_symbols()

    raw_products = request.args.get("products", "") or request.form.get("products", "")
    products = [p.strip() for p in raw_products.split(",") if p.strip()] if raw_products else []
    if products and scope == "single":
        symbols = _filter_symbols_by_products(symbols, products)

    rules = None
    raw_rules = request.args.get("rules", "") or request.form.get("rules", "")
    if raw_rules:
        try:
            rules = json.loads(raw_rules)
        except Exception:
            rules = None
    # 手动 merge 且前端未显式传规则 -> 套用【逐标的最严规则】(每标的用对应模板规则, 重叠取最严一套);
    # single 模式(试跑)保持原样(用前端勾选或默认全局 rules, 不按模板逐标的拆分)。
    symbol_rules = None
    if rules is None and scope == "merge":
        symbol_rules = _monitor_rules_by_symbol(symbols)

    mode = (request.args.get("mode") or request.form.get("mode") or "realtime").strip()
    if mode not in ("realtime", "history"):
        mode = "realtime"

    status = mon.start(periods, symbols, rules, mode=mode,
                       symbol_rules=symbol_rules, symbol_tpl=symbol_rules)
    return jsonify({"ok": True, "status": status, "mode": mode})


def api_scan_backtest():
    """历史回溯: 按日期区间对指定周期的历史 K 线做全量信号扫描(模型回溯)。
    与实时监控区分: 不报警/不发声/不入库。"""
    slot = _get_slot()
    if slot is None:
        return jsonify({"ok": False, "error": "未分配有效账户"}), 503
    period = (request.args.get("period") or request.form.get("period") or "day").strip()
    if period not in scan_engine.VALID_PERIODS:
        period = "day"
    start_date = (request.args.get("start") or request.form.get("start") or "").strip()
    end_date = (request.args.get("end") or request.form.get("end") or "").strip()
    if not start_date or not end_date:
        return jsonify({"ok": False, "error": "请同时提供 start 与 end 日期"}), 400
    raw_syms = request.args.get("symbols", "") or request.form.get("symbols", "")
    if raw_syms:
        symbols = [s.strip() for s in raw_syms.split(",") if s.strip()]
    else:
        symbols = [s for s, _, _, _ in _get_main_contracts()][:300]
    raw_products = request.args.get("products", "") or request.form.get("products", "")
    products = [p.strip() for p in raw_products.split(",") if p.strip()] if raw_products else []
    if products:
        symbols = _filter_symbols_by_products(symbols, products)
    rules = None
    raw_rules = request.args.get("rules", "") or request.form.get("rules", "")
    if raw_rules:
        try:
            rules = json.loads(raw_rules)
        except Exception:
            rules = None
    try:
        result = scan_engine.backtest_symbols(
            symbols, slot, period=period, rules=rules,
            start_date=start_date, end_date=end_date,
        )
        return jsonify(result)
    except Exception as e:
        return jsonify({"ok": False, "error": f"回溯失败: {e}"}), 500


def api_scan_multi_stop():
    """停止多周期监控(可指定周期, 缺省全部)。"""
    mon = _get_multi_monitor()
    periods = _parse_periods(request.args.get("periods") or request.form.get("periods")) or None
    status = mon.stop(periods)
    return jsonify({"ok": True, "status": status})


def api_scan_multi_status():
    """返回各周期监控状态。"""
    mon = _get_multi_monitor()
    return jsonify({"ok": True, "running": mon.is_running(), "status": mon.status()})


def _allowed_periods_or_none():
    """当前允许下发/启动的周期并集(模板口径)。返回 None = 不限制(无模板/全空, 回落全集)。

    [2026-10-09 用户裁定] 周期口径统一为"模板并集":
      * 所有模板都没勾某周期 -> 该周期不监控、也不下发;
      * 但凡有一个模板勾了   -> 该周期监控且下发;
      * 返回 None(无模板, 或全部模板都没勾任何周期) -> 调用方按"不限制"处理(兼容旧兜底)。
    """
    try:
        return scan_template_db.monitor_periods()
    except Exception as e:
        print("[监控] 读取模板周期并集失败, 回落不限制:", e)
        return None


def _filter_periods_payload(results, allowed=None):
    """按模板周期并集裁剪 {period: {...}} 载荷, 只保留允许的周期键。

    [2026-10-09 用户裁定] 即使库里/内存里已有某周期信号(历史遗留, 或运行期模板未勾前已起),
    只要当前模板并集里没有该周期, 就不许传给前端。
    """
    if not isinstance(results, dict) or allowed is None:
        return results
    allow = set(allowed)
    return {p: v for p, v in results.items() if p in allow}


def _attach_day_ind(result):
    """把 日MA20/60方向 + BOLL三轨方向(均【日线口径】) 挂到扫描结果行上(2026-10-27 两列)。

    result 兼容两种形态: {"long":[...],"short":[...]} 或 {period: {"long":..,"short":..}}。
    [2026-10-27 定稿] 用户重申原始需求: 两列都是【日线的方向】, 不是数值、不按行周期。
    数据全部来自 future_monitor.pub_day_ind_map(模块级 300s TTL 缓存, 覆盖全模板池;
    缺失的同步现算, 读本地K线仓库毫秒级; 无日线/子合约落 _nodata 哨兵 -> 前端 '—')。
    - day_ma20_dir/ma60_dir: 日线 MA 末根 vs 前根的 slope 方向 -> 前端 '20↑ 60↓'。
    - boll_u/m/l_dir: 日线 BOLL 三轨方向 -> 前端 '上↑ 中↓ 下↓'。
      (曾改为"本行周期口径从首信号取", 但旧信号无字段整列 '—', 且原始需求即日线口径, 故回改)。
    """
    if not isinstance(result, dict):
        return
    lists = []
    if "long" in result or "short" in result:
        lists = [result.get("long"), result.get("short")]
    else:
        for v in result.values():
            if isinstance(v, dict):
                lists.append(v.get("long"))
                lists.append(v.get("short"))
    syms, seen = [], set()
    for lst in lists:
        for it in (lst or []):
            s = (it or {}).get("symbol")
            if s and s not in seen:
                seen.add(s)
                syms.append(s)
    snap = {}
    if syms:
        try:
            from services import future_monitor as _fmm
            snap = _fmm.pub_day_ind_map(syms)
        except Exception:
            snap = {}
    for lst in lists:
        for it in (lst or []):
            if not it:
                continue
            d = snap.get(it.get("symbol"))
            if d and not d.get("_nodata"):
                it["day_ma20_dir"] = d.get("ma20_dir")
                it["day_ma60_dir"] = d.get("ma60_dir")
                it["boll_u_dir"] = d.get("boll_u_dir")
                it["boll_m_dir"] = d.get("boll_m_dir")
                it["boll_l_dir"] = d.get("boll_l_dir")


def _attach_live_change(result):
    """[2026-11-19 方案A] 行级"最新价/涨跌"改实时口径: last_price − 昨结算。

    用户反馈"碳酸锂涨跌对不上": 旧行级涨跌=该行周期末根 bar 收盘−昨结, 不同周期
    bar 收盘时点不同(5m 实时 / 60m 滞后≤60min / quarter-month 落后一整个交易日),
    大波动品种同屏各行涨跌互不一致、且与行情软件对不上。改为统一实时口径后全行一致。
    数据源=_EDGE_IND["quote"](后台 5s 从已有行情槽内存快照刷新, 含 last+昨结),
    请求路径只读内存字典, 零 HTTP/零订阅/零 wait_update —— 性能红线全不碰。
    qmap 未热的 symbol 保持扫描层原口径回落(扫描层 get_quote 每拍自带 last)。
    close 字段不动(落库 close_price/信号上下文依赖 bar 口径); 实时价另挂 live_price。
    """
    if not isinstance(result, dict):
        return
    lists = []
    if "long" in result or "short" in result:
        lists = [result.get("long"), result.get("short")]
    else:
        for v in result.values():
            if isinstance(v, dict):
                lists.append(v.get("long"))
                lists.append(v.get("short"))
    _ensure_edge_ind_prewarm()
    now = time.time()
    with _EDGE_IND["lock"]:
        qmap = dict(_EDGE_IND["quote"])
    for lst in lists:
        for it in (lst or []):
            if not it:
                continue
            ent = qmap.get(it.get("symbol"))
            if not (ent and now - ent[0] < _EDGE_QUOTE_TTL):
                continue
            pre = ent[1] if (ent[1] and ent[1] > 0) else None
            last = ent[2] if (len(ent) > 2 and ent[2] and ent[2] > 0) else None
            if not (pre and last):
                continue
            it["live_price"] = round(last, 4)
            it["change"] = round(last - pre, 4)
            it["change_pct"] = round((last - pre) / pre * 100, 2)


# ============================================================================
# 🔴 [2026-11-09] 幻影信号行补齐 MA60/20 + 日线 MA/BOLL 方向
# ----------------------------------------------------------------------------
# 用户反馈: 幻影金叉/死叉所在行「MA60/20」「日MA20/60」「BOLL方向」三列恒 '—'。
# 根因: ① /api/scan/edge 的 rows 来自 t_scan_edge_signal(只存 close/change_pct),
#       ② 正式信号的日线两列由后端 _attach_day_ind 挂载, 而幻影是【前端 fkMergeEdge
#          合并】的, 发生在后端挂载之后, 完全没走这一步;
#       ③ fkMergeEdge 里 ma60/ma20 更被写死为 null。
# 修法(零表结构变更 / 请求路径零重计算):
#   - 日线两列: 直接复用 _attach_day_ind(内部 pub_day_ind_map 300s 缓存 + 后台预热),
#     与正式信号完全同源同口径。
#   - 本周期 MA60/20: 后台线程按 (symbol,period) 从 K线仓库已收盘窗口现算(与正式信号
#     行级末根同口径), 写 300s 内存缓存; 请求路径只读缓存。冷标的登记即触发预热,
#     1~2 个轮询周期(2~5s)内补齐, 首屏由前端 fkBorrowInd 从同 symbol 正式信号借用。
#
# [2026-11-10] 追加: 幻影行「最新价/涨跌」恒 '—(—)'。
# 根因: ④ detect_edge_signals 构造 item 时只填 close/bar_time/..., 从未算 change_pct,
#       save_edge_signals 于是把 NULL 写进 t_scan_edge_signal —— 实锤全表 2152/2152
#       为 NULL, 不是"偶发丢失/不稳定", 是从来没算过; 表结构里也没有 change(点数)列;
#       ⑤ fkMergeEdge 只挂 change_pct 不挂 change, fkRenderRow 读 item.change 恒 undefined。
# 修法: 不动表结构、不动实时扫描链路 —— 后台线程每 5s 从【已有】行情槽的缓存(纯内存)
#       刷 pre_settlement, API 层用该行自身 close_price 按【昨结算】口径现算
#       change/change_pct(与正式信号 / 期货监控完全同口径), 请求路径只读内存字典。
#       用 close_price 而非 quote.last_price, 保证「显示的价格」与「涨跌」对应同一价。
#       首屏缓存未热时前端 fkBorrowInd 借同 symbol 正式信号行, 后端值一到即优先。
# ============================================================================
_EDGE_IND = {"lock": threading.RLock(), "ma": {}, "quote": {},
             "seen": set(), "on": False, "qon": False}
_EDGE_MA_TTL = 300.0
_EDGE_QUOTE_TTL = 30.0


def _edge_ind_prewarm_loop():
    """后台每 60s 重算所有见过的 (symbol,period) 本周期 MA60/20, 只写内存缓存。"""
    while True:
        try:
            with _EDGE_IND["lock"]:
                keys = sorted(k for k in _EDGE_IND["seen"] if k[0])
            for sym, per in keys:
                ma60 = ma20 = None
                try:
                    from services import scan_store as _sst
                    bars = _sst.load_window(sym, per)
                    if bars is not None and len(bars) >= 60:
                        closes = list(bars["close"])
                        ma60 = _sst._ma_at(closes, len(closes) - 1, 60)
                        ma20 = _sst._ma_at(closes, len(closes) - 1, 20)
                except Exception:
                    pass
                with _EDGE_IND["lock"]:
                    _EDGE_IND["ma"][(sym, per)] = (time.time(), ma60, ma20)
        except Exception:
            pass
        time.sleep(60.0)


def _edge_quote_prewarm_loop():
    """后台每 5s 从【已有】行情槽的缓存刷新昨结算, 供幻影行算涨跌。

    🔴 只用 _get_slot() 读已存在的槽, 绝不 _get_auto_slot()(会建新连接 / 抢监控账户);
    🔴 只读 slot.get_quotes() 内存快照, 不 wait_update / 不 get_quote / 不新建订阅。
    无槽或无行情时静默跳过, 前端 fkBorrowInd 会从同 symbol 正式信号行借用。
    """
    while True:
        try:
            slot = _get_slot()
            if slot is not None:
                cached = slot.get_quotes() or []
                now = time.time()
                qmap = {}
                for q in cached:
                    sym = q.get("symbol") if isinstance(q, dict) else None
                    if not sym:
                        continue
                    try:
                        pre = float(q.get("pre_settlement") or 0)
                    except (TypeError, ValueError):
                        pre = 0.0
                    if pre <= 0:
                        # 个别无昨结算的合约回落昨收(与 market_data._calc_pct_change 同口径)
                        try:
                            pre = float(q.get("pre_close") or 0)
                        except (TypeError, ValueError):
                            pre = 0.0
                    # [2026-11-19 方案A] 行级涨跌改实时口径: qmap 额外缓存实时最新价 last,
                    #   涨跌=last−昨结(与行情软件一致), 不再用"各周期末根 bar 收盘−昨结"。
                    try:
                        last = float(q.get("last_price") or 0)
                    except (TypeError, ValueError):
                        last = 0.0
                    if pre > 0:
                        qmap[sym] = (now, pre, last)
                if qmap:
                    with _EDGE_IND["lock"]:
                        _EDGE_IND["quote"] = qmap
        except Exception:
            pass
        time.sleep(5.0)


def _ensure_edge_ind_prewarm():
    with _EDGE_IND["lock"]:
        need_ma = not _EDGE_IND["on"]
        need_q = not _EDGE_IND["qon"]
        if need_ma:
            _EDGE_IND["on"] = True
        if need_q:
            _EDGE_IND["qon"] = True
    if need_ma:
        threading.Thread(target=_edge_ind_prewarm_loop, daemon=True,
                         name="edge-ind-prewarm").start()
    if need_q:
        threading.Thread(target=_edge_quote_prewarm_loop, daemon=True,
                         name="edge-quote-prewarm").start()


def _attach_edge_ind(rows):
    """给幻影行挂 ma60/ma20(本周期) + 日线两列 + change/change_pct(昨结算口径)。

    请求路径只读内存: 冷标的仅登记, 由后台线程补齐(首屏前端另有借用兜底)。
    """
    if not rows:
        return
    _ensure_edge_ind_prewarm()
    now = time.time()
    with _EDGE_IND["lock"]:
        qmap = dict(_EDGE_IND["quote"])
        for e in rows:
            k = (e.get("symbol"), e.get("period"))
            if k[0] and k not in _EDGE_IND["seen"]:
                _EDGE_IND["seen"].add(k)
            ent = _EDGE_IND["ma"].get(k)
            if ent and now - ent[0] < _EDGE_MA_TTL:
                if ent[1] is not None:
                    e["ma60"] = ent[1]
                if ent[2] is not None:
                    e["ma20"] = ent[2]
    # 涨跌: 用该行自身 close_price 与后台刷新的昨结算现算, 与正式信号/期货监控同口径。
    # 库里 change_pct 历史全 NULL(2152/2152), 故不依赖它; 若未来源头补齐则作回落。
    for e in rows:
        try:
            cv = float(e.get("close")) if e.get("close") is not None else None
        except (TypeError, ValueError):
            cv = None
        if cv is None or cv <= 0:
            continue
        ent = qmap.get(e.get("symbol"))
        pre = ent[1] if (ent and now - ent[0] < _EDGE_QUOTE_TTL and ent[1] > 0) else None
        # [2026-11-19 方案A] 涨跌用实时 last(与行情软件一致); 无 last 回落 bar 收盘口径
        last_p = ent[2] if (ent and len(ent) > 2 and ent[2] and ent[2] > 0) else None
        if pre:
            base = last_p if last_p else cv
            chg = base - pre
            e["change"] = round(chg, 2)
            e["change_pct"] = round(chg / pre * 100, 2)
            if last_p:
                e["live_price"] = last_p   # 前端"最新价"列实时口径优先显示
        elif e.get("change_pct") is not None:
            # 缓存未热但库里有 pct: 由 pct + close 反推点数, 避免点数那半边仍显示 —
            try:
                pct = float(e["change_pct"])
                base = cv * 100.0 / (100.0 + pct) if (100.0 + pct) > 0 else None
                if base and base > 0:
                    e["change"] = round(cv - base, 2)
            except (TypeError, ValueError, ZeroDivisionError):
                pass
    # 日线两列与正式信号同源(300s 缓存 + 后台预热, 请求路径不碰 DB)
    _attach_day_ind({"long": rows, "short": []})


def api_scan_multi_latest():
    """返回【本盘累积】结果(开盘->当前时间, 按触发时间排序)供前端轮询渲染。

    ?period=X 取单周期; ?order=asc 改为从开盘正序(默认 desc 最新在前)。
    盘结束(日盘过15:00 / 夜盘过02:30)自动清空显示, 数据已在库, 到历史回溯查看。
    [2026-10-09] 结果按模板周期并集过滤: 模板没勾的周期不下发(运行期已起也拦掉)。
    """
    mon = _get_multi_monitor()
    period = request.args.get("period", "")
    order = (request.args.get("order", "desc") or "desc").lower()
    sess = mon.session_info()
    allowed = _allowed_periods_or_none()
    if period:
        # 指定单周期也守并集: 模板没勾该周期 -> 直接返回空
        if allowed is not None and period not in set(allowed):
            return jsonify({"ok": True, "period": period, "result": None, "session": sess})
        res = mon.session_latest(period, order=order)
        _attach_day_ind(res)
        _attach_live_change(res)
        return jsonify({"ok": True, "period": period,
                        "result": res,
                        "session": sess})
    results = _filter_periods_payload(mon.session_latest(order=order), allowed)
    _attach_day_ind(results)
    _attach_live_change(results)
    return jsonify({"ok": True, "results": results, "session": sess})


# 🔴 [2026-10-28] today/edge 响应快照缓存(修"盘中点击期货监控 4~10s 才出数据"):
#   盘中扫描引擎判定风暴把 GIL 打满(单核 100%), today/edge 的 DB+计算段每个请求都要
#   排队, 实测同一条 SQL 外部 21ms / app 内 3~8s。页面 2~5s 轮询, TTL 内重复请求直接
#   回内存快照 —— 与 multi/latest 纯内存路径的实测表现(风暴中仍 ≤1.3s)一致。
#   回滚: 对应 TTL 置 0 即恢复每次现算。
_EDGE_HTTP_TTL = 2.0
_EDGE_HTTP_CACHE = {}                     # period -> (ts, payload)
_EDGE_HTTP_LOCK = threading.Lock()
_TODAY_HTTP_TTL = 2.0
_TODAY_HTTP_CACHE = {}                    # (period, order) -> (ts, payload)
_TODAY_HTTP_LOCK = threading.Lock()
# 🔴 [2026-11-13 GIL 长尾治理] 重算单飞锁(不改变 TTL / 实时性 / 响应结构)。
#   旧行为: TTL 过期的瞬间若多个页面轮询请求并发进来, 它们都会判 miss 并各自跑
#   一遍 DB+计算。11-13 cross_trace.log 实锤 09:55:47 一条 TODAY fresh(10.56s)
#   后紧跟 4 条 hit —— 说明确有多个请求同时挤在慢路径上, 把已饱和的 GIL 再放大。
#   改法: miss 后先抢重算锁, 抢到后【再查一次缓存】(前一个请求可能刚写好)命中即
#   返回; 只有真正需要重算的那个请求执行 DB+计算。其余请求最多等一次重算耗时,
#   总 CPU 从 N 份降到 1 份。锁外的 TTL 快查保持不变, 命中路径零开销。
#   回滚: 把两个锁换成 contextlib.nullcontext() 即恢复旧行为。
_EDGE_RECOMPUTE_LOCK = threading.Lock()
_TODAY_RECOMPUTE_LOCK = threading.Lock()


def _edge_cache_lookup(period):
    """TTL 内返回缓存 payload(带 hit 日志), 未命中返回 None。"""
    try:
        with _EDGE_HTTP_LOCK:
            hit = _EDGE_HTTP_CACHE.get(period)
        now = time.time()
        if hit is not None and _EDGE_HTTP_TTL > 0 and now - hit[0] < _EDGE_HTTP_TTL:
            try:
                from services import cross_trace as _ct
                _ct.get_logger().info("EDGE API hit period=%s age=%.2fs rows=%d",
                                      period, now - hit[0], len(hit[1].get("edge", [])))
            except Exception:
                pass
            return hit[1]
    except Exception:
        pass
    return None


def _today_cache_lookup(period, order):
    """TTL 内返回缓存 payload(带 hit 日志), 未命中返回 None。"""
    try:
        with _TODAY_HTTP_LOCK:
            hit = _TODAY_HTTP_CACHE.get((period, order))
        now = time.time()
        if hit is not None and _TODAY_HTTP_TTL > 0 and now - hit[0] < _TODAY_HTTP_TTL:
            try:
                from services import cross_trace as _ct
                _ct.get_logger().info("TODAY API hit period=%s order=%s age=%.2fs",
                                      period, order, now - hit[0])
            except Exception:
                pass
            return hit[1]
    except Exception:
        pass
    return None


def api_scan_edge():
    """【幻影信号】查询(未闭合即报的那批)。

    用户 2026-10-21 裁定: 未闭合 bar 上成立的交叉也要实时放行, 但必须与正式信号
    区分(前端换色 + 标注"幻影金叉/幻影死叉"), 让用户自己判断。
    正式信号(收盘定型)仍走 /api/scan/multi/today; 两边独立展示 —— 幻影叉【不移除】,
    闭合后保留幻影(虚线紫标), 同时正式链路新出真实金叉/死叉(实标), 两者同屏。
    [2026-10-22] 查询窗口从固定 240 分钟改为整个交易日(对齐 trading_day_range),
    避免盘中幻影提前消失。
    [2026-10-28] 2s TTL 响应快照: 盘中扫描引擎判定风暴把 GIL 打满时(单核 100%),
    每个请求都要排队等 DB+计算, 实测同 SQL 外部 21ms / app 内 3~8s。页面本就 2~5s
    轮询, TTL 内的重复请求直接回内存快照(jsonify 毫秒级), 只有 TTL 过后的第一个
    请求付费重算。回滚: _EDGE_HTTP_TTL 置 0 即恢复每次现算。
    """
    period = (request.args.get("period", "") or "").strip() or None
    _hit = _edge_cache_lookup(period)
    if _hit is not None:
        return jsonify(_hit)
    # [2026-11-13] 重算单飞: 只有抢到锁的那个请求真正跑 DB+计算; 其余请求
    #   等锁后重查缓存即命中, 不再各自重复算一遍(TTL/响应结构一字未动)。
    with _EDGE_RECOMPUTE_LOCK:
        _hit = _edge_cache_lookup(period)
        if _hit is not None:
            return jsonify(_hit)
        try:
            from services import scan_store as _sst
            from services import cross_trace as _ct
            # 交易日起点(昨 21:00)作为下界, 与 /multi/today 的交易日视图一致
            try:
                from services import scan_engine as _se
                _start, _end = _se.trading_day_range()
            except Exception:
                _start = None
            _t0 = time.time()
            rows = _sst.query_edge_signals(period=period, since_dt=_start, limit=400)
            # [2026-11-09] 幻影行补齐 MA60/20 + 日MA20/60 + BOLL方向: 只读内存缓存
            _attach_edge_ind(rows)
            _ct.get_logger().info("EDGE API fresh period=%s compute=%.2fs rows=%d with_ma=%d",
                                  period, time.time() - _t0, len(rows),
                                  sum(1 for e in rows if e.get("ma60") is not None))
            payload = {"ok": True, "edge": rows}
            try:
                with _EDGE_HTTP_LOCK:
                    _EDGE_HTTP_CACHE[period] = (time.time(), payload)
            except Exception:
                pass
            return jsonify(payload)
        except Exception as e:
            print(f"[期货K线] 幻影信号查询失败: {e}")
            return jsonify({"ok": False, "error": str(e), "edge": []})


def api_scan_multi_today():
    """【当天(交易日)】信号视图: 库中当天已落库 ∪ 内存实时累积，供「实时」tab 轮询。

    与 /multi/latest 的区别: latest 是"本盘"（收盘即清空），today 覆盖整个交易日
    [前一天21:00, 当天15:00]，休市也看得到当天信号；次日自动切到新交易日。
    [2026-10-09] 结果按模板周期并集过滤: 模板没勾的周期不下发(运行期已起也拦掉)。
    """
    mon = _get_multi_monitor()
    period = request.args.get("period", "")
    order = (request.args.get("order", "desc") or "desc").lower()
    # 🔴 [2026-10-28] 2s TTL 响应快照(见 api_scan_edge 注释): 盘中 GIL 风暴下
    #   重复轮询请求直接回内存快照, 只有 TTL 过后第一个请求付费重算。
    _hit = _today_cache_lookup(period, order)
    if _hit is not None:
        return jsonify(_hit)
    # [2026-11-13] 重算单飞: 见 api_scan_edge 同段注释。锁内二次查缓存,
    #   只有真正需要重算的请求执行 trading_day_view; TTL 与响应结构一字未动。
    with _TODAY_RECOMPUTE_LOCK:
        _hit = _today_cache_lookup(period, order)
        if _hit is not None:
            return jsonify(_hit)
        _t0_today = time.time()
        auto = auto_monitor_state()
        # 2026-09-24 用户需求: 系统无未到期天勤账号 -> 不给看监控数据(列表置空, 前端有提示条)
        if auto.get("no_valid_account"):
            empty = {"ok": True, "period": period or "day", "long": [], "short": [],
                     "stats": {"long_count": 0, "short_count": 0}, "no_valid_account": True}
            if period:
                return _today_json({"ok": True, "period": period, "result": empty, "auto": auto}, period, order)
            return _today_json({"ok": True, "results": {}, "auto": auto}, period, order)
        # [2026-10-09] 周期并集随载荷下发, 前端头部"覆盖 N 周期"直接用, 避免二次读库
        allowed = _allowed_periods_or_none()
        if allowed is not None:
            auto["periods_allowed"] = list(allowed)
        if period:
            if allowed is not None and period not in set(allowed):
                return _today_json({"ok": True, "period": period,
                                    "result": {"long": [], "short": [],
                                               "stats": {"long_count": 0, "short_count": 0}},
                                    "auto": auto}, period, order)
            res = mon.trading_day_view(period, order=order)
            _attach_day_ind(res)
            _attach_live_change(res)
            try:
                from services import cross_trace as _ct
                _ct.get_logger().info("TODAY API fresh period=%s order=%s compute=%.2fs",
                                      period, order, time.time() - _t0_today)
            except Exception:
                pass
            return _today_json({"ok": True, "period": period,
                                "result": res,
                                "auto": auto}, period, order)
        results = _filter_periods_payload(mon.trading_day_view(order=order), allowed)
        _attach_day_ind(results)
        _attach_live_change(results)
        try:
            from services import cross_trace as _ct
            _ct.get_logger().info("TODAY API fresh period=%s order=%s compute=%.2fs",
                                  period, order, time.time() - _t0_today)
        except Exception:
            pass
        return _today_json({"ok": True, "results": results, "auto": auto}, period, order)


def _today_json(payload, period, order):
    """[2026-10-28] today 响应写快照缓存后 jsonify —— 与 api_scan_multi_today 的
    TTL 命中路径配对; 写缓存失败不影响响应(降级为每次现算)。"""
    try:
        if _TODAY_HTTP_TTL > 0:
            with _TODAY_HTTP_LOCK:
                _TODAY_HTTP_CACHE[(period, order)] = (time.time(), payload)
    except Exception:
        pass
    return jsonify(payload)


def api_scan_auto():
    """自动监控状态；?pause=1/0 暂停(到下一交易日)/恢复，?enabled=1/0 切总开关。"""
    raw_e = request.args.get("enabled", request.form.get("enabled"))
    raw_p = request.args.get("pause", request.form.get("pause"))
    if raw_e is None and raw_p is None:
        return jsonify({"ok": True, "auto": auto_monitor_state()})
    enabled = None if raw_e in (None, "") else (str(raw_e).lower() in ("1", "true", "yes", "on"))
    pause = None if raw_p in (None, "") else (str(raw_p).lower() in ("1", "true", "yes", "on"))
    return jsonify({"ok": True, "auto": set_auto_monitor(enabled=enabled, pause=pause)})


def _current_owner():
    """[2026-10-27 模板用户隔离] 从网关 X-Gw-Token 解出当前登录名(uname)作模板归属。

    网关每次转发都带 X-Gw-Token(payload={uid,uname,mod,aud,exp,n}, 见 stock_main
    make_gw_token); 签名/有效期/受众已由 center_client 的 before_request 统一校验,
    这里只解 payload 取身份 —— 不可伪造(改 payload 必然签名不过, 到不了这里)。
    无令牌(本地直连开发)返回 None -> 调用方回落"不过滤"行为, 与隔离前一致。
    """
    try:
        token = request.headers.get('X-Gw-Token', '')
        if not token or '.' not in token:
            return None
        import base64 as _b64
        body = token.split('.', 1)[0]
        import json as _json
        payload = _json.loads(_b64.urlsafe_b64decode(body))
        uname = str(payload.get('uname') or '').strip()
        return uname or None
    except Exception:
        return None


def api_scan_templates():
    """返回扫描规则模板和默认规则 + 用户保存的扫描模板列表。

    [2026-10-27 用户隔离] user_templates 只返回当前网关登录用户的模板
    (无令牌=本地开发时返回全部, 兼容旧行为); 前端模板下拉/并集视图据此自然隔离,
    后台自动监控仍读全部用户模板并集(用户裁定: 监控所有, 传回按用户模板过滤)。
    """
    owner = _current_owner()
    try:
        user_templates = scan_template_db.list_templates(owner=owner)
    except Exception as e:
        user_templates = []
        print(f"[api_scan_templates] 加载用户模板失败: {e}")
    return jsonify({
        "ok": True,
        "default_rules": scan_engine.DEFAULT_RULES,
        "templates": scan_engine.OPTIONAL_RULE_TEMPLATES,
        "user_templates": user_templates,
        "owner": owner or "",
    })


def api_scan_template_save():
    """保存当前扫描配置为一个命名模板。"""
    try:
        name = (request.form.get("name") or request.args.get("name", "")).strip()
        tid = request.form.get("id") or request.args.get("id", "")
        periods = _parse_periods(request.form.get("periods") or request.args.get("periods", ""))
        raw_rules = request.form.get("rules") or request.args.get("rules", "")
        rules = json.loads(raw_rules) if raw_rules else []
        raw_products = request.form.get("products") or request.args.get("products", "")
        products = [p.strip() for p in raw_products.split(",") if p.strip()] if raw_products else []
        pri_raw = request.form.get("priority") or request.args.get("priority")
        priority = None
        if pri_raw is not None and str(pri_raw).strip() != "":
            try:
                priority = int(float(pri_raw))
            except Exception:
                priority = None
        owner = _current_owner()
        # [2026-10-27 隔离] 更新已有模板时校验归属(防改别人的); 本地无令牌跳过
        if tid and str(tid).isdigit() and owner:
            tpl = scan_template_db.load_template(int(tid))
            if tpl and (tpl.get("owner") or "") != owner:
                return jsonify({"ok": False, "error": "无权修改该模板(归属其他用户)"}), 403
        result = scan_template_db.save_template(
            name=name,
            periods=periods,
            rules=rules,
            products=products,
            tid=int(tid) if tid and str(tid).isdigit() else None,
            priority=priority,
            owner=owner,
        )
        return jsonify(result)
    except Exception as e:
        return jsonify({"ok": False, "error": f"保存失败: {e}"}), 500


def api_col_visible():
    """[2026-11-20] 监控实时主表列显示配置: GET 读取, POST 保存(按账号隔离)。"""
    try:
        from services import col_visible as _cv
        owner = _cv.current_owner()
        if request.method == "POST":
            data = request.get_json(force=True, silent=True) or {}
            keys = data.get("cols") if isinstance(data, dict) else None
            _cv.save_visible(owner, "monitor", keys or [])
            return jsonify({"ok": True, "cols": _cv.load_visible(owner, "monitor"), "owner": owner})
        return jsonify({"ok": True, "cols": _cv.load_visible(owner, "monitor"), "owner": owner})
    except Exception as e:
        return jsonify({"ok": False, "cols": [], "error": str(e)}), 500


def api_kline_settings():
    """读取/保存「计算根数 / 取值根数」设置(2026-10-13 用户拍板, 仅期货监控线)。

    GET  -> 返回全量设置 + 校验 + 派生周期换算预览(前端设置卡片直接渲染)
    POST -> 保存(与本模块其它接口同款: GET 也能保存, 兼容前端 form 提交)
    """
    try:
        from services import kline_settings as _ks
        if request.method == "GET" and not (request.args.get("calc_bars") or
                                           request.args.get("take_bars")):
            return jsonify(_ks.describe())

        calc_raw = request.form.get("calc_bars") or request.args.get("calc_bars")
        take_raw = request.form.get("take_bars") or request.args.get("take_bars")
        calc = take = None
        if calc_raw:
            try:
                calc = {k: int(v) for k, v in json.loads(calc_raw).items()}
            except Exception:
                calc = None
        if take_raw:
            try:
                take = {k: int(v) for k, v in json.loads(take_raw).items()}
            except Exception:
                take = None
        if calc is None and take is None:
            return jsonify(_ks.describe())
        out = _ks.set_bars(calc_bars=calc, take_bars=take)
        out["saved"] = True
        return jsonify(out)
    except Exception as e:
        return jsonify({"ok": False, "error": f"保存失败: {e}"}), 500


def api_kline_settings_reset():
    """恢复标准默认值。"""
    try:
        from services import kline_settings as _ks
        out = _ks.set_bars(
            calc_bars={p: _ks.DEFAULT_CALC_BARS[p] for p in _ks.PERIODS},
            take_bars={p: _ks.DEFAULT_TAKE_BARS[p] for p in _ks.PERIODS})
        out["saved"] = True
        return jsonify(out)
    except Exception as e:
        return jsonify({"ok": False, "error": f"恢复失败: {e}"}), 500


def api_scan_template_move(tid):
    """上移/下移模板（调整优先级顺序）。direction=up|down。
    [2026-10-27 隔离] 只在当前用户自己的模板内重排。"""
    try:
        direction = (request.args.get("direction") or request.form.get("direction") or "up").strip()
        return jsonify(scan_template_db.move_template(tid, direction, owner=_current_owner()))
    except Exception as e:
        return jsonify({"ok": False, "error": f"移动失败: {e}"}), 500


def api_scan_template_load(tid):
    """按 ID 加载完整模板。[2026-10-27 隔离] 非本人模板返回 404。"""
    try:
        tpl = scan_template_db.load_template(tid)
        if not tpl:
            return jsonify({"ok": False, "error": "模板不存在"}), 404
        owner = _current_owner()
        if owner and (tpl.get("owner") or "") != owner:
            return jsonify({"ok": False, "error": "模板不存在"}), 404   # 不泄露他人模板存在性
        return jsonify({"ok": True, "template": tpl})
    except Exception as e:
        return jsonify({"ok": False, "error": f"加载失败: {e}"}), 500


def api_scan_template_delete(tid):
    """删除指定模板。[2026-10-27 隔离] 仅能删除本人的模板。"""
    try:
        result = scan_template_db.delete_template(tid, owner=_current_owner())
        return jsonify(result)
    except Exception as e:
        return jsonify({"ok": False, "error": f"删除失败: {e}"}), 500


def api_scan_schedule_save():
    """新增/更新定时爬取任务。
    POST: name, template_id(可空), start_hm(HH:MM), end_hm(HH:MM),
          days(逗号0-6或位掩码), enabled(0/1), sid(可选=更新)。"""
    try:
        name = (request.form.get("name") or request.args.get("name") or "").strip()
        template_id = (request.form.get("template_id") or request.args.get("template_id") or "").strip()
        start_hm = (request.form.get("start_hm") or request.args.get("start_hm") or "09:00").strip()
        end_hm = (request.form.get("end_hm") or request.args.get("end_hm") or "15:00").strip()
        days_raw = (request.form.get("days") or request.args.get("days") or "0,1,2,3,4,5,6").strip()
        enabled = request.form.get("enabled") or request.args.get("enabled")
        sid = (request.form.get("sid") or request.args.get("sid") or "").strip()
        # days 解析: 逗号列表 -> 位掩码(Mon=1<<0); 纯数字 -> 直接用
        days_bit = 127
        if "," in days_raw or " " in days_raw:
            days_bit = 0
            for p in days_raw.replace(" ", "").split(","):
                p = p.strip()
                if p.isdigit():
                    days_bit |= (1 << int(p))
        elif days_raw.isdigit():
            days_bit = int(days_raw)
        en = 1
        if enabled is not None:
            en = 1 if str(enabled) in ("1", "true", "True", "on") else 0
        tid = int(template_id) if template_id else None
        sid_int = int(sid) if sid else None
        result = scan_schedule_db.save_schedule(
            name=name, template_id=tid, start_hm=start_hm, end_hm=end_hm,
            days_bit=days_bit, enabled=en, sid=sid_int
        )
        # 保存后立即评估一次, 让启停即时反映
        try:
            scan_engine._run_schedule_once()
        except Exception:
            pass
        return jsonify(result)
    except Exception as e:
        return jsonify({"ok": False, "error": f"保存失败: {e}"}), 500


def api_scan_schedule_list():
    """返回所有定时任务 + 当前北京时间 + 各任务运行状态。"""
    try:
        scheds = scan_schedule_db.list_schedules()
        running = scan_engine.schedule_status()
        now = None
        try:
            import datetime as _dt
            now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            now = None
        for s in scheds:
            s["running"] = bool(running.get(str(s["id"]), False))
        return jsonify({"ok": True, "schedules": scheds, "now": now})
    except Exception as e:
        return jsonify({"ok": False, "error": f"查询失败: {e}"}), 500


def api_scan_schedule_delete(sid):
    try:
        # 先停掉运行中的 monitor
        try:
            scan_engine._SCHED_MONITORS.pop(int(sid), None)
        except Exception:
            pass
        return jsonify(scan_schedule_db.delete_schedule(sid))
    except Exception as e:
        return jsonify({"ok": False, "error": f"删除失败: {e}"}), 500


def api_scan_schedule_toggle(sid):
    enabled = request.args.get("enabled") or request.form.get("enabled")
    try:
        if enabled is not None:
            result = scan_schedule_db.toggle_schedule(
                sid, 1 if str(enabled) in ("1", "true", "True", "on") else 0)
        else:
            result = scan_schedule_db.toggle_schedule(sid)
        # 立即评估一次, 让启停即时生效
        try:
            scan_engine._run_schedule_once()
        except Exception:
            pass
        return jsonify(result)
    except Exception as e:
        return jsonify({"ok": False, "error": f"切换失败: {e}"}), 500


def api_scan_history():
    """查询历史扫描信号。
    GET 参数:
      start, end: 扫描时间范围(YYYY-MM-DD 或 YYYY-MM-DD HH:MM)
      period: 周期(day/60m/30m/15m/5m/1m)
      symbol: 合约代码(模糊匹配 symbol/real_symbol)
      side: long/short
      signal_type: 信号类型(macd_golden/macd_death/top_divergence/...)
      limit, offset: 分页
    """
    start = request.args.get("start", "")
    end = request.args.get("end", "")
    period = request.args.get("period", "")
    symbol = request.args.get("symbol", "")
    side = request.args.get("side", "")
    signal_type = request.args.get("signal_type", "")
    limit = request.args.get("limit", type=int) or 200
    offset = request.args.get("offset", type=int) or 0
    limit = max(1, min(1000, int(limit)))
    offset = max(0, int(offset))
    try:
        result = scan_history_db.query_history(
            start=start, end=end, period=period, symbol=symbol,
            side=side, signal_type=signal_type, limit=limit, offset=offset
        )
        return jsonify({"ok": True, **result})
    except Exception as e:
        return jsonify({"ok": False, "error": f"查询失败: {e}", "trace": traceback.format_exc()}), 500


def api_scan_history_stats():
    """统计聚合: 在同样筛选条件下返回汇总与分布(供历史复盘页统计看板)。"""
    start = request.args.get("start", "")
    end = request.args.get("end", "")
    period = request.args.get("period", "")
    symbol = request.args.get("symbol", "")
    side = request.args.get("side", "")
    signal_type = request.args.get("signal_type", "")
    try:
        stats = scan_history_db.query_stats(
            start=start, end=end, period=period, symbol=symbol,
            side=side, signal_type=signal_type
        )
        return jsonify({"ok": True, **stats})
    except Exception as e:
        return jsonify({"ok": False, "error": f"统计失败: {e}", "trace": traceback.format_exc()}), 500


def scan_settings_page():
    """悬浮监控模板设置页（单独模块）。

    在这里集中管理扫描模板：新建/编辑/复制/删除，以及调整优先级（↑/↓）。
    模板按 (priority DESC, create_time DESC) 排序，即“级别高的、后创建的放前面”。
    悬浮面板只显示模板名，指标/周期设置在面板内折叠；完整编辑在此页完成。
    """
    # [2026-11-26 用户裁定] 去掉 1分钟: 后台 AUTO_MONITOR_PERIODS 早已不含 1m,
    #   界面再留勾选项只会让人以为监控 1m; 两处(悬浮面板/模板设置页)同步移除。
    _porder = ["5m", "15m", "30m", "60m", "day", "week", "month", "quarter"]
    _pchecks = ""
    for _pk in _porder:
        _pc = PERIODS.get(_pk)
        if not _pc:
            continue
        _pchecks += '<label class="fk-set-pchk"><input type="checkbox" class="fk-period-cb" value="%s">%s</label>' % (_pk, _pc["label"])

    # 品种白名单：按交易所分组生成勾选列表（代码格式 EX.PC，如 CZCE.MA）
    _EX_LABELS = {"SHFE": "上期所", "INE": "上期能源", "DCE": "大商所",
                  "CZCE": "郑商所", "GFEX": "广期所", "CFFEX": "中金所"}
    _ex_order = ["SHFE", "INE", "DCE", "CZCE", "GFEX", "CFFEX"]
    _prod_groups = {}
    try:
        for _sym, _ex, _pc, _nm in _get_main_contracts():
            _prod_groups.setdefault(_ex, []).append((_pc, _nm))
    except Exception:
        _prod_groups = {}
    _products_html = '<div class="fk-set-prod-scroll">'
    for _ex in _ex_order:
        if _ex not in _prod_groups:
            continue
        _ex_label = _EX_LABELS.get(_ex, _ex)
        _products_html += ('<div class="fk-set-prod-group" data-ex="%s">'
                           '<label class="fk-set-prod-ex"><input type="checkbox" class="fk-prod-ex-cb" onchange="fkToggleEx(this)"> %s</label>'
                           '<div class="fk-set-prod-items">' % (_ex, _ex_label))
        for _pc, _nm in sorted(_prod_groups[_ex], key=lambda kv: kv[1]):
            _code = "%s.%s" % (_ex, _pc)
            _products_html += ('<label class="fk-set-prod-item"><input type="checkbox" class="fk-prod-cb" value="%s"> %s</label>' % (_code, _nm))
        _products_html += '</div></div>'
    for _ex in _prod_groups:
        if _ex in _ex_order:
            continue
        _products_html += ('<div class="fk-set-prod-group" data-ex="%s">'
                           '<label class="fk-set-prod-ex"><input type="checkbox" class="fk-prod-ex-cb" onchange="fkToggleEx(this)"> %s</label>'
                           '<div class="fk-set-prod-items">' % (_ex, _ex))
        for _pc, _nm in sorted(_prod_groups[_ex], key=lambda kv: kv[1]):
            _code = "%s.%s" % (_ex, _pc)
            _products_html += ('<label class="fk-set-prod-item"><input type="checkbox" class="fk-prod-cb" value="%s"> %s</label>' % (_code, _nm))
        _products_html += '</div></div>'
    _products_html += '</div>'

    page = (
        '<!DOCTYPE html><html lang="zh"><head><meta charset="UTF-8"><title>期货监控 · 模板设置</title>'
        + _FK_STYLE
        + '''<style>
      :root{--bg:#0b1120;--surface:#111827;--surface2:#1b2538;--border:#1e2d4a;--text:#e6edf7;--muted:#94a3b8;--accent:#38bdf8;--accent2:#f472b6;--violet:#c084fc;--up:#ef4444;--down:#19c37d;}
      .fk-set-wrap{max-width:1400px;margin:0 auto;padding:18px;color:var(--text)}
      .fk-set-head{display:flex;align-items:center;gap:14px;flex-wrap:wrap;margin-bottom:16px}
      .fk-set-back{padding:5px 12px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:6px;text-decoration:none;font-size:13px}
      .fk-set-back:hover{border-color:var(--accent);color:var(--accent)}
      .fk-set-head h2{margin:0;font-size:18px}
      .fk-set-hint{color:var(--muted);font-size:12px}
      .fk-set-tabbar{display:flex;gap:4px;margin:0 0 16px;border-bottom:1px solid var(--border)}
      .fk-set-tab{padding:9px 20px;background:transparent;border:none;border-bottom:2px solid transparent;color:var(--muted);font-size:14px;font-weight:600;cursor:pointer;transition:color .15s,border-color .15s}
      .fk-set-tab:hover{color:var(--text)}
      .fk-set-tab.active{color:var(--accent);border-bottom-color:var(--accent)}
      .fk-set-panel{display:block}
      .fk-set-grid{display:grid;grid-template-columns:minmax(260px,300px) minmax(420px,1fr) minmax(200px,260px);gap:16px;align-items:start}
      .fk-set-card{background:#0b1220;border:1px solid var(--border);border-radius:10px;overflow:hidden}
      .fk-set-card-title{padding:10px 14px;background:#0d1524;border-bottom:1px solid var(--border);font-size:13px;font-weight:600;color:var(--text);display:flex;align-items:center;gap:10px}
      .fk-set-card-title .fk-set-add{margin-left:auto;padding:4px 12px;font-size:12px;font-weight:600;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:5px;cursor:pointer}
      .fk-set-card-title .fk-set-add:hover{border-color:var(--accent);color:var(--accent);background:#16273a}
      .fk-set-row.active{background:#132033;box-shadow:inset 3px 0 0 var(--accent)}
      .fk-set-list{padding:8px}
      .fk-set-empty{padding:24px;text-align:center;color:var(--muted);font-size:13px}
      .fk-set-row{display:flex;align-items:center;gap:10px;padding:10px 12px;border-bottom:1px solid #16202e}
      .fk-set-row:last-child{border-bottom:none}
      .fk-set-row-order{display:flex;flex-direction:column;gap:2px;flex:none}
      .fk-set-row-order button{width:24px;height:20px;font-size:11px;line-height:1;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:4px;cursor:pointer}
      .fk-set-row-order button:hover{border-color:var(--accent);color:var(--accent)}
      .fk-set-row-main{flex:1;min-width:0;cursor:pointer}
      .fk-set-row-name{font-size:14px;font-weight:600;color:var(--text);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
      .fk-set-row-meta{font-size:11px;color:var(--muted);margin-top:2px}
      .fk-set-row-acts{display:flex;gap:6px;flex:none}
      .fk-set-row-acts .mini{padding:4px 10px;font-size:12px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:5px;cursor:pointer}
      .fk-set-row-acts .mini:hover{border-color:var(--accent);color:var(--accent)}
      .fk-set-row-acts .mini.danger:hover{border-color:#ef4444;color:#ef4444}
      .fk-set-edit-body{padding:14px}
      .fk-set-edit-body label{display:block;margin:12px 0 5px;font-size:12px;color:var(--muted)}
      .fk-set-edit-body input[type=text],.fk-set-edit-body input:not([type]){width:100%;padding:7px 10px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:5px;font-size:13px;box-sizing:border-box}
      .fk-set-periods{display:flex;flex-wrap:wrap;gap:8px}
      .fk-set-periods .fk-set-pchk{display:inline-flex;align-items:center;gap:4px;font-size:13px;color:var(--text);cursor:pointer}
      .fk-scan-rules{padding:8px;background:#0b1220;border:1px solid #16202e;border-radius:6px;margin-top:6px;max-height:none;overflow:auto}
      .fk-set-edit-actions{display:flex;gap:10px;margin-top:16px}
      .fk-set-edit-actions button{padding:8px 18px;border-radius:6px;font-size:13px;font-weight:600;cursor:pointer;border:none}
      #fkSetSaveBtn{background:var(--accent);color:#05101c}
      .fk-set-edit-actions .ghost{background:#13202f;border:1px solid #2a3a4d;color:var(--text)}
      .fk-set-edit-actions .ghost:hover{border-color:var(--accent);color:var(--accent)}
      .fk-set-msg{margin-top:10px;font-size:12px;color:#ef4444;min-height:16px}
      .fk-set-msg.ok{color:#19c37d}
      /* K线根数设置卡片：整行全宽突出，低于阈值只标黄不拦截(用户 2026-10-13 裁定) */
      .fk-set-grid>.fk-set-card.fk-kls-card{grid-column:1 / -1}
      .fk-kls-card .fk-set-card-title .fk-kls-badge{margin-left:auto;padding:3px 12px;font-size:11px;font-weight:600;color:#05101c;background:var(--accent);border-radius:20px}
      .fk-kls-intro{padding:12px 14px;background:#0d1524;border-bottom:1px solid var(--border);font-size:12px;line-height:1.95;color:var(--muted)}
      .fk-kls-intro b{color:var(--text)}
      .fk-kls-intro .hl{color:#f59e0b}
      table.fk-kls-table{width:100%;border-collapse:collapse;font-size:13px;margin:0}
      table.fk-kls-table thead th{padding:11px 14px;text-align:left;color:var(--text);font-weight:600;background:#0d1524;border-bottom:2px solid var(--accent)}
      table.fk-kls-table tbody td{padding:10px 14px;border-bottom:1px solid var(--border);vertical-align:middle}
      table.fk-kls-table tbody tr:hover{background:#0d1524}
      .fk-kls-per{font-weight:600;color:var(--text)}
      .fk-kls-per small{color:var(--muted);font-weight:400;margin-left:4px}
      .fk-kls-input{display:flex;align-items:center;gap:8px}
      table.fk-kls-table input[type=number]{width:92px;padding:8px 8px;background:var(--surface2,#1f2937);border:1px solid var(--border,#27344f);color:var(--text);border-radius:6px;font-size:13px;text-align:center}
      table.fk-kls-table input.warn{color:#f59e0b;border-color:#f59e0b;box-shadow:inset 0 0 0 1px #f59e0b}
      .fk-kls-unit{color:var(--muted);font-size:11px;white-space:nowrap}
      .fk-kls-warncell{font-size:11px;color:#94a3b8;line-height:1.6}
      .fk-kls-warncell .bad{color:#f59e0b;display:block;margin-top:4px}
      .fk-kls-q{position:relative;display:inline-block;width:15px;height:15px;line-height:14px;text-align:center;border:1px solid var(--muted);border-radius:50%;color:var(--muted);font-size:10px;cursor:help;margin-left:5px;user-select:none;vertical-align:middle}
      .fk-kls-q:hover{color:var(--accent);border-color:var(--accent)}
      .fk-kls-q .fk-kls-tip{display:none;position:absolute;left:18px;top:-6px;width:300px;background:#1f2937;border:1px solid var(--border);border-radius:6px;padding:10px 12px;color:var(--text);font-size:11px;line-height:1.7;z-index:50;box-shadow:0 8px 22px rgba(0,0,0,.5);font-weight:400;text-align:left;white-space:normal}
      .fk-kls-q:hover .fk-kls-tip{display:block}
      .fk-kls-actions{padding:13px 14px;display:flex;gap:10px;align-items:center;background:#0b1220;border-top:1px solid var(--border)}
      .fk-kls-actions button{padding:8px 18px;border-radius:6px;font-size:13px;font-weight:600;cursor:pointer;border:none;background:var(--accent);color:#05101c}
      .fk-kls-actions .ghost{background:#13202f;border:1px solid #2a3a4d;color:var(--text)}
      .fk-kls-actions .ghost:hover{border-color:var(--accent);color:var(--accent)}
      .fk-kls-warnbox{margin:0;padding:12px 14px;background:#1a1407;border-top:1px solid #3a2a08;font-size:11px;color:#f59e0b;line-height:1.8}
      .fk-set-prod-scroll{max-height:calc(100vh - 200px);overflow-y:auto;padding:10px 12px}
      .fk-set-prod-group{margin-bottom:10px}
      .fk-set-prod-ex{display:flex;align-items:center;gap:6px;font-size:13px;font-weight:600;color:var(--text);margin-bottom:5px;cursor:pointer}
      .fk-set-prod-items{display:grid;grid-template-columns:1fr;gap:4px 8px;padding-left:8px}
      .fk-set-prod-item{display:flex;align-items:center;gap:4px;font-size:12px;color:var(--muted);cursor:pointer;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
      .fk-set-prod-item:hover{color:var(--text)}
      .fk-set-prod-item input{flex:none}
      .fk-set-prod-hint{font-size:11px;color:var(--muted);padding:8px 12px;border-bottom:1px solid #16202e}
      @media(max-width:1260px){.fk-set-grid{grid-template-columns:minmax(260px,300px) 1fr}}
      @media(max-width:1260px){.fk-set-grid>.fk-set-card.fk-kls-card{grid-column:1 / -1;max-height:none}}
      @media(max-width:880px){.fk-set-grid{grid-template-columns:1fr}}
      @media(max-width:880px){.fk-set-grid>.fk-set-card.fk-kls-card{grid-column:auto;max-height:none}}
    </style></head><body>
    <div class="fk-set-wrap">
      <div class="fk-set-head">
        <a class="fk-set-back" id="fkSetBack" href="#">← 返回行情</a>
        <h2>悬浮监控 · 模板设置</h2>
        <span class="fk-set-hint">设置好的模板带优先级，级别高的、后创建的排在前面；悬浮面板只显示模板名，指标/周期在面板内折叠</span>
      </div>
      <div class="fk-set-tabbar">
        <button type="button" class="fk-set-tab active" data-tab="tpl" onclick="fkSetTab('tpl')">模板设置</button>
        <button type="button" class="fk-set-tab" data-tab="kls" onclick="fkSetTab('kls')">数据限制</button>
      </div>
      <div class="fk-set-panel" id="fkTabTpl">
      <div class="fk-set-grid">
        <div class="fk-set-card">
          <div class="fk-set-card-title">模板列表（按优先级）<button class="fk-set-add" onclick="fkSetNew()" title="新建一个空白模板">＋ 新增</button></div>
          <div id="fkSetList" class="fk-set-list">加载中…</div>
        </div>
        <div class="fk-set-card">
          <div class="fk-set-card-title"><span id="fkSetEditTitle">新建模板</span></div>
          <div class="fk-set-edit-body">
            <label>模板名称</label>
            <input id="fkSetName" type="text" placeholder="如 MACD超短盘前扫描">
            <label>监控周期</label>
            <div class="fk-set-periods" id="fkSetPeriods">'''
        + _pchecks
        + '''</div>
            <label>指标规则（勾选并填参数，与悬浮面板一致）</label>
            <div class="fk-scan-rules" id="fkScanRules">加载规则…</div>
            <div class="fk-set-edit-actions">
              <button id="fkSetSaveBtn" onclick="fkSetSave()">保存模板</button>
              <button class="ghost" onclick="fkSetNew()">清空新建</button>
            </div>
            <div id="fkSetMsg" class="fk-set-msg"></div>
          </div>
        </div>
        <div class="fk-set-card">
          <div class="fk-set-card-title">监控品种（勾选=只监控这些）</div>
          <div class="fk-set-prod-hint">默认不勾=监控全部主力合约</div>
          <div id="fkSetProducts">''' + _products_html + '''</div>
        </div>
      </div>
      </div>
      <div class="fk-set-panel" id="fkTabKls" style="display:none">
      <div class="fk-set-card fk-kls-card">
          <div class="fk-set-card-title">K线根数设置<span class="fk-kls-badge">信号计算口径</span></div>
          <div class="fk-kls-intro" id="fkKlsNote">加载中…</div>
          <table class="fk-kls-table">
            <thead><tr>
              <th style="width:150px">周期</th>
              <th style="width:210px">计算根数<span class="fk-kls-q" id="fkKlsQCalc">?<span class="fk-kls-tip" id="fkKlsTipCalc"></span></span></th>
              <th style="width:210px">取值根数<span class="fk-kls-q" id="fkKlsQTake">?<span class="fk-kls-tip" id="fkKlsTipTake"></span></span></th>
              <th>实际可用 / 说明</th>
            </tr></thead>
            <tbody id="fkKlsBody"><tr><td colspan="4" style="color:#94a3b8">加载中…</td></tr></tbody>
          </table>
          <div class="fk-kls-actions">
            <button onclick="fkKlsSave()">保存根数设置</button>
            <button class="ghost" onclick="fkKlsReset()">恢复默认</button>
            <span id="fkKlsMsg" class="fk-set-msg"></span>
          </div>
          <div class="fk-kls-warnbox" id="fkKlsWarn"></div>
        </div>
      </div>
    </div>
    <script>
    var FK_SCAN={rules:[]};
    var FK_SET_EDIT_ID=null;
    function fkSetTab(name){
      document.querySelectorAll('.fk-set-tab').forEach(function(b){ b.classList.toggle('active', b.getAttribute('data-tab')===name); });
      var t=document.getElementById('fkTabTpl'), k=document.getElementById('fkTabKls');
      if(t) t.style.display=(name==='tpl')?'':'none';
      if(k) k.style.display=(name==='kls')?'':'none';
      if(name==='kls' && typeof fkKlsLoad==='function') fkKlsLoad();
    }
    function fkApiBase(){
      var p=location.pathname;
      var i=p.indexOf('/futureskline/');
      return i>=0 ? p.substring(0,i)+'/futureskline/' : '/futureskline/';
    }
    function fkHtml(s){return String(s).replace(/[&<>]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;'}[c];});}
    function fkSyncMacdBandFromRules(){}
    function fkRenderScanRules(){
      var h='';
      FK_SCAN.rules.forEach(function(r,i){
        var checked=r.enabled?'checked':'';
        h+='<div class="fk-scan-rule">';
        h+='<input type="checkbox" id="fkRule_'+i+'" data-idx="'+i+'" '+checked+'>';
        h+='<span class="fk-rule-name">'+fkHtml(r.name)+'</span>';
        h+='<span class="fk-rule-params">';
        if(r.type==='macd_cross'){
          var zl=(r.params.zero_line!=null)?r.params.zero_line:'0';
          var th=(r.params.threshold!=null)?r.params.threshold:'';
          var op=(r.params.op!=null)?r.params.op:'gt';
          var ip=r.indicator_params||{};
          var macd_fast=(ip.fast!=null)?ip.fast:12;
          var macd_slow=(ip.slow!=null)?ip.slow:26;
          var macd_signal=(ip.signal!=null)?ip.signal:9;
          h+='<label title="MACD快线周期(默认12)">快线</label><input type="number" data-key="indicator_fast" value="'+macd_fast+'" style="width:42px">';
          h+='<label title="MACD慢线周期(默认26)">慢线</label><input type="number" data-key="indicator_slow" value="'+macd_slow+'" style="width:42px">';
          h+='<label title="MACD信号周期(DEA, 默认9)">信号</label><input type="number" data-key="indicator_signal" value="'+macd_signal+'" style="width:42px">';
          h+='<label title="零线(DIF/DEA基准): 默认0">零线</label><input type="number" step="0.1" data-key="zero_line" value="'+zl+'" placeholder="0">';
          h+='<select data-key="op" title="比较算子">'+
               '<option value="gt"'+((op==='gt')?' selected':'')+'>大于 &gt;</option>'+
               '<option value="ge"'+((op==='ge')?' selected':'')+'>&ge; 大于等于</option>'+
               '<option value="lt"'+((op==='lt')?' selected':'')+'>小于 &lt;</option>'+
               '<option value="le"'+((op==='le')?' selected':'')+'>&le; 小于等于</option>'+
             '</select>';
          h+='<label title="比较阈值: 留空=不过滤(显示全部金/死叉)">阈值</label><input type="number" step="0.1" data-key="threshold" value="'+th+'" placeholder="留空=全部">';
          var tmn=(r.params.trend_ma_n!=null)?r.params.trend_ma_n:60;
          var tlkb=(r.params.trend_lookback!=null)?r.params.trend_lookback:10;
          var tmode=(r.params.trend_mode!=null)?r.params.trend_mode:'match';
          h+='<label title="趋势判定均线周期(慢速)">趋势均线</label><input type="number" data-key="trend_ma_n" value="'+tmn+'" style="width:42px">';
          h+='<label title="趋势判定窗口">趋势窗口</label><input type="number" data-key="trend_lookback" value="'+tlkb+'" style="width:42px">';
          h+='<select data-key="trend_mode" title="交叉与趋势判定模式">'+
               '<option value="trend"'+((tmode==='trend')?' selected':'')+'>趋势驱动</option>'+
               '<option value="match"'+((tmode==='match')?' selected':'')+'>方向匹配</option>'+
             '</select>';
        }
        if(r.type==='ma_cross'){
          var ipm=r.indicator_params||{};
          var maF=(ipm.fast!=null)?ipm.fast:5;
          var maS=(ipm.slow!=null)?ipm.slow:10;
          var mth=(r.params.threshold!=null)?r.params.threshold:'';
          var mtmn=(r.params.trend_ma_n!=null)?r.params.trend_ma_n:60;
          var mtlkb=(r.params.trend_lookback!=null)?r.params.trend_lookback:30;
          var mtmode=(r.params.trend_mode!=null)?r.params.trend_mode:'match';
          h+='<span style="color:#854f0b;font-size:12px">[仅日线]</span>';
          h+='<label title="MA快线周期(默认5)">快线</label><input type="number" data-key="indicator_fast" value="'+maF+'" style="width:42px">';
          h+='<label title="MA慢线周期(默认10)">慢线</label><input type="number" data-key="indicator_slow" value="'+maS+'" style="width:42px">';
          h+='<label title="防缠绕阈值(%): 交叉处两线间距百分比须≥该值才算有效交叉; 留空/0=不过滤。默认0.3, 平底启动首金叉间距天然偏小, 过严会漏底部信号">防缠绕%</label><input type="number" step="0.1" data-key="threshold" value="'+mth+'" placeholder="0=全部">';
          h+='<label title="趋势判定均线周期(慢速, 默认60)">趋势均线</label><input type="number" data-key="trend_ma_n" value="'+mtmn+'" style="width:42px">';
          h+='<label title="趋势判定窗口根数(默认30)">趋势窗口</label><input type="number" data-key="trend_lookback" value="'+mtlkb+'" style="width:42px">';
          h+='<select data-key="trend_mode" title="方向匹配=上穿+上升算金叉/下穿+下降算死叉(默认); 趋势驱动=上升中任一交叉算金叉">'+
               '<option value="match"'+((mtmode==='match')?' selected':'')+'>方向匹配</option>'+
               '<option value="trend"'+((mtmode==='trend')?' selected':'')+'>趋势驱动</option>'+
             '</select>';
        }
        if(r.type==='kdj_cross'){
          var ipk=r.indicator_params||{};
          var kn=(ipk.n!=null)?ipk.n:9;
          var km1=(ipk.m1!=null)?ipk.m1:3;
          var km2=(ipk.m2!=null)?ipk.m2:3;
          var kz=(r.params.zero_line!=null)?r.params.zero_line:'50';
          var kth=(r.params.threshold!=null)?r.params.threshold:'';
          var kop=(r.params.op!=null)?r.params.op:'gt';
          var ktmn=(r.params.trend_ma_n!=null)?r.params.trend_ma_n:60;
          var ktlkb=(r.params.trend_lookback!=null)?r.params.trend_lookback:30;
          var ktmode=(r.params.trend_mode!=null)?r.params.trend_mode:'match';
          h+='<label title="KDJ的RSV周期(默认9)">N</label><input type="number" data-key="indicator_n" value="'+kn+'" style="width:42px">';
          h+='<label title="K平滑系数(默认3)">K值</label><input type="number" data-key="indicator_m1" value="'+km1+'" style="width:42px">';
          h+='<label title="D平滑系数(默认3)">D值</label><input type="number" data-key="indicator_m2" value="'+km2+'" style="width:42px">';
          h+='<label title="零线(KDJ中轴, 默认50)">零线</label><input type="number" step="1" data-key="zero_line" value="'+kz+'" placeholder="50">';
          h+='<select data-key="op" title="比较算子">'+
               '<option value="gt"'+((kop==='gt')?' selected':'')+'>大于 &gt;</option>'+
               '<option value="ge"'+((kop==='ge')?' selected':'')+'>≥ 大于等于</option>'+
               '<option value="lt"'+((kop==='lt')?' selected':'')+'>小于 &lt;</option>'+
               '<option value="le"'+((kop==='le')?' selected':'')+'>≤ 小于等于</option>'+
             '</select>';
          h+='<label title="比较阈值: 对 (K-零线) 做该比较; 留空=不过滤(报全部交叉, 默认)">阈值</label><input type="number" step="1" data-key="threshold" value="'+kth+'" placeholder="留空=全部">';
          h+='<label title="趋势判定均线周期(慢速, 默认60)">趋势均线</label><input type="number" data-key="trend_ma_n" value="'+ktmn+'" style="width:42px">';
          h+='<label title="趋势判定窗口根数(默认30)">趋势窗口</label><input type="number" data-key="trend_lookback" value="'+ktlkb+'" style="width:42px">';
          h+='<select data-key="trend_mode" title="方向匹配=上穿+上升算金叉/下穿+下降算死叉(默认); 趋势驱动=上升中任一交叉算金叉">'+
               '<option value="match"'+((ktmode==='match')?' selected':'')+'>方向匹配</option>'+
               '<option value="trend"'+((ktmode==='trend')?' selected':'')+'>趋势驱动</option>'+
             '</select>';
        }
        if(r.type==='boll'){
          var ipb=r.indicator_params||{};
          var bn=(ipb.n!=null)?ipb.n:20, bp=(ipb.p!=null)?ipb.p:20, bk=(ipb.k!=null)?ipb.k:2;
          h+='<label title="BOLL统计周期N(默认20)">N</label><input type="number" data-key="indicator_n" value="'+bn+'" style="width:42px">';
          h+='<label title="BOLL中轨均线周期P(默认20; 0=同N)">P</label><input type="number" data-key="indicator_p" value="'+bp+'" style="width:42px">';
          h+='<label title="BOLL标准差倍数M(默认2)">M</label><input type="number" step="0.1" data-key="indicator_k" value="'+bk+'" style="width:42px">';
        }
        if(r.type!=='macd_cross' && r.type!=='ma_cross' && r.type!=='kdj_cross' && r.type!=='boll' && r.params && r.params.threshold!=null) h+='<label>阈值</label><input type="number" step="1" data-key="threshold" value="'+r.params.threshold+'">';
        if(r.type!=='boll' && r.params && r.params.recent_bars!=null) h+='<label>近N根</label><input type="number" data-key="recent_bars" value="'+r.params.recent_bars+'">';
        if(r.type!=='boll' && r.params && r.params.n!=null) h+='<label>周期</label><input type="number" data-key="n" value="'+r.params.n+'">';
        h+='</span></div>';
      });
      var box=document.getElementById('fkScanRules');
      if(box) box.innerHTML=h||'暂无规则';
    }
    function fkCollectRules(){
      var rules=[];
      FK_SCAN.rules.forEach(function(r,i){
        var cb=document.getElementById('fkRule_'+i);
        var rule=JSON.parse(JSON.stringify(r)); rule.enabled=cb&&cb.checked;
        var row=cb?cb.parentElement:null;
        if(row){
          if(!rule.indicator_params) rule.indicator_params={};
          var inputs=row.querySelectorAll('input[data-key], select[data-key]');
          inputs.forEach(function(inp){
            var k=inp.getAttribute('data-key'), v=inp.value;
            if(k.indexOf('indicator_')===0){
              var ik=k.substring(10);
              rule.indicator_params[ik]= (v==='')?null:(v.indexOf('.')>=0?parseFloat(v):parseInt(v,10));
            } else {
              if(inp.tagName==='SELECT'){ rule.params[k]=v; }
              else if(v===''){ rule.params[k]=null; }
              else if(v.indexOf('.')>=0) rule.params[k]=parseFloat(v); else rule.params[k]=parseInt(v,10);
            }
          });
        }
        rules.push(rule);
      });
      return rules;
    }
    function fkSetSelectedPeriods(){
      var cbs=document.querySelectorAll('#fkSetPeriods .fk-period-cb');
      var out=[];
      cbs.forEach(function(cb){ if(cb.checked) out.push(cb.value); });
      return out;
    }
    function fkCollectProducts(){
      var out=[];
      document.querySelectorAll('.fk-prod-cb:checked').forEach(function(cb){ out.push(cb.value); });
      return out;
    }
    function fkSetApplyProducts(tpl){
      var pMap={}; (tpl.products||[]).forEach(function(p){ pMap[p]=true; });
      document.querySelectorAll('.fk-prod-cb').forEach(function(cb){ cb.checked=!!pMap[cb.value]; });
      // 同步更新交易所级全选框
      document.querySelectorAll('.fk-set-prod-group').forEach(function(g){
        var items=g.querySelectorAll('.fk-prod-cb');
        var checked=g.querySelectorAll('.fk-prod-cb:checked');
        var exCb=g.querySelector('.fk-prod-ex-cb');
        if(exCb) exCb.checked = items.length>0 && checked.length===items.length;
      });
    }
    function fkToggleEx(cb){
      var g=cb.closest('.fk-set-prod-group'); if(!g) return;
      g.querySelectorAll('.fk-prod-cb').forEach(function(item){ item.checked=cb.checked; });
    }
    function fkSetApplyTemplate(tpl){
      if(!tpl||!tpl.rules) return;
      var pMap={}; (tpl.periods||[]).forEach(function(p){pMap[p]=true;});
      document.querySelectorAll('#fkSetPeriods .fk-period-cb').forEach(function(cb){ cb.checked=!!pMap[cb.value]; });
      fkSetApplyProducts(tpl);
      var ruleMap={}; (tpl.rules||[]).forEach(function(r){ruleMap[r.id]=r;});
      FK_SCAN.rules.forEach(function(r,i){
        if(ruleMap[r.id]){ FK_SCAN.rules[i]=ruleMap[r.id]; delete ruleMap[r.id]; }
      });
      Object.keys(ruleMap).forEach(function(k){ FK_SCAN.rules.push(ruleMap[k]); });
      fkRenderScanRules();
    }
    function fkSetMsg(msg,ok){ var m=document.getElementById('fkSetMsg'); if(!m)return; m.textContent=msg; m.className='fk-set-msg'+(ok?' ok':''); }
    // [2026-10-09 用户裁定] 顶部「＋ 新增」按钮 + 原"清空新建"按钮 统一走本函数:
    // 进入【新增模式】——编辑面板清空(名称/周期/规则/品种全不勾), 标题回到"新建模板",
    // 列表高亮取消。保存时因 FK_SET_EDIT_ID=null 会新建而非覆盖。
    function fkSetNew(){
      FK_SET_EDIT_ID=null;
      var n=document.getElementById('fkSetName'); if(n)n.value='';
      var t=document.getElementById('fkSetEditTitle'); if(t)t.textContent='新建模板';
      var sb=document.getElementById('fkSetSaveBtn'); if(sb)sb.textContent='保存模板';
      // 周期全不勾
      document.querySelectorAll('#fkSetPeriods .fk-period-cb').forEach(function(cb){cb.checked=false;});
      // 品种/交易所全不勾
      document.querySelectorAll('.fk-prod-cb').forEach(function(cb){cb.checked=false;});
      document.querySelectorAll('.fk-prod-ex-cb').forEach(function(cb){cb.checked=false;});
      // 规则回到"默认规则集"且全部不勾(还原成新建态, 不残留上一个模板的规则与参数)
      if(FK_SCAN.defaultRules) fkSetRenderRules(FK_SCAN.defaultRules);
      fkSetMarkActive(null);
      fkSetMsg('新增模板：填写后点「保存模板」',true);
    }
    // 列表高亮当前正在编辑的模板(新增模式下不高亮任何行)
    function fkSetMarkActive(tid){
      document.querySelectorAll('#fkSetList .fk-set-row').forEach(function(row){
        row.classList.toggle('active', String(tid)===row.getAttribute('data-id'));
      });
    }
    // 用一份完整规则集重渲染规则区(新增模式复位用)
    function fkSetRenderRules(rules){
      FK_SCAN.rules = rules||[];
      fkRenderScanRules();
    }
    function fkSetReset(){ fkSetNew(); }
    function fkSetRenderList(tpls){
      var box=document.getElementById('fkSetList'); if(!box)return;
      if(!tpls.length){ box.innerHTML='<div class="fk-set-empty">暂无模板，右侧新建一个</div>'; return; }
      var h='';
      tpls.forEach(function(t){
        var act=(FK_SET_EDIT_ID!=null&&String(FK_SET_EDIT_ID)===String(t.id))?' active':'';
        h+='<div class="fk-set-row'+act+'" data-id="'+t.id+'">'
          +'<div class="fk-set-row-order">'
            +'<button title="上移" onclick="fkSetMove('+t.id+',\\'up\\')">↑</button>'
            +'<button title="下移" onclick="fkSetMove('+t.id+',\\'down\\')">↓</button>'
          +'</div>'
          +'<div class="fk-set-row-main" onclick="fkSetEdit('+t.id+')" title="点击载入该模板到编辑面板">'
            +'<div class="fk-set-row-name">'+fkHtml(t.name)+'</div>'
            +'<div class="fk-set-row-meta">优先级 '+t.priority+' · 更新 '+(t.update_time||'')+'</div>'
          +'</div>'
          +'<div class="fk-set-row-acts">'
            +'<button class="mini" onclick="fkSetEdit('+t.id+')">编辑</button>'
            +'<button class="mini" onclick="fkSetCopy('+t.id+')">复制</button>'
            +'<button class="mini danger" onclick="fkSetDelete('+t.id+')">删除</button>'
          +'</div></div>';
      });
      box.innerHTML=h;
    }
    function fkSetInit(){
      var b=document.getElementById('fkSetBack'); if(b) b.href=fkApiBase();
      fetch(fkApiBase()+'api/scan/templates').then(function(r){return r.json();}).then(function(d){
        if(!d.ok){ var b=document.getElementById('fkSetList'); if(b)b.innerHTML='<div class="fk-set-empty">加载失败</div>'; return; }
        FK_SCAN.defaultRules=d.default_rules||[];   // [2026-10-09] 存一份"未编辑"基线, 供新增模式复位
        FK_SCAN.rules=FK_SCAN.defaultRules.concat(d.templates||[]);
        fkRenderScanRules();
        var tpls=d.user_templates||[];
        fkSetRenderList(tpls);
        // [2026-10-09 用户裁定] 默认进来直接编辑【第一个模板】, 不再停在空的新建面板。
        // 列表按 (priority DESC, create_time DESC) 排序, tpls[0] 就是优先级最高的那条。
        if(tpls.length){ fkSetEdit(tpls[0].id); }
        else { fkSetNew(); }   // 一个模板都没有 -> 停在新增面板
      }).catch(function(e){ var b=document.getElementById('fkSetList'); if(b)b.innerHTML='<div class="fk-set-empty">加载失败:'+e+'</div>'; });
    }
    function fkSetEdit(tid){
      fetch(fkApiBase()+'api/scan/template/load/'+tid).then(function(r){return r.json();}).then(function(d){
        if(!d.ok){ fkSetMsg('加载失败:'+(d.error||''),false); return; }
        var t=d.template;
        FK_SET_EDIT_ID=t.id;
        var n=document.getElementById('fkSetName'); if(n)n.value=t.name||'';
        var ti=document.getElementById('fkSetEditTitle'); if(ti)ti.textContent='编辑：'+(t.name||'');
        var sb=document.getElementById('fkSetSaveBtn'); if(sb)sb.textContent='保存修改';
        fkSetApplyTemplate(t);
        fkSetMarkActive(t.id);   // [2026-10-09] 列表高亮跟随当前编辑对象
        fkSetMsg('已载入模板，改完点保存',true);
      }).catch(function(e){ fkSetMsg('加载异常:'+e,false); });
    }
    function fkSetCopy(tid){
      fetch(fkApiBase()+'api/scan/template/load/'+tid).then(function(r){return r.json();}).then(function(d){
        if(!d.ok){ fkSetMsg('复制失败',false); return; }
        var t=d.template;
        FK_SET_EDIT_ID=null;
        var n=document.getElementById('fkSetName'); if(n)n.value=(t.name||'')+' 副本';
        var ti=document.getElementById('fkSetEditTitle'); if(ti)ti.textContent='新建模板（从副本）';
        var sb=document.getElementById('fkSetSaveBtn'); if(sb)sb.textContent='保存模板';
        fkSetApplyTemplate(t);
        fkSetMarkActive(null);   // 副本属新增态, 不高亮任何现有模板
        fkSetMsg('已复制为副本，改完点保存即新建',true);
      }).catch(function(e){ fkSetMsg('复制异常:'+e,false); });
    }
    function fkSetSave(){
      var n=document.getElementById('fkSetName'); var name=n?n.value.trim():'';
      if(!name){ fkSetMsg('请填写模板名称',false); return; }
      var periods=fkSetSelectedPeriods();
      var rules=fkCollectRules();
      var products=fkCollectProducts();
      var body='name='+encodeURIComponent(name)+'&periods='+encodeURIComponent(periods.join(','))+'&rules='+encodeURIComponent(JSON.stringify(rules));
      if(products.length) body+='&products='+encodeURIComponent(products.join(','));
      if(FK_SET_EDIT_ID!=null) body+='&id='+encodeURIComponent(FK_SET_EDIT_ID);
      fetch(fkApiBase()+'api/scan/template/save',{method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},body:body})
        .then(function(r){return r.json();}).then(function(d){
          if(!d.ok){ fkSetMsg('保存失败:'+(d.error||''),false); return; }
          FK_SET_EDIT_ID=(d.id!=null)?d.id:FK_SET_EDIT_ID;
          var ti=document.getElementById('fkSetEditTitle'); if(ti)ti.textContent='编辑：'+(d.name||name);
          fkSetMsg('已保存：'+(d.name||name),true);
          fkSetReloadList();
        }).catch(function(e){ fkSetMsg('保存异常:'+e,false); });
    }
    // pickFirst: true 时重载完自动载入首个模板(删除当前模板后自动落到新的第一条)。
    // 注意 fkSetEdit 是异步的, 这里不做等待——它自己会 render 面板与高亮。
    function fkSetReloadList(pickFirst){
      fetch(fkApiBase()+'api/scan/templates').then(function(r){return r.json();}).then(function(d){
        if(!d.ok) return;
        var tpls=d.user_templates||[];
        fkSetRenderList(tpls);
        if(pickFirst){
          if(tpls.length){ fkSetEdit(tpls[0].id); }
          else { fkSetNew(); }
        }
      }).catch(function(){});
    }
    function fkSetMove(tid,dir){
      fetch(fkApiBase()+'api/scan/template/move/'+tid+'?direction='+dir,{method:'POST'}).then(function(r){return r.json();}).then(function(d){
        if(!d.ok){ fkSetMsg('移动失败:'+(d.error||''),false); return; }
        fkSetReloadList();
      }).catch(function(e){ fkSetMsg('移动异常:'+e,false); });
    }
    function fkSetDelete(tid){
      if(!confirm('确定删除该模板吗？')) return;
      fetch(fkApiBase()+'api/scan/template/delete/'+tid,{method:'POST'}).then(function(r){return r.json();}).then(function(d){
        if(!d.ok){ fkSetMsg('删除失败:'+(d.error||''),false); return; }
        var wasEditing = (FK_SET_EDIT_ID===tid);
        fkSetReloadList(wasEditing);   // 删掉正在编辑的那条 -> 自动载入新的首个模板
        fkSetMsg('已删除',true);
      }).catch(function(e){ fkSetMsg('删除异常:'+e,false); });
    }
    // ===== K线根数设置(计算根数 / 取值根数) =====
    // 2026-10-13 用户拍板: 计算根数=取多少根算指标; 取值根数=最近N根已收盘内出现状态就记录。
    // 低于45根只数字标黄, 不拦截(仍可保存)。
    var FK_KLS=null;
    function fkKlsMarkWarn(el){
      var minc=(FK_KLS&&FK_KLS.min_calc_bars)||45;
      var v=parseInt(el.value,10);
      var bad=(isNaN(v)||v<1);
      if(el.classList.contains('fk-kls-calc')) bad=bad||(v<minc);
      el.classList.toggle('warn',bad);
    }
    // 日/周/月/季 计算根数互相联动换算(用户 2026-10-13 拍板④-2):
    //   1 根该周期 ≈ 多少根日线(与 kline_settings._DERIVED_DAY_FACTOR 同口径)
    var FK_KLS_DERIVED = {day:1, week:5, month:21, quarter:63};
    function fkKlsSync(el){
      var p = el.getAttribute('data-p');
      if(!(p in FK_KLS_DERIVED)){ fkKlsMarkWarn(el); return; }   // 分钟级不参与联动
      var v = parseInt(el.value,10);
      if(isNaN(v) || v < 1){ fkKlsMarkWarn(el); return; }
      var dayVal = v * FK_KLS_DERIVED[p];                          // 折算成"日线根数"作基准
      document.querySelectorAll('.fk-kls-calc').forEach(function(inp){
        var tp = inp.getAttribute('data-p');
        if(!(tp in FK_KLS_DERIVED) || tp === p) return;            // 跳过分钟级与自身
        var tv = Math.max(1, Math.round(dayVal / FK_KLS_DERIVED[tp]));
        inp.value = tv;
        fkKlsMarkWarn(inp);
      });
      fkKlsMarkWarn(el);
    }
    function fkKlsRender(d){
      FK_KLS=d;
      var minc=d.min_calc_bars||45;
      var note=document.getElementById('fkKlsNote');
      if(note){
        note.innerHTML='<b>计算根数</b>：从K线仓库取多少根 bar 去算指标，低于 <b>'+minc+'</b> 根时 MACD 处于种子期，可能产生假金叉/假死叉 —— 数字会<span class="hl">标黄</span>，仍可保存。'
          +'<br><b>取值根数</b>：算完后，最近 N 根内出现状态就记录该信号（每周期一个值）。';
      }
      var tc=document.getElementById('fkKlsTipCalc'), tt=document.getElementById('fkKlsTipTake');
      if(tc) tc.textContent=(d.hints&&d.hints.calc)||'';
      if(tt) tt.textContent=(d.hints&&d.hints.take)||'';
      var body=document.getElementById('fkKlsBody');
      if(!body) return;
      if(!(d.items&&d.items.length)){
        body.innerHTML='<tr><td colspan="4" style="color:#94a3b8">暂无数据</td></tr>';
        return;
      }
      body.innerHTML=d.items.map(function(it){
        var cw=(it.calc_check&&it.calc_check.warnings)||[];
        var tw=(it.take_check&&it.take_check.warnings)||[];
        var w=cw.concat(tw);
        var note2='';
        if(it.preview) note2=fkHtml(it.preview.hint);
        if(it.eff_calc_bars<minc){
          note2='<span style="color:#f59e0b">实际仅 '+it.eff_calc_bars+' 根，不足 '+minc+' 根，该周期不出信号</span>';
        }
        return '<tr>'
          +'<td><span class="fk-kls-per">'+fkHtml(it.label)+'</span>'+(it.derived?'<small>(派生)</small>':'')+'</td>'
          +'<td><div class="fk-kls-input"><input type="number" min="1" step="1" class="fk-kls-calc'+(cw.length?' warn':'')+'" data-p="'+it.period+'" value="'+it.calc_bars+'" oninput="fkKlsSync(this)"><span class="fk-kls-unit">根</span></div></td>'
          +'<td><div class="fk-kls-input"><input type="number" min="1" step="1" class="fk-kls-take" data-p="'+it.period+'" value="'+it.take_bars+'" oninput="fkKlsMarkWarn(this)"><span class="fk-kls-unit">根</span></div></td>'
          +'<td class="fk-kls-warncell">'+note2+(w.length?'<span class="bad">'+fkHtml(w[0])+'</span>':'')+'</td>'
          +'</tr>';
      }).join('');
      var wn=document.getElementById('fkKlsWarn');
      if(wn){
        wn.textContent='周/月/季由日线重采样：周≈日线÷5，月≈日线÷21，季≈日线÷63；'
          +'月线需日线≥945 根才够 '+minc+' 根门槛。日/周/月/季任一改动会自动联动换算。';
      }
    }
    function fkKlsCollect(){
      var calc={},take={};
      document.querySelectorAll('.fk-kls-calc').forEach(function(el){
        var v=parseInt(el.value,10); if(!isNaN(v)&&v>0) calc[el.getAttribute('data-p')]=v;
      });
      document.querySelectorAll('.fk-kls-take').forEach(function(el){
        var v=parseInt(el.value,10); if(!isNaN(v)&&v>0) take[el.getAttribute('data-p')]=v;
      });
      return {calc_bars:calc,take_bars:take};
    }
    function fkKlsMsg(txt,ok){
      var el=document.getElementById('fkKlsMsg');
      if(!el) return;
      el.textContent=txt;
      el.className=ok?'fk-set-msg ok':'fk-set-msg';
    }
    function fkKlsSave(){
      var p=fkKlsCollect();
      var body=new URLSearchParams();
      body.set('calc_bars',JSON.stringify(p.calc_bars));
      body.set('take_bars',JSON.stringify(p.take_bars));
      fetch(fkApiBase()+'api/kline/settings',{method:'POST',
        headers:{'Content-Type':'application/x-www-form-urlencoded'},body:body.toString()})
        .then(function(r){return r.json();})
        .then(function(d){
          if(d&&d.ok!==false){ fkKlsRender(d); fkKlsMsg('已保存，下一轮扫描生效',true); }
          else { fkKlsMsg('保存失败:'+((d&&d.error)||''),false); }
        }).catch(function(e){ fkKlsMsg('保存异常:'+e,false); });
    }
    function fkKlsReset(){
      if(!confirm('恢复标准默认值？')) return;
      fetch(fkApiBase()+'api/kline/settings/reset',{method:'POST'})
        .then(function(r){return r.json();})
        .then(function(d){
          if(d&&d.ok!==false){ fkKlsRender(d); fkKlsMsg('已恢复默认',true); }
          else { fkKlsMsg('恢复失败:'+((d&&d.error)||''),false); }
        }).catch(function(e){ fkKlsMsg('恢复异常:'+e,false); });
    }
    function fkKlsLoad(){
      fetch(fkApiBase()+'api/kline/settings')
        .then(function(r){return r.json();})
        .then(function(d){ if(d&&d.ok!==false) fkKlsRender(d); })
        .catch(function(e){ console.error('加载根数设置失败',e); });
    }
    fkSetInit();
    fkKlsLoad();
    </script>
    </body></html>'''
    )
    return page


def scan_history_page():
    """历史复盘查询页面。"""
    today = datetime.now().strftime("%Y-%m-%d")
    yesterday = (datetime.now() - pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    opts = '<option value="">全部周期</option>'
    for k, v in PERIODS.items():
        opts += f'<option value="{html.escape(k)}">{html.escape(v["label"])}</option>'
    side_opts = '<option value="">全部方向</option><option value="long">多头</option><option value="short">空头</option>'
    type_opts = '<option value="">全部类型</option>'
    for t, n in (
        ("macd_golden", "MACD金叉"), ("macd_death", "MACD死叉"),
        ("ma_golden", "MA5/10金叉"), ("ma_death", "MA5/10死叉"),
        ("kdj_golden", "KDJ金叉"), ("kdj_death", "KDJ死叉"),
        ("top_divergence", "顶背离"), ("bottom_divergence", "底背离"),
        ("rsi_oversold", "RSI超卖"), ("rsi_overbought", "RSI超买"),
        ("kdj_oversold", "KDJ超卖"), ("kdj_overbought", "KDJ超买"),
        ("boll_lower", "BOLL下轨"), ("boll_upper", "BOLL上轨"),
        ("cci_oversold", "CCI超卖"), ("cci_overbought", "CCI超买"),
        ("vol_ratio", "量比异动"), ("obv_high", "OBV新高"), ("wvad_positive", "WVAD转正"), ("vroc", "量变动速率"),
    ):
        type_opts += f'<option value="{html.escape(t)}">{html.escape(n)}</option>'

    page = '''<!DOCTYPE html><html lang="zh"><head><meta charset="UTF-8"><title>期货监控 · 信号历史复盘</title>'''
    page += _OPT_SPECIAL_STYLE + short_term_quant._SQ_STYLE + _FK_STYLE
    page += '''<style>
      .fk-hist-wrap{max-width:1600px;margin:0 auto;padding:18px}
      .fk-hist-filters{display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin-bottom:16px;padding:14px;background:#0b1220;border:1px solid var(--border);border-radius:8px}
      .fk-hist-filters label{color:var(--muted);font-size:13px}
      .fk-hist-filters input,.fk-hist-filters select{padding:6px 10px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:5px;font-size:13px}
      .fk-hist-filters button{padding:6px 16px;background:var(--accent);color:#05101c;border:none;border-radius:5px;font-weight:600;cursor:pointer;font-size:13px}
      .fk-hist-count{color:var(--muted);font-size:13px;margin-bottom:10px}
      .fk-hist-table{width:100%;border-collapse:collapse;font-size:13px;color:var(--text)}
      .fk-hist-table th{padding:10px;background:#0d1524;border-bottom:1px solid var(--border);color:var(--muted);font-weight:600;text-align:left}
      .fk-hist-table td{padding:9px 10px;border-bottom:1px solid #16202e;vertical-align:middle}
      .fk-hist-table tr:hover{background:#111d2b}
      .fk-hist-side{font-weight:700}
      .fk-hist-side.long{color:var(--up)}
      .fk-hist-side.short{color:var(--down)}
      .fk-hist-change{font-variant-numeric:tabular-nums}
      .fk-hist-change.up{color:#ff4d4f}
      .fk-hist-change.down{color:#19c37d}
      .fk-hist-change .pct{font-weight:600}
      .fk-hist-change .pts{color:var(--muted);font-size:11px}
      .fk-hist-empty{text-align:center;color:var(--muted);padding:40px}
      .fk-hist-pagination{display:flex;gap:10px;align-items:center;margin-top:14px}
      .fk-hist-pagination button{padding:5px 12px;background:#13202f;border:1px solid #2a3a4d;color:var(--text);border-radius:5px;cursor:pointer}
      .fk-hist-pagination button:disabled{opacity:.4;cursor:not-allowed}
      .fk-stats-title{font-size:14px;color:var(--text);font-weight:600;margin:6px 0 10px}
      .fk-stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin-bottom:14px}
      .fk-stat-card{background:#0d1524;border:1px solid var(--border);border-radius:10px;padding:14px 16px}
      .fk-stat-card .v{font-size:26px;font-weight:700;color:var(--text)}
      .fk-stat-card .l{font-size:12px;color:var(--muted);margin-top:4px}
      .fk-stat-card.long .v{color:var(--up)}
      .fk-stat-card.short .v{color:var(--down)}
      .fk-dist{background:#0b1220;border:1px solid var(--border);border-radius:10px;padding:14px 16px;margin-bottom:14px}
      .fk-dist h4{margin:0 0 10px;font-size:13px;color:var(--muted);font-weight:600}
      .fk-dist-row{display:flex;align-items:center;gap:8px;margin:5px 0;font-size:12px}
      .fk-dist-row .name{width:96px;color:var(--text);flex:none;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
      .fk-dist-bar{height:14px;background:#13202f;border-radius:3px;overflow:hidden;flex:1}
      .fk-dist-bar > i{display:block;height:100%;background:var(--accent)}
      .fk-dist-row .cnt{width:48px;text-align:right;color:var(--muted)}
    </style></head><body>
    <div class="fk-hist-wrap">
      <div class="page-title">监控信号历史复盘</div>
      <div class="page-sub">按扫描时间、周期、合约、方向、信号类型筛选历次扫描命中的信号</div>
      <div class="fk-hist-filters">
        <label>开始</label><input type="datetime-local" id="hStart" value="''' + yesterday + '''T00:00">
        <label>结束</label><input type="datetime-local" id="hEnd" value="''' + today + '''T23:59">
        <label>周期</label><select id="hPeriod">''' + opts + '''</select>
        <label>合约</label><input type="text" id="hSymbol" placeholder="代码/名称" style="width:120px">
        <label>方向</label><select id="hSide">''' + side_opts + '''</select>
        <label>类型</label><select id="hType">''' + type_opts + '''</select>
        <button onclick="fkHistQuery(0)">查询</button>
        <a class="fk-scan-history" href="." style="margin-left:auto">← 返回行情</a>
      </div>
      <div class="fk-stats-title">统计看板（按上方筛选条件聚合）</div>
      <div class="fk-stats" id="hStatCards"></div>
      <div class="fk-dist"><h4>按周期分布</h4><div id="hDistPeriod"></div></div>
      <div class="fk-dist"><h4>按信号类型分布</h4><div id="hDistType"></div></div>
      <div class="fk-dist"><h4>按日期分布</h4><div id="hDistDay"></div></div>
      <div class="fk-hist-count" id="hCount">点击查询加载数据</div>
      <div id="hTableWrap"><div class="fk-hist-empty">请选择条件并点击查询</div></div>
      <div class="fk-hist-pagination" id="hPage"></div>
    </div>
    <script>
    var FK_H={limit:50,offset:0,total:0};
    /* [2026-10-30] 触发时间统一格式化(与主页面 futures_kline_page 同名函数保持一致):
       日/周/月/季=MM-DD; 分钟级=HH:MM(去秒); 零点时间戳兜底转月日; 短格式原样。 */
    function fkFmtTrigTime(t, period){
      t=String(t||'');
      if(!t) return '';
      var m=t.match(/^(\d{4})-(\d{1,2})-(\d{1,2})[ T](\d{1,2}):(\d{2})(?::\d{2})?/);
      if(!m) return t;
      var md=('0'+m[2]).slice(-2)+'-'+('0'+m[3]).slice(-2);
      var hi=period && ('|day|week|month|quarter|').indexOf('|'+period+'|')>=0;
      if(hi) return md;
      if(m[4]==='00'&&m[5]==='00') return md;
      return ('0'+m[4]).slice(-2)+':'+m[5];
    }
    function fkApiBase(){
      var p=location.pathname;
      var i=p.indexOf('/futureskline/');
      return i>=0 ? p.substring(0,i)+'/futureskline/' : '/futureskline/';
    }
    function fkHistQuery(offset){
      FK_H.offset=offset||0;
      fkHistStats();
      var qs='start='+encodeURIComponent(document.getElementById('hStart').value)
        +'&end='+encodeURIComponent(document.getElementById('hEnd').value)
        +'&period='+encodeURIComponent(document.getElementById('hPeriod').value)
        +'&symbol='+encodeURIComponent(document.getElementById('hSymbol').value)
        +'&side='+encodeURIComponent(document.getElementById('hSide').value)
        +'&signal_type='+encodeURIComponent(document.getElementById('hType').value)
        +'&limit='+FK_H.limit+'&offset='+FK_H.offset;
      fetch(fkApiBase()+'api/scan/history?'+qs).then(function(r){return r.json();}).then(function(d){
        if(!d.ok){document.getElementById('hTableWrap').innerHTML='<div class="fk-hist-empty">查询失败:'+(d.error||'')+'</div>'; return;}
        FK_H.total=d.total;
        document.getElementById('hCount').textContent='共 '+d.total+' 条 (显示第 '+(FK_H.offset+1)+'-'+(FK_H.offset+d.rows.length)+' 条)';
        if(!d.rows.length){document.getElementById('hTableWrap').innerHTML='<div class="fk-hist-empty">无数据</div>'; fkHistPage(); return;}
        var html='<table class="fk-hist-table"><thead><tr><th>扫描时间</th><th>周期</th><th>合约</th><th>方向</th><th>信号类型</th><th>触发时间</th><th>最新价</th><th>涨跌幅</th><th>MA60/20</th></tr></thead><tbody>';
        d.rows.forEach(function(r){
          var tt=r.trigger_time||'';
          // [2026-10-30] 统一走 fkFmtTrigTime(分钟=HH:MM 去秒, 日/周/月/季=MM-DD)
          var timeHtml=fkFmtTrigTime(tt, r.period)||'-';
          var closeVal=r.close_price!=null?r.close_price:r.close;
          var chgVal=r.change, pctVal=r.change_pct;
          var sig=r.signal||{};
          var priceHtml=(closeVal!=null&&!isNaN(closeVal))?Number(closeVal).toFixed(2):'-';
          var changeHtml='—', pctHtml='—';
          if(chgVal!=null&&!isNaN(chgVal)){ var sg=chgVal>0?'+':''; changeHtml=sg+Number(chgVal).toFixed(2); }
          if(pctVal!=null&&!isNaN(pctVal)){ var sg=pctVal>0?'+':''; pctHtml=sg+Number(pctVal).toFixed(2)+'%'; }
          // [2026-11-19 用户需求] 涨跌幅按实际涨跌正负着色(涨红跌绿), 不按多空方向。
          var _chg = (pctVal!=null&&!isNaN(pctVal))?pctVal:((chgVal!=null&&!isNaN(chgVal))?chgVal:null);
          var chgCls = (_chg==null)?'':(_chg>0?'up':(_chg<0?'down':''));
          html+='<tr><td>'+(r.scan_time||'-')+'</td><td>'+(r.period||'-')+'</td><td>'+(r.display_name||r.real_symbol||r.symbol)+'<br><span style="color:#94a3b8;font-size:11px">'+(r.real_symbol||r.symbol)+'</span></td><td class="fk-hist-side '+(r.side||'')+'">'+(r.side==='long'?'多头':'空头')+'</td><td>'+(r.rule_name||r.signal_type)+'</td><td>'+timeHtml+'</td><td>'+priceHtml+'</td><td class="fk-hist-change '+chgCls+'"><div class="pct">'+pctHtml+'</div><div class="pts">('+changeHtml+')</div></td><td>'+fkMaTags(closeVal, sig.ma60, sig.ma20)+'</td></tr>';
        });
        html+='</tbody></table>';
        document.getElementById('hTableWrap').innerHTML=html;
        fkHistPage();
      }).catch(function(e){document.getElementById('hTableWrap').innerHTML='<div class="fk-hist-empty">请求异常:'+e+'</div>';});
    }
    function fkHistStats(){
      var qs='start='+encodeURIComponent(document.getElementById('hStart').value)
        +'&end='+encodeURIComponent(document.getElementById('hEnd').value)
        +'&period='+encodeURIComponent(document.getElementById('hPeriod').value)
        +'&symbol='+encodeURIComponent(document.getElementById('hSymbol').value)
        +'&side='+encodeURIComponent(document.getElementById('hSide').value)
        +'&signal_type='+encodeURIComponent(document.getElementById('hType').value);
      fetch(fkApiBase()+'api/scan/history/stats?'+qs).then(function(r){return r.json();}).then(function(d){
        if(!d.ok) return;
        var cards=[
          {l:'总信号数',v:d.total},
          {l:'多头',v:d.long_count,c:'long'},
          {l:'空头',v:d.short_count,c:'short'},
          {l:'涉及合约',v:d.distinct_symbols}
        ];
        document.getElementById('hStatCards').innerHTML=cards.map(function(c){
          return '<div class="fk-stat-card '+(c.c||'')+'"><div class="v">'+(c.v||0)+'</div><div class="l">'+c.l+'</div></div>';
        }).join('');
        fkRenderDist('hDistPeriod', d.by_period||[], function(x){return x.period;});
        fkRenderDist('hDistType', d.by_type||[], function(x){return x.name;});
        fkRenderDist('hDistDay', d.by_day||[], function(x){return x.day;});
      }).catch(function(e){});
    }
    function fkRenderDist(id, arr, nameFn){
      var box=document.getElementById(id);
      if(!box) return;
      if(!arr||!arr.length){box.innerHTML='<div class="fk-hist-empty" style="padding:14px">无数据</div>';return;}
      var max=Math.max.apply(null, arr.map(function(x){return x.cnt;}));
      box.innerHTML=arr.map(function(x){
        var pct=max>0?Math.round(x.cnt/max*100):0;
        return '<div class="fk-dist-row"><span class="name" title="'+fkHistEsc(nameFn(x))+'">'+fkHistEsc(nameFn(x))+'</span><span class="fk-dist-bar"><i style="width:'+pct+'%"></i></span><span class="cnt">'+x.cnt+'</span></div>';
      }).join('');
    }
    function fkHistEsc(s){return String(s==null?'':s).replace(/[&<>]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;'}[c];});}
    function fkHistPage(){
      var total=FK_H.total, limit=FK_H.limit, off=FK_H.offset;
      var pages=Math.ceil(total/limit)||1;
      var cur=Math.floor(off/limit)+1;
      var html='<button '+(off>0?'':'disabled')+' onclick="fkHistQuery('+(off-limit)+')">上一页</button>';
      html+='<span style="color:var(--muted);font-size:13px">第 '+cur+' / '+pages+' 页</span>';
      html+='<button '+((off+limit)<total?'':'disabled')+' onclick="fkHistQuery('+(off+limit)+')">下一页</button>';
      document.getElementById('hPage').innerHTML=html;
    }
    fkHistStats();
    </script></body></html>'''
    return page


def serve_static(filename):
    return send_from_directory(_STATIC_DIR, filename)


# [2026-10-29, 11-02 v3] 期货监控合约列"临期合约[剩余天数(红)]": 全量品种前缀 -> {d:剩余天数, u:临期合约短码}。
# 数据源 t_option_expiry(期权日历同步入库), 代码与天数同源; 零额外行情订阅; 1h 模块级缓存, 一次 GROUP BY 查询。
_OPT_DAYS_CACHE = {"ts": 0.0, "data": {}}
_OPT_DAYS_TTL = 3600


def _get_opt_days_map():
    now = time.time()
    if now - _OPT_DAYS_CACHE["ts"] > _OPT_DAYS_TTL:
        try:
            _OPT_DAYS_CACHE["data"] = futures_db.get_option_expiry_days_map() or {}
        except Exception as e:
            print("[optdays] load fail:", repr(e))  # 失败保留旧缓存, 下一小时重试
        _OPT_DAYS_CACHE["ts"] = now
    return _OPT_DAYS_CACHE["data"]


def api_optdays():
    resp = jsonify({"code": 0, "data": _get_opt_days_map()})
    resp.headers["Cache-Control"] = "max-age=600"
    return resp


_MACD_STATE_CACHE = {}                 # period -> (ts, rows)
_MACD_STATE_LOCK = threading.Lock()
_MACD_STATE_TTL = 15.0                 # 状态以收盘 bar 为准变化慢, 15s 缓存足够; 弹窗 30s 自刷


def _macd_state_rows(period):
    """[2026-11-03] 当前金叉/死叉状态: 每品种最近一次 macd_golden vs macd_death,
    trigger_time 较晚者即当前状态(金叉中/死叉中)。

    数据源 t_scan_signal_history(K线仓库 bar 收盘定型信号, trigger_time=bar_time 幂等) ——
    纯查询零计算, 不碰行情/扫描链路。只保留当前监控池(_monitor_symbols)内的品种,
    防已移出模板的陈旧行混入。返回 [{symbol, display_name, state, trigger_time, close, change_pct}]
    按 trigger_time 倒序。"""
    now = time.time()
    with _MACD_STATE_LOCK:
        hit = _MACD_STATE_CACHE.get(period)
        if hit and now - hit[0] < _MACD_STATE_TTL:
            return hit[1]
    latest_raw = []
    detail = {}
    try:
        conn = futures_db.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT symbol, signal_type, MAX(trigger_time) "
                    "FROM t_scan_signal_history "
                    "WHERE period=%s AND signal_type IN ('macd_golden','macd_death') "
                    "AND trigger_time IS NOT NULL "
                    "GROUP BY symbol, signal_type", (period,))
                latest_raw = cur.fetchall() or []
            # 触发行明细(close/change_pct): 按 (symbol,signal_type,trigger_time) 精确回查
            if latest_raw:
                conds = " OR ".join(["(symbol=%s AND signal_type=%s AND trigger_time=%s)"] * len(latest_raw))
                args = [period]
                for _s, _t, _mt in latest_raw:
                    args += [_s, _t, _mt]
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT symbol, signal_type, trigger_time, close_price, change_pct "
                        "FROM t_scan_signal_history WHERE period=%s AND (" + conds + ")", args)
                    for _r in cur.fetchall():
                        detail[(_r[0], _r[1], _r[2])] = _r
        finally:
            conn.close()
    except Exception as e:
        print("[macd_state] 查询失败:", repr(e))
        return []
    latest = {}
    for _s, _t, _mt in latest_raw:
        _prev = latest.get(_s)
        if _prev is None or _mt > _prev[1]:
            latest[_s] = (_t, _mt)
    # 名称映射(KQ.m@EX.pc -> 品种中文+"主连"), 与监控页 display_name 同口径
    names = {}
    try:
        for _sym, _ex, _pc, _nm in _get_main_contracts():
            names[_sym] = f"{_nm}主连"
    except Exception:
        pass
    pool = None
    try:
        pool = set(_monitor_symbols() or [])
    except Exception:
        pool = None
    rows = []
    for _s, (_t, _mt) in latest.items():
        if pool is not None and _s not in pool:
            continue
        _d = detail.get((_s, _t, _mt))
        rows.append({
            "symbol": _s,
            "display_name": names.get(_s) or _s,
            "state": "golden" if _t == "macd_golden" else "death",
            "period": period,   # 2026-11-04: 行带周期, 供"全部周期"合并查询时前端展示
            "trigger_time": _mt.strftime("%m-%d %H:%M") if _mt else "",
            "close": (float(_d[3]) if _d and _d[3] is not None else None),
            "change_pct": (float(_d[4]) if _d and _d[4] is not None else None),
            "_sort": _mt.strftime("%Y-%m-%d %H:%M:%S") if _mt else "",
        })
    rows.sort(key=lambda r: r["_sort"], reverse=True)
    for _r in rows:
        _r.pop("_sort", None)
    with _MACD_STATE_LOCK:
        _MACD_STATE_CACHE[period] = (now, rows)
    return rows


def api_macd_state():
    """[2026-11-03] 监控面板「叉型查询」: 当前处于金叉/死叉状态的品种列表。
    参数 period=默认空(全部周期, 2026-11-04 用户需求)/1m/5m/.../quarter, state=all|golden|death(前端也自过滤)。

    [2026-11-10] 页面「叉型查询」浮窗已改为纯本地过滤 FK_SCAN.agg, 不再调用本接口
    (9 周期串行 SQL 在 GIL 风暴下要 9~15s)。接口保留供外部调用/需要回滚口径时使用,
    前端不调用即不产生任何查询开销。"""
    period = (request.args.get("period") or "").strip()
    state = (request.args.get("state") or "all").strip()
    if period:
        rows = _macd_state_rows(period)
    else:
        # 置空=全部周期: 合并 9 个周期(各周期独立 15s 缓存), 按触发时间倒序
        _merged = []
        for _p in ["1m", "5m", "15m", "30m", "60m", "day", "week", "month", "quarter"]:
            _merged.extend(_macd_state_rows(_p))
        _merged.sort(key=lambda r: r.get("trigger_time") or "", reverse=True)
        rows = _merged
    if state in ("golden", "death"):
        rows = [r for r in rows if r["state"] == state]
    return jsonify({"ok": True, "period": period, "rows": rows})


def api_ivp():
    """[2026-11-02] 监控合约列「隐波百分位 IVP」: {prefix: {iv, ivp, n, live}}。
    数据 owner 是 option_rate; [2026-11-05] 起本端点只读其内存快照(零 DB/零计算)。
    ?p= 接收当前页品种前缀(逗号分隔), 仅写内存优先集合由扫描线程异步插队快扫。"""
    raw = (request.args.get('p') or '').strip()
    if raw:
        try:
            option_rate.note_ivp_priority([x for x in raw.split(',') if x][:200])
        except Exception as e:
            print("[ivp] priority fail:", repr(e))
    try:
        data = option_rate.get_ivp_map() or {}
    except Exception as e:
        data = {}
        print("[ivp] fail:", repr(e))
    resp = jsonify({"code": 0, "data": data})
    # [2026-11-05] 15s: 插队快扫产出后能被前端 15s 重试看到; 原 600s 会把浏览器缓存冻结
    resp.headers["Cache-Control"] = "max-age=15"
    return resp


def register_routes(app, slots, default_key, get_slot=None, create_slot=None):
    global _SLOTS, _DEFAULT_KEY, _GET_SLOT, _MAKE_SLOT
    _SLOTS = slots
    _DEFAULT_KEY = default_key
    _GET_SLOT = get_slot
    _MAKE_SLOT = create_slot   # 2026-09-24: main.get_slot 注入, 供第⑤级自动挑号开槽
    # 2026-09-28 隔离: 启动期幂等加列 + 自动指派 monitor/primary 角色
    try:
        _ensure_account_roles()
    except Exception as _e:
        print(f"[监控隔离] 角色指派异常(可忽略): {_e}")
    app.add_url_rule("/futureskline", view_func=futures_kline_page, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/kline", view_func=api_kline_data, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/quotes", view_func=api_quotes_data, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/contracts", view_func=api_contracts_data, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan", view_func=api_scan_data, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/templates", view_func=api_scan_templates, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/template/save", view_func=api_scan_template_save, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/cols/visible", view_func=api_col_visible, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/kline/settings", view_func=api_kline_settings, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/kline/settings/reset", view_func=api_kline_settings_reset, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/template/load/<int:tid>", view_func=api_scan_template_load, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/template/delete/<int:tid>", view_func=api_scan_template_delete, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/template/move/<int:tid>", view_func=api_scan_template_move, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/schedule/save", view_func=api_scan_schedule_save, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/schedule/list", view_func=api_scan_schedule_list, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/schedule/delete/<int:sid>", view_func=api_scan_schedule_delete, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/schedule/toggle/<int:sid>", view_func=api_scan_schedule_toggle, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/history", view_func=api_scan_history, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/history/stats", view_func=api_scan_history_stats, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/optdays", view_func=api_optdays, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/ivp", view_func=api_ivp, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/macd_state", view_func=api_macd_state, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/multi/start", view_func=api_scan_multi_start, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/backtest", view_func=api_scan_backtest, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/multi/stop", view_func=api_scan_multi_stop, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/multi/status", view_func=api_scan_multi_status, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/multi/latest", view_func=api_scan_multi_latest, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/multi/today", view_func=api_scan_multi_today, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/edge", view_func=api_scan_edge, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/api/scan/auto", view_func=api_scan_auto, methods=["GET", "POST"], strict_slashes=False)
    app.add_url_rule("/futureskline/scan-history", view_func=scan_history_page, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/scan-settings", view_func=scan_settings_page, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/scan-monitor", view_func=scan_monitor_page, methods=["GET"], strict_slashes=False)
    app.add_url_rule("/futureskline/static/<path:filename>", view_func=serve_static, methods=["GET"], strict_slashes=False)
    # 启动定时爬取调度线程(幂等)
    try:
        scan_engine.start_scan_scheduler()
    except Exception as e:
        print(f"[期货K线] 启动调度线程失败: {e}")
    # 启动后台自动监控守护(幂等): 交易时段自动拉取, 不用手点「开始监控」
    try:
        start_auto_monitor()
    except Exception as e:
        print(f"[期货K线] 启动自动监控失败: {e}")
    # 🔴 [2026-10-20 21:00] 多账户并行补数线程(用户诉求: "多个账户分别去取, 特指补充用")。
    #   只由监控线程在"缺口大"时经 ingest_delegate 非阻塞触发; 无任务不建 Slot, 零成本。
    #   回滚: 环境变量 BF_ENABLED=0。
    try:
        from services import backfill_worker as _bfw
        _bfw.get_worker().start()
    except Exception as e:
        print(f"[期货K线] 启动补数线程失败(忽略, 监控将自行取数): {e}")
    # 🔴 [2026-10-21 12:00] 幻影信号扫描线程(用户裁定: "实时性优先, 未闭合的交叉也要放出来,
    #   换个颜色告诉用户是幻影金叉/死叉")。复用监控已有 K 线对象, 不新建订阅。
    #   回滚: 环境变量 EDGE_SIGNAL_ENABLED=0。
    try:
        from services import scan_store as _sst_edge
        if getattr(_sst_edge, "EDGE_ENABLED", False):
            _edge_stop = threading.Event()
            threading.Thread(target=scan_engine.edge_scan_loop, args=(_edge_stop,),
                             daemon=True, name="edge-scan").start()
            # 🔴 [2026-10-29] 日线幻影低频独立线程(每 60s 扫 day, 不拖慢 5m/15m 主循环)
            _day_edge_stop = threading.Event()
            threading.Thread(target=scan_engine.day_edge_scan_loop, args=(_day_edge_stop,),
                             daemon=True, name="day-edge-scan").start()
    except Exception as e:
        print(f"[期货K线] 启动幻影信号扫描失败(忽略): {e}")
    print("[期货K线] 路由已注册: /futureskline, /futureskline/api/kline, /futureskline/api/quotes, /futureskline/api/contracts, /futureskline/api/scan, /futureskline/api/scan/templates, /futureskline/api/scan/template/{save,load,delete}, /futureskline/api/scan/schedule/{save,list,delete,toggle}, /futureskline/api/scan/history, /futureskline/api/scan/history/stats, /futureskline/api/scan/multi/{start,stop,status,latest}, /futureskline/scan-history, /futureskline/static/<file>")
