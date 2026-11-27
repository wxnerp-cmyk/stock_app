# -*- coding: utf-8 -*-
"""MVP: 收盘事件驱动判定 + K线仓库读窗(2026-10-13 用户拍板"按MVP方式处理")。

核心原则(与 S0-S2 已落地的仓库口径一致):
  1. 信号唯一入口 = **新 bar 收盘事件** —— 成型中的 bar 永不参与判定
     (结构性根治 rb 60m 09:00 "幻影死叉": 09:39-09:50 成型柱反复写库 13 行);
  2. 判定输入 = **kline_store 中的定稿窗口**(DB 权威), 不再用天勤内存序列算指标;
  3. 信号归属 = 交叉所在 bar 的 bar_time(trigger_time = bar_time)
     (根治 lu 周线"日线冒充"错档: 周/月/季一律由 day bar 派生);
  4. 写库幂等: (period, symbol, rule_id, signal_type, trigger_time) 已存在则跳过
     (根治 30s 轮询重复落库: 330 行 -> 33 独立信号)。

与旧路径(scan_symbols + live_only 轮询)并存, 由 KLINE_STORE_ENABLED 开关控制:
    KLINE_STORE_ENABLED=0  -> 一键回退旧行为(排错用)。
默认开启(用户 2026-10-13 裁定"直接切, 不灰度")。

数据流(每个周期线程一拍):
    ingest: 天勤内存序列(推送模型, 零网络成本) -> 只取已收盘 bar -> upsert 进仓库
    judge : 仅当"最近一根已收盘 bar"比上次判定的新 -> 读库定稿窗口 -> 判定 -> 幂等落库

性能(事件驱动, 非轮询): 收盘事件速率 ≈ 1.3 次/秒(60标的 x 6原子周期按周期边界铺开),
每次判定只读 ~300 行(DB 已池化), 相比旧路径"每 5~300s x 60标的 x 7周期全量重算"降 2~3 个数量级。
"""
import os
import time
import threading
import datetime as _dt
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

import numpy as np
import pandas as pd

from services import indicators
from services import kline_store as ks

TZ8 = _dt.timezone(_dt.timedelta(hours=8))


# ---------------------------------------------------------------- 开关(回退用)
def _env_flag(name, default="1"):
    v = os.environ.get(name, default)
    return str(v).strip().lower() not in ("0", "false", "no", "off")


KLINE_STORE_ENABLED = _env_flag("KLINE_STORE_ENABLED", "1")
# 主力换月检测 + 历史重刷(2026-10-17): 天勤主连K线=当前主力完整历史(无拼接),
# 换月后 ingest 增量语义导致仓库历史停留在旧合约(拼凑序列), MACD 全程 EMA 递推
# 把骑线 bar 的死叉/金叉挤错位(10-16 乙二醇 60m 实锤: 列表 22:00 vs 图表 21:00)。
# 检测 real_symbol 变化 -> 清该 (symbol, 原子周期) 全部历史 -> 全量重灌。
# 置 0 可一键回退旧行为(排错用)。
KLINE_ROLL_REFRESH_ENABLED = _env_flag("KLINE_ROLL_REFRESH_ENABLED", "1")

# ================================================================ 补数移交(2026-10-20)
# 🔴 [2026-10-20 21:00] 用户诉求原话:
#   "补充完了, 然后才会触发监控... 是不是一直循环去补充? 应该两边同时进行,
#    然后补充发现有重复的, 就不补充, 意味着监控已经补进去了"。
#   病灶: 停机重启后 anchor 判定 need_backfill -> 本线程对【全部标的】全量 ingest,
#         一拍被拖到几分钟, 监控判定整段堵在后面(用户实锤: "补充完了才会触发监控")。
#   改法: 缺口标的数 >= HANDOFF_MIN 时, 把取数【整体移交】多账户补数线程
#         (services/backfill_worker.py, 非阻塞), 本拍直接进 judge ——
#         补数线程按账户并行填仓库, 监控线程每拍照常判定, 两边同时进行。
#   重复不去重: ingest 本身是增量语义(只写 > coverage.max_time)+ upsert ON DUPLICATE,
#         多账户/多轮补同一标的零副作用("发现有重复的就不补充")。
#   回滚: HANDOFF_ENABLED=0 -> 一切照旧(本线程全量 ingest)。
HANDOFF_ENABLED = _env_flag("HANDOFF_ENABLED", "1")
# 移交阈值: 未完结标的少于此值就在本线程顺手 ingest(移交也有线程切换开销, 小批量不划算)
HANDOFF_MIN = int(os.environ.get("HANDOFF_MIN", "12") or 12)

# 原子周期映射: 【只有 1m/5m/day 需要向天勤订阅】, 其余全部由原子周期本地派生。
# 🔴 [2026-10-19 派生制重构, 依据 tmp/probe_derive_v3.py 实测 100% 逐根一致]
#   5m  -> 15m/30m/60m  天勤分桶规则 = 自然时钟向下取整(休市自然断桶, 末桶不足也成柱)
#          实测 au2612 1666/856/497 根 bar_time+OHLC(含open) 全部一致;
#          其中 60m 的 10:00 桶跨 10:15-10:30 休市合并(9根5m), 13:00 桶标签早于首根 13:30 —— 均与天勤一致。
#   day -> week/month/quarter  pandas resample(周标签=周一, 月/季=期初), 实测 OHLC+量 逐根 100% 一致。
#   1m 无法从 5m 派生(更细), 模板勾了 1m 就必须单独订阅 —— 这是唯一的例外。
ATOMIC_OF = {
    "1m": "1m", "5m": "5m", "15m": "5m", "30m": "5m", "60m": "5m",
    "day": "day", "week": "day", "month": "day", "quarter": "day",
}
# 源周期 -> 天勤 duration(秒)。派生周期不在表内(其源由 SRC_OF 给出)。
DUR = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "60m": 3600}
# 日线不参与"按秒对齐"分支(它是自然日 bar, 不是等长窗口), 故不进 DUR。
_DAY_DUR = 86400
DERIVED = ("15m", "30m", "60m", "week", "month", "quarter")
# 派生周期 -> 其源原子周期
SRC_OF = {"15m": "5m", "30m": "5m", "60m": "5m",
          "week": "day", "month": "day", "quarter": "day"}
# 派生出 N 根目标周期, 源周期至少要多少根(安全上界: 每根目标柱最多含 factor 根源柱)。
#   分钟: 一个 60m 桶最多 12 根 5m / 30m 最多 6 根 / 15m 最多 3 根(实测含跨休市合并桶)
#   日线: 一周 5 个交易日 / 一月约 21 个 / 一季约 63 个
DERIVE_FACTOR = {"15m": 3, "30m": 6, "60m": 12, "week": 5, "month": 21, "quarter": 63}
# 源周期固定取数根数(天勤 K 线对象的缓存键含 count —— 必须【全局固定】, 否则改设置=新建对象,
# 会把会话顶到静默失效阈值, 见 AUTO_BUDGET_OBJS 注释)。
#   取值依据 = 各派生周期在 MAX 允许设置下的需求上界:
#     5m : 60m 最大 833 根 x 12 = 10000(天勤序列硬上限, api.py:731 超过即截断) -> 取 3600
#           (3600 根 5m 够派生出 300 根 60m / 600 根 30m / 1200 根 15m)
#     day: quarter 最大 158 根 x 63 = 9954 -> 取 2000(约 8 年, 覆盖 week 400 / month 95 / quarter 31)
#   设置里计算根数超过源深度时, 由 kline_settings.get_effective_calc_bars 按 factor 钳制并提示。
SRC_FETCH_COUNT = {"1m": 600, "5m": 3600, "day": 2000}
# ingest 取数的就绪等待上限(秒)。派生制的源序列比旧的 300 根长得多, 冷启动首拍
# "新建对象 + 下载"可能超过页面口径的 6s; 返回 None 就本轮不写库, 只能等下一拍,
# 会让首拍覆盖不全。实测 5m x 3600 / day x 2000 本身只要 0~3s, 15s 是留给
# "会话正忙(多标的并发下载)"的余量, 且只在真的没就绪时才耗满。
INGEST_WAIT_SEC = 15.0

MIN_BARS = 45        # MACD(12,26,9) 种子纪律: <45 根必为种子垃圾(PVC 假金叉教训), 不出信号
WIN = 300            # 读窗根数(与实时扫描 count=300 同键, 覆盖 MA60+lookback30=90)
WIN_DERIVED = 1500   # 周/月/季派生时读日线的根数(月线过 45 门槛需日线 >=945 根)

# ================================================================ [PM] 临时埋点
# 🔴 TEMPORARY INSTRUMENTATION — 2026-10-20 埋点, 跑完【必须全部删除】
#    用途: 定位期货监控 4 分钟延迟真凶(缓存未命中? 还是 GIL 抢占?)
#    配套: t_ai_tmp_todo id=1 的 cleanup 字段写明了拆法; 清理后请删除本整块。
#    开关: 环境变量 PM_PROBE=0 可运行时关闭(默认开)。
PM_PROBE = str(os.environ.get("PM_PROBE", "1")).strip().lower() not in (
    "0", "false", "no", "off")


def _pm(tag, **kw):
    """[PM] 埋点输出(单行, 便于 grep / 事后统计)。flush=True 保证立刻落盘。"""
    if not PM_PROBE:
        return
    try:
        parts = " ".join("%s=%s" % (k, v) for k, v in kw.items())
        print("[PM] %s %s" % (tag, parts), flush=True)
    except Exception:
        pass


def _pm_cache_state(slot, symbol, duration, count):
    """[PM] 判断 slot 的 kline 对象缓存是否已存在该 key(命中 vs 新建)。

    🔴 2026-10-20 修正(首版埋点的 bug): 只查 (symbol, ...) 会【永远 miss】——
       ingest 传进来的是连续合约(KQ.m@DCE.i), 而 AccountSlot.request_kline_obj
       实际缓存的 key 是 _resolve_symbol 之后的【真实合约】(DCE.i2701)。
       故这里两个 key 都查, 并且另读 _kline_cache 实际规模, 便于判断
       "是真没命中" 还是 "我查错了 key"。
    """
    if not PM_PROBE:
        return None
    try:
        client = getattr(slot, "client", None)
        cache = getattr(slot, "_kline_cache", None)
        if cache is None:
            return "no_attr"
        n_all = len(cache)
        if (symbol, duration, count, None) in cache:
            return "hit_cont"
        # 连续合约缓存里存的是真实合约 -> 扫一遍看有没有同 duration+count 的
        for (s, d, c, e) in cache.keys():
            if d == duration and c == count and e is None:
                return "hit_real"
        return "miss(n=%d)" % n_all
    except Exception as e:
        return "err:%s" % str(e)[:40]

_stats = {"judged": 0, "ingested": 0, "skipped_dup": 0, "skipped_short": 0,
          "errors": 0, "last_error": None}


_stats_lock = threading.Lock()


def store_stats():
    with _stats_lock:
        return dict(_stats)


def _bump(key, n=1):
    try:
        with _stats_lock:
            _stats[key] = _stats.get(key, 0) + n
    except Exception:
        pass


def _set_error(msg):
    try:
        with _stats_lock:
            _stats["last_error"] = str(msg)[:200]
            _stats["errors"] = _stats.get("errors", 0) + 1
    except Exception:
        pass


# ---------------------------------------------------------------- 收盘边界
def _bj_now():
    """当前北京时间(naive)。"""
    return _dt.datetime.now(TZ8).replace(tzinfo=None)


def _month_start(y, m):
    return _dt.datetime(y, m, 1)


def _closed_cutoff(period, now=None):
    """该周期"最后一根已收盘 bar"的 bar_time 上界(北京时间 naive, 含)。

    成型中的 bar 一律被这个上界排除 —— 幻影信号的结构性防线。
    - 分钟族: floor(now 到周期边界) 再退一个周期(该 bar 的窗口刚好走完);
    - 日线: 15:00 收盘前, 当日 bar 仍在成型 -> 上界取前一自然日;
    - 周线: bar 标签=周一 D, 该周收盘=周五 15:00;
    - 月/季: 标签=期首, 收盘=下一期首。
    """
    now = now or _bj_now()
    if period in DUR:
        secs = DUR[period]
        ep = _dt.datetime.fromtimestamp(int(now.timestamp()) // secs * secs, TZ8).replace(tzinfo=None)
        return ep - _dt.timedelta(seconds=secs)
    if period == "day":
        d = now.date() if now.time() >= _dt.time(15, 0) else (now - _dt.timedelta(days=1)).date()
        return _dt.datetime.combine(d, _dt.time(0, 0))
    if period == "week":
        mon = (now - _dt.timedelta(days=now.weekday())).replace(
            hour=0, minute=0, second=0, microsecond=0)
        close_at = mon + _dt.timedelta(days=4, hours=15)   # 周五 15:00
        return mon if now >= close_at else mon - _dt.timedelta(days=7)
    if period == "month":
        first = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        nxt = _month_start(first.year + (1 if first.month == 12 else 0),
                           1 if first.month == 12 else first.month + 1)
        if now >= nxt:
            return first
        return _month_start(first.year - 1, 12) if first.month == 1 else _month_start(first.year, first.month - 1)
    if period == "quarter":
        qm = (now.month - 1) // 3
        qs = _month_start(now.year, qm * 3 + 1)
        qe = _month_start(now.year + 1, 1) if qm == 3 else _month_start(now.year, qm * 3 + 4)
        if now >= qe:
            return qs
        return _month_start(qs.year - 1, 10) if qm == 0 else _month_start(qs.year, qs.month - 3)
    return now


# ================================================================ 完结短路
# [2026-10-20 用户裁定] "本轮扫表发现每个品种都有最后一根 -> 标记该时间段已完结;
#  下一周期若简介表显示已完结且未开盘 -> 完全不用检测, 否则才补根数。"
#
# 🔴 为什么这不是"已有的增量去重"的同义词(两者省的是不同的钱):
#   增量去重(ingest 里的 cov.max_time 比对)只省【写库】;
#   本模块省的是【取数链路】本身(_fetch_kline_df 读天勤内存序列 + df.copy/to_datetime
#   + get_roll + get_coverage), 也就是"取数前短路 vs 取数后丢弃"。
#   实锤(2026-10-20 tmp/probe_完整短路_2026_10_20.py): 87 只 x 9 周期按 PERIOD_INTERVAL
#   约 3062 次取数/分钟, 单次 get_roll 12.5ms + get_coverage 3ms + load_window 11.5ms
#   + 3600 根 DF 构造 1.4ms, 而真正需要落库的只有 5m 每分钟 5 根 + day 一天 1 根。
COMPLETE_SHORTCUT_ENABLED = _env_flag("KLINE_COMPLETE_SHORTCUT", "1")

# 🔴 [2026-10-20 用户裁定] 后台监控周期【剔除 1m】。
#   1m 是唯一无法从 5m 派生的独立对象(每只主连多占 1 个 K 线对象, 87 只 = 多 87 个,
#   174 -> 261), 且它比 5m 更细, 对"分钟级金叉/死叉"没有任何增量信息(信号都由
#   5m 及以上周期派生判定)。2026-10-19 派生制重构只在【补扫】侧排除了 1m,
#   实时侧仍按模板并集起(模板勾了就起) -> 页面显示 9 周期、1m 仍在实时落库,
#   实锤 2026-10-20 09:46: coverage 1m 111 只 / 今日已落 4270 根 79 只。
#   本裁定: 后台全查 = 除 1m 外的 8 周期全集, 【与模板勾选无关】。
COMPLETE_NO_PERIODS = {"1m"}

# 盘次边界(与 scan_engine 保持一致的口径: 日盘 09:00-15:00 / 夜盘 21:00-次日 02:30)。
# 只用于"分钟族完结上界"的封顶 —— 收盘后真实最后一根是 14:55/02:25, 而自然时钟
# cutoff 会一直推进到 15:55/03:25, 若不封顶则 max_time 永远追不上 cutoff, 完结永不成立。
_DAY_SESSION = ((9, 0), (15, 0))
_NIGHT_SESSION = ((21, 0), (2, 30))


def _session_last_bar_time(period, now=None):
    """分钟族"本盘次最后一根已收盘 bar"的 bar_time 上界(封顶用)。返回 None = 不封顶。

    日盘最后一根 = 15:00 退一个周期(5m -> 14:55); 夜盘 = 次日 02:30 退一个周期(-> 02:25)。
    休市时段(15:00-21:00 / 02:30-09:00)也返回对应上一盘次的末根 —— 那样"收盘后完结"
    才能真正成立(否则退化成每拍空转, 等于本模块白做)。
    """
    now = now or _bj_now()
    secs = DUR.get(period)
    if not secs:
        return None
    hm = now.hour * 60 + now.minute
    day_s = _DAY_SESSION[0][0] * 60 + _DAY_SESSION[0][1]
    day_e = _DAY_SESSION[1][0] * 60 + _DAY_SESSION[1][1]
    ngt_s = _NIGHT_SESSION[0][0] * 60 + _NIGHT_SESSION[0][1]
    ngt_e = _NIGHT_SESSION[1][0] * 60 + _NIGHT_SESSION[1][1]
    one = _dt.timedelta(seconds=secs)
    if day_s <= hm < day_e:                      # 日盘进行中 -> 封 14:55
        return _dt.datetime.combine(now.date(), _dt.time(*_DAY_SESSION[1])) - one
    if hm >= ngt_s:                               # 夜盘前段(21:00-24:00) -> 封次日 02:25
        nd = now.date() + _dt.timedelta(days=1)
        return _dt.datetime.combine(nd, _dt.time(*_NIGHT_SESSION[1])) - one
    if hm < ngt_e:                                # 夜盘后段(00:00-02:30) -> 封当日 02:25
        return _dt.datetime.combine(now.date(), _dt.time(*_NIGHT_SESSION[1])) - one
    if hm < day_s:                                # 02:30-09:00 夜盘后休市 -> 封当日 02:25
        return _dt.datetime.combine(now.date(), _dt.time(*_NIGHT_SESSION[1])) - one
    # 15:00-21:00 日盘后休市 -> 封当日 14:55(当日日盘末根)
    return _dt.datetime.combine(now.date(), _dt.time(*_DAY_SESSION[1])) - one


def _is_trading_minute(dt):
    """判断 naive 北京时间 dt 是否处于【任何品种】交易时段(夜盘跨午夜归属次日交易日)。

    休盘窗口(并集口径, 中金所 13:00 开盘不计入休盘):
      - 02:30-09:00 夜盘后休市
      - 10:15-10:30 小节休
      - 11:30-13:00 午休(中金所 13:00 开, 故 13:00-13:30 仍视为交易, 不为休盘)
      - 15:00-21:00 日盘后-夜盘前休市
      - 周末: 周六(除 00:00-02:30 周五夜盘 spillover)、周日(除 21:00-24:00 周日夜盘)
    注: 分品种夜盘收盘(23:00/01:00)不计入通用休盘 —— 那段时间仍有部分品种在交易,
        全局口径下保持活跃以喂食这些品种(停止品种多抓一次无害, 且 02:30 后整体静默)。
    """
    d = dt.date()
    t = dt.hour * 60 + dt.minute
    wd = dt.weekday()  # Mon=0..Sun=6
    # 00:00-02:30: 仅当前一天有夜盘才交易(spillover); 周六无夜盘 -> 周日该段不交易
    if 0 <= t < 150:
        prev_wd = (d - _dt.timedelta(days=1)).weekday()
        return prev_wd != 5   # 前一天不是周六 -> 有夜盘 -> spillover 交易
    # 日盘主时段 + 小节休/午休(仅工作日)
    if wd <= 4:
        if 540 <= t < 900:                      # 09:00-15:00
            if 615 <= t < 630:                   # 10:15-10:30 小节休
                return False
            if 690 <= t < 780:                   # 11:30-13:00 午休(13:00-13:30 留给中金所)
                return False
            return True
        if 1260 <= t <= 1440:                    # 21:00-24:00 夜盘开盘
            return True
    # 周日 21:00-24:00 夜盘(归属周一交易日, 物理今日交易)
    if wd == 6 and 1260 <= t <= 1440:
        return True
    return False


def _trading_cutoff(period, now=None):
    """分钟族"最后一根已收盘 bar"上界, 但【剔除休盘空档】(10:15-10:30 / 11:30-13:00 /
    15:00-21:00 / 02:30-09:00 / 周末) —— 否则自然时钟 _closed_cutoff 会把休盘分钟算成
    "该有的 bar", 导致午休/小节休期间永久判未完结、无法进入静默。

    与自然时钟 _closed_cutoff 同口径, 只是候选 bar 的【起点】落在休盘内则跳过(那根不存在)。
    """
    now = now or _bj_now()
    if period not in DUR:
        return _closed_cutoff(period, now=now)
    secs = DUR[period]
    boundary = int(now.timestamp()) // secs * secs
    cand = datetime.fromtimestamp(boundary, TZ8).replace(tzinfo=None) - _dt.timedelta(seconds=secs)
    # 向后退, 跳过起点落在休盘的 bar(该 bar 不存在)
    for _ in range(20000):
        start = cand - _dt.timedelta(seconds=secs)
        if _is_trading_minute(start):
            return cand
        cand = start
    return cand


def complete_upper_bound(period, now=None):
    """该周期"数据已完结"的上界 bar_time: min(剔除休盘的 cutoff, 盘次末根封顶)。

    - day/week/month/quarter: 直接用 _closed_cutoff(已自带 15:00 / 周五15:00 / 期初边界);
    - 分钟族: min(剔除休盘空档的 cutoff, 本盘次末根) —— 后者治"收盘后 cutoff 继续推进
      导致完结永不成立"(2026-10-20 实锤); 前者治"午休/小节休被自然时钟误判缺 bar 而
      永不完结、无法静默"(2026-10-22 用户裁定: 静默前按交易时段排除休盘, 确认完整才静默)。
    """
    now = now or _bj_now()
    if period not in DUR:
        return _closed_cutoff(period, now=now)
    nat = _trading_cutoff(period, now=now)
    cap = _session_last_bar_time(period, now=now)
    return min(nat, cap) if cap else nat


# ---------------------------------------------------------------- 末根 drain 缓冲
# 🔴 [2026-10-22] 收盘后保留窗口: 末根 bar 在收盘瞬间才变为"已收盘"(其 _closed_cutoff
#   在收盘前永远差一个周期), 若自动监控在收盘瞬间就把周期线程停掉(has_pending_backfill
#   只看 ingest 完结, 不关心判定), 末根将永远没机会被实时判定, 只能等数小时后 backfill
#   (实锤: SA/bb 的 14:55 末根 5m 信号拖到 15:05:52 才由 backfill 落库, 期间页面一直
#   误报"虚惊")。故收盘后 grace 分钟内, 自动监控应【保留】该周期线程(它走
#   idle-skip-ingest 模式, 只判定不取数, 把末根判掉即无事可做)。
GRACE_AFTER_CLOSE_MIN = float(os.environ.get("SCAN_GRACE_AFTER_CLOSE_MIN", "15"))


def _session_close_grace(period, now=None, grace_min=None):
    """距最近一个盘次收盘是否仍在 grace 缓冲期内。

    返回 True = 刚收盘不久, 调用方(自动监控 _auto_tick)应保留周期线程继续 drain 末根判定。
    对所有周期通用: 盘次数据完结点都是 15:00(日盘收盘) / 02:30(夜盘收盘), 末根在收盘
    瞬间才变为"已收盘", 若线程在收盘瞬间被停则末根永远没机会被实时判定。
    """
    now = now or _bj_now()
    grace_min = grace_min if grace_min is not None else GRACE_AFTER_CLOSE_MIN
    gd = _dt.timedelta(minutes=grace_min)
    # 候选收盘时刻: 日盘 15:00 / 夜盘 02:30(归属次日交易日, 物理今日 02:30) /
    # 昨日夜盘 02:30(今日 00:00-02:30 段的上一个收盘)。
    cands = [
        _dt.datetime.combine(now.date(), _dt.time(15, 0)),
        _dt.datetime.combine(now.date(), _dt.time(2, 30)),
        _dt.datetime.combine(now.date() - _dt.timedelta(days=1), _dt.time(2, 30)),
    ]
    for c in cands:
        if c <= now <= c + gd:
            return True
    return False


# ---------------------------------------------------------------- coverage 全表快照
# 🔴 绝不逐只 get_coverage: 实锤单次 3.4ms x 3062 次/分钟 = 纯浪费。全表查一次
# (实测 111 行 ~9ms, TTL 内复用 0ms) 建内存 dict, 供所有周期所有标的共用。
_SNAP_LOCK = threading.Lock()
_SNAP_CACHE = {"at": 0.0, "rows": None, "key": None}
_SNAP_TTL = 3.0        # 秒; 与 INGEST 的 3s 去重同量级, 不影响任何判定节奏
_SNAP_MAX_ROWS = 20000  # 防御: 异常膨胀时直接放弃缓存(调用方回退全量取数)


def coverage_snapshot(period=None, force=False):
    """一次全表查询 -> {(symbol, period): row} 内存快照(TTL 内复用)。"""
    from services import kline_store as ks
    key = period or "*"
    now = time.time()
    if not force:
        with _SNAP_LOCK:
            if (_SNAP_CACHE["key"] == key and _SNAP_CACHE["rows"] is not None
                    and now - _SNAP_CACHE["at"] < _SNAP_TTL):
                return _SNAP_CACHE["rows"]
    try:
        rows = ks.list_coverage(period=period)
    except Exception as e:
        _set_error(f"coverage_snapshot: {e}")
        with _SNAP_LOCK:
            _SNAP_CACHE.update({"at": now, "rows": None, "key": key})
        return None
    if not rows or len(rows) > _SNAP_MAX_ROWS:
        return None
    out = {}
    for r in rows:
        out[(r.get("symbol"), r.get("period"))] = r
    with _SNAP_LOCK:
        _SNAP_CACHE.update({"at": now, "rows": out, "key": key})
    return out


def is_period_complete(symbol, period, snap=None, now=None, upper=None):
    """该标的该周期在仓库里是否已【完结】(最后一根已收盘 bar >= 完结上界)。

    口径要点:
      * 比的是**源周期**的 coverage 行(coverage 以 atomic=src 落库, 派生周期不单列);
      * 上界用 complete_upper_bound(盘次感知), 不用裸 _closed_cutoff;
      * gap_flag=1 一律判"未完结" —— 完结标记只用于跳过【取数】, 不能盖住空洞
        (坑3: 天勤偶发漏推一根时, 若只写不校验就会成永久缺口);
      * 快照缺失(查库失败)时返回 False = 保守取数, 不因优化丢数据。
    """
    if not COMPLETE_SHORTCUT_ENABLED:
        return False
    src = SRC_OF.get(period, period)
    if snap is None:
        snap = coverage_snapshot(period=src)
    if not snap:
        return False
    row = snap.get((symbol, src))
    if not row or row.get("gap_flag"):
        return False
    mt = row.get("max_time") or row.get("last_closed_time")
    if mt is None:
        return False
    ub = upper if upper is not None else complete_upper_bound(period, now=now)
    if ub is None:
        return False
    try:
        return pd.Timestamp(mt) >= pd.Timestamp(ub)
    except Exception:
        return False


def incomplete_symbols(symbols, period, now=None, upper=None):
    """返回"尚未完结"的标的子集(供调用方只对缺口走取数)。空列表 = 整拍可跳过。"""
    src = SRC_OF.get(period, period)
    ub = upper if upper is not None else complete_upper_bound(period, now=now)
    snap = coverage_snapshot(period=src)
    if not snap:
        return list(symbols or [])      # 查不到快照 -> 不敢短路, 全量取数
    out = []
    for sym in (symbols or []):
        try:
            if not is_period_complete(sym, period, snap=snap, upper=ub):
                out.append(sym)
        except Exception:
            out.append(sym)
    return out


def has_pending_backfill(symbols, period, now=None):
    """本周期是否还有【未完结】的标的(即有需要补根数的)。

    🔴 [2026-10-20 17:40 用户纠正后的口径] "未开盘就不用补" 的前提是
    【上一盘已完结】。只要还有标的未完结(停机/漏收/跨盘), 休市期也必须补 ——
    否则像 day 周期那样(独立源, 84 只停在 10-19)永远补不上。

    返回 True = 有需要补的; False = 全部完结(休市期可整拍跳过)。
    """
    try:
        syms = list(symbols or [])
        if not syms:
            return False
        pend = incomplete_symbols(syms, period, now=now)
        return bool(pend)
    except Exception:
        return True     # 判断不了 -> 保守认为需要补(宁多补不漏补)


def complete_stats(symbols, period, now=None, upper=None):
    """调试/状态用: {"total", "complete", "incomplete", "upper", "snap"}。"""
    src = SRC_OF.get(period, period)
    ub = upper if upper is not None else complete_upper_bound(period, now=now)
    snap = coverage_snapshot(period=src)
    tot = len(symbols or [])
    if not snap:
        return {"total": tot, "complete": 0, "incomplete": tot, "upper": str(ub), "snap": False}
    k = 0
    for sym in (symbols or []):
        try:
            if is_period_complete(sym, period, snap=snap, upper=ub):
                k += 1
        except Exception:
            pass
    return {"total": tot, "complete": k, "incomplete": tot - k, "upper": str(ub), "snap": True}


# ---------------------------------------------------------------- 换月独立巡检
# 🔴 坑2(2026-10-20): roll 换月检测原本长在 ingest_closed_bars 里, 一旦"完结即跳过取数"
#   生效, ingest 不再执行 -> 主力换月永久漏检, 仓库停在旧合约口径, MACD 全程 EMA 递推
#   会把骑线 bar 的交叉挤错位(10-16 乙二醇 60m 死叉错位实锤)。故拆成独立低频巡检。
ROLL_SCAN_INTERVAL = 300.0      # 秒(5 分钟); 换月检测无需高频
ROLL_SCAN_MAX_SYMBOLS = 30      # 单轮最多巡检多少标的(其余下轮)
_ROLL_LAST = {"at": 0.0}
_ROLL_LOCK = threading.Lock()


def roll_scan_due(now=None):
    """是否到了该跑换月巡检的时候(独立于取数短路)。"""
    t = (now if now is not None else time.time())
    return (t - _ROLL_LAST["at"]) >= ROLL_SCAN_INTERVAL


def mark_roll_scanned():
    with _ROLL_LOCK:
        _ROLL_LAST["at"] = time.time()


def roll_scan_once(slot, symbols, now=None):
    """独立换月巡检: real 变化则 purge 该 (symbol, atomic) 全部历史。

    🔴 调用方【只传未完结标的】(有缺口=本就要取数, 巡检顺带, 不额外增加取数),
       换月一旦发生 -> 该标的必然有数据缺口 -> 必然出现在未完结集合里 -> 必被检到(不漏检)。
    返回 {"checked": n, "rolled": [sym...]}; 任何异常都不影响实时判定主链路。
    """
    if slot is None or getattr(slot, "client", None) is None or slot.client.api is None:
        return {"checked": 0, "rolled": []}
    out = {"checked": 0, "rolled": []}
    syms = list(symbols or [])[:ROLL_SCAN_MAX_SYMBOLS]
    if not syms:
        return out
    from services import kline_store as ks
    from services import futures_kline as fk
    # 只查源周期(5m/day); 派生周期换月会由其源对象的 purge 连带失效。1m 不查(已剔除)。
    for sym in syms:
        for src in ("5m", "day"):
            try:
                _df, real = fk._fetch_kline_df(
                    slot, sym, DUR.get(src, _DAY_DUR), SRC_FETCH_COUNT.get(src, WIN),
                    deadline_sec=6.0, allow_short_history=True)
            except Exception as e:
                _set_error(f"roll_scan {sym}/{src}: {e}")
                continue
            if not real:
                continue
            out["checked"] += 1
            try:
                prev = ks.get_roll(sym, src)
            except Exception:
                prev = None
            if prev and prev != real:
                try:
                    ks.purge_symbol_period(sym, src)
                    _purge_recent_signals(sym)
                    # 🔴 必须立刻记新主力: 否则下轮 get_roll 仍是旧值 -> 重复 purge 重灌,
                    # 形成每 5 分钟一轮的全量重灌灾难(与 ingest 内原逻辑同口径)。
                    ks.set_roll(sym, src, real)
                    _bump("roll_refresh", 1)
                    out["rolled"].append(sym)
                    print(f"[换月巡检] {sym}/{src} 主力 {prev} -> {real}, 已清历史待重灌")
                except Exception as e:
                    _set_error(f"roll purge {sym}/{src}: {e}")
    mark_roll_scanned()
    return out


# ---------------------------------------------------------------- 指标层节流(新增)
# 🔴 [2026-10-20 用户裁定] calc_incremental 移出 ingest 热路径。
#
# 为什么可以移走(全项目实测):
#   1) 指标表 t_kline_bar_ind 全项目只有【一个】读取方: 本文件 _ind_from_store(:602),
#      而它读不到/覆盖不足就回退 indicators.compute_all(df) 现算(:1132)——
#      源码注释明确"即使指标表落后/缺失, 判定也不会失效, 正确性优先于性能"。
#   2) 两边成本差 1000 倍以上:
#      - calc_incremental: 读全窗 3638 行 + _compute_ind_frame 全窗重算 = 582~12191ms(生产实测)
#      - 判定侧现算 compute_all(300 根 pandas ewm) = 亚毫秒级(源码注释 :596 "可接受")
#   3) 所以"指标表实时性"对判定结果毫无影响, 只影响判定时是读库还是现算。
#
# 策略(按用户逻辑"只要开头补完, 运行期就不需要补"):
#   - 服务启动后的【补齐窗口】内正常补一次(把停机期间的缺口补上);
#   - 窗口之外一律不补(判定会现算), 缺口自然累积在库里, 下个窗口一次补齐。
# 旧逻辑保留: 若 IND_RECALC_MODE="always" 或节流被关, 行为与改动前完全一致。
IND_RECALC_MODE = str(os.environ.get("IND_RECALC_MODE", "boot")).strip().lower()
IND_RECALC_BOOT_SEC = float(os.environ.get("IND_RECALC_BOOT_SEC", "180") or 180)
# 进程启动时刻(模块加载时取一次); 补齐窗口 = [启动, 启动+IND_RECALC_BOOT_SEC]
_BOOT_TS = time.time()
_IND_RECALC_SKIPPED = {"n": 0}       # 只为埋点/排错统计, 不影响业务


def _ind_recalc_due(symbol, period):
    """本拍是否需要补指标。True=补, False=跳过(判定会现算)。"""
    if IND_RECALC_MODE in ("always", "1", "true", "on"):
        return True
    if IND_RECALC_MODE in ("off", "0", "false", "no", "never"):
        return False
    if (time.time() - _BOOT_TS) > IND_RECALC_BOOT_SEC:
        _IND_RECALC_SKIPPED["n"] += 1
        return False
    return True


# ---------------------------------------------------------------- 停机锚点(新增)
# 🔴 [2026-10-20 用户裁定] "我需要的是, 你把这个时间放在预处理表里, 一条数据, 包含产品,
#   以及每个周期的更新时间, 那么你只需要去预处理表里, 获取到每个产品的最后一次更新时间
#   与现在对比, 如果紧邻, 那么就是不需要补。"
#
# 载体就是 t_kline_coverage(它的粒度天然就是 symbol x period, 且已有两个时间字段):
#   last_closed_time —— 该产品该周期最后写入的 bar 时间(业务口径的"最后更新时间")
#   updated_at       —— 该行最后写入时刻(停机期间不会再更新 -> 天然就是"停机锚点")
# 因此【不需要新建表】, 只需在启动时读一次做"是否紧邻"的判定。
ANCHOR_MAX_LAG_SEC = float(os.environ.get("ANCHOR_MAX_LAG_SEC", "900") or 900)
# 紧邻比例阈值: 逐 (产品,周期) 比 last_closed_time, 紧邻占比低于此值 -> 判定"落后太多, 需补"
ANCHOR_ADJACENT_RATIO = float(os.environ.get("ANCHOR_ADJACENT_RATIO", "0.5") or 0.5)
# 锚点判定总开关(默认开)。关掉 = 完全不做"是否紧邻"判定(等同改动前)。
ANCHOR_DISABLE = str(os.environ.get("ANCHOR_DISABLE", "0")).strip().lower() in (
    "1", "true", "on", "yes")
# 取所有 coverage 行里最新的 updated_at, 与进程启动时刻比:
#   差值 > ANCHOR_MAX_LAG_SEC -> 说明服务停过(那一瞬间之后没有进程在写) -> 需要补根数
#   差值 <=阈值            -> 紧邻(进程一直在跑)     -> 不需要补
_ANCHOR_STATE = {"checked": False, "lag_sec": None, "need_backfill": None, "at": None}


def _read_boot_anchor(now=None):
    """读 coverage 锚点信息, 判定"上一轮完结时间与本轮是否紧邻"(用户裁定口径)。

    🔴 [2026-10-20 15:55 修正] 判据必须是【逐 (产品, 周期) 比 last_closed_time】,
       不能用"全表最新 updated_at" —— 实测各周期的 updated_at 更新频率天然不同:
       15m/30m/60m 的行在服务没跑那些周期时可以 24 小时不更新(实测最新 lag 88063 秒),
       用它做全局判据会【永远误判成"停过机"】。
    🔴 [2026-10-20 17:45 二次修正] 比较基准必须是 complete_upper_bound(盘次封顶),
       不能用 _closed_cutoff(自然时钟) —— 休市期(15:00-21:00)两者差 3 小时:
         _closed_cutoff(5m, 17:35) = 17:30, 而真实末根是 14:55
         complete_upper_bound(5m, 17:35) = 14:55  <- 正确
       用错基准会导致"永远判未完结" -> 永远强制全量取数 -> 与完结短路冲突。
    正确口径(与完结短路完全一致):
       对每个 (symbol, period): last_closed_time >= complete_upper_bound(period) -> 紧邻
    返回 dict: {"checked", "total", "adjacent", "need_backfill", "lag_sec", "anchor_at"}
    """
    if _ANCHOR_STATE["checked"]:
        return dict(_ANCHOR_STATE)
    now = now or _bj_now()
    out = {"checked": False, "total": 0, "adjacent": 0, "need_backfill": None,
           "lag_sec": None, "at": None}
    try:
        anc = ks.list_coverage_anchor()
        rows = anc.get("rows") or []
        if not rows:
            out.update(checked=True, need_backfill=True, lag_sec=None)
        else:
            # 各周期的完结上界(盘次封顶)只算一次
            _ubs = {}
            total = 0
            adjacent = 0
            # 🔴 [2026-10-20 17:48 三次修正] 必须【按周期分别算紧邻率】,
            #   不能混算全表 —— 派生周期(15m/30m/60m)的 coverage 是孤儿行(末根停 10-19),
            #   它们会把全表紧邻率拉到 24.7%(修复前 0.4%), 造成"永远判需补"。
            #   按周期分开: 5m 紧邻率接近 100%(已完结), day 紧邻率低(未完结需补) ->
            #   真正需要补的是 day, 而 5m 不该被牵连。
            _per_total = {}
            _per_adj = {}
            for r in rows:
                per = r.get("period")
                bt = r.get("last_closed_time")
                if per is None or bt is None:
                    continue
                total += 1
                try:
                    if per not in _ubs:
                        _ubs[per] = complete_upper_bound(per, now=now)
                    ok = pd.Timestamp(bt) >= pd.Timestamp(_ubs[per])
                except Exception:
                    continue
                _per_total[per] = _per_total.get(per, 0) + 1
                if ok:
                    adjacent += 1
                    _per_adj[per] = _per_adj.get(per, 0) + 1
            # 逐周期紧邻率
            _per_ratio = {}
            for per, t in _per_total.items():
                _per_ratio[per] = (_per_adj.get(per, 0) / t) if t else 0.0
            # 判定: 存在【某个周期】紧邻率低于阈值 -> 该周期需要补 -> 需要补根数
            need = any(r < ANCHOR_ADJACENT_RATIO for r in _per_ratio.values()) if _per_ratio else True
            latest_upd = anc.get("latest_updated_at")
            lag = (now - latest_upd).total_seconds() if latest_upd is not None else None
            ratio = (adjacent / total) if total else 0.0
            out.update(checked=True, total=total, adjacent=adjacent,
                       adjacent_ratio=ratio, per_ratio=_per_ratio,
                       need_backfill=need, lag_sec=lag, anchor_at=latest_upd)
    except Exception as e:
        _set_error(f"read_anchor: {e}")
        out.update(checked=True, need_backfill=True)
    _ANCHOR_STATE.update(out)
    if PM_PROBE:
        _pm("boot_anchor", total=out.get("total"), adj=out.get("adjacent"),
            ratio=out.get("adjacent_ratio"), need=int(bool(out.get("need_backfill"))))
    return dict(out)


def anchor_need_backfill(now=None, force=False):
    """对外: 当前是否需要补根数(停机过/表空/读失败 -> True 保守补)。"""
    if force:
        _ANCHOR_STATE["checked"] = False
    return bool(_read_boot_anchor(now=now).get("need_backfill"))


# ---------------------------------------------------------------- 边补边判(G 方案辅助)
# [2026-10-20 用户裁定] "补一个, 监控一个, 这样不用全等待。"
#
# 用途: 在【不触发任何等待】的前提下, 把标的分成"序列已填满(可立即判)"与"未填满(留到下拍)"。
# 手法: 只读内存里已有的 kline 对象【纯探针】(不新建对象、不调 wait_update),
#       复刻 _fetch_kline_df 的就绪判据但不进入它的等待循环 ——
#       已填满的走正常 ingest(那一趟本来就 0.00s, 实测稳态单只 87ms),
#       未填满的交给轮转预算, 避免每拍都把 85 只等一遍。
#
# 🔴 不削弱正确性: 这里只是【分流】, 不是【放行】。
#    真正能否落库仍由 ingest_closed_bars -> _fetch_kline_df 的原判据决定,
#    探针判"没填满"的标的照样走等待或下一拍, 一个都不会被跳过。
INGEST_ROTATE_BUDGET = 12      # 未就绪标的每拍最多处理多少只(轮转, 保证一拍不长尾)
# 🔴 [2026-10-20 15:55] 分流总开关, 默认 **0(关闭)** —— 自查发现原实现把"已就绪"的
#   也全量 ingest, 等于没优化还多跑一轮探针(实测 ready=86 batch=87 ms=113763)。
#   关闭后走回改动前的串行全量逻辑, 行为与 G 方案之前完全一致(便于回滚对比)。
#   保留代码便于将来重做/对比; 需启用时置环境变量 SCAN_SPLIT_GATE=1。
SCAN_SPLIT_GATE = str(os.environ.get("SCAN_SPLIT_GATE", "0")).strip().lower() in (
    "1", "true", "on", "yes")
_ROT_STATE = {}                # period -> {"i": 轮转游标}
_PROBE_CACHE = {"at": 0.0, "obj": None}   # 短 TTL 复用探针拿到的 slot 对象


def _prod_code(sym):
    """取品种码: KQ.m@DCE.i -> DCE.i ; DCE.i2701 -> DCE.i ; SHFE.rb2611 -> SHFE.rb

    用于把【连续合约】与【真实合约】对上同一品种(探针按品种码匹配对象, 见 _probe_ready_now)。
    规则: 取 '@' 后一段(去 KQ.m@ 前缀), 再剥掉末尾的月份数字(3~4 位)。
    """
    try:
        s = str(sym or "")
        if "@" in s:
            s = s.split("@", 1)[1]
        i = len(s)
        while i > 0 and s[i - 1].isdigit():
            i -= 1
        return s[:i] if i > 0 else s
    except Exception:
        return str(sym or "")


def _probe_ready_now(slot, symbol, period, now=None):
    """零等待探针: 内存对象此刻是否已满足"可立即落库"的门槛?

    返回 True/False/None(拿不到对象 -> None, 交回正常 ingest 流程)。
    与 _fetch_kline_df 判据保持一致:
      len(k) >= count 且 首根有效(cur>=count and head_ok)
    注意: 只读 len 与首根, 不读 close 全列, 不进任何等待。

    🔴 2026-10-20 修正(首版探针的 bug): 原来用
       `str(s).endswith(symbol.split(".")[-1])` 匹配对象 ——
       连续合约 KQ.m@DCE.i 拆出 "i", 而缓存里的真实合约是 "DCE.i2701",
       "DCE.i2701".endswith("i") 恒为 False -> 永远拿不到对象 -> 恒判未就绪
       (实测 G 首拍 ready=0, 87 只全被当成"未就绪")。
       现改为【品种码精确匹配】: KQ.m@DCE.i 与 DCE.i2701 的品种码都是 DCE.i。
    """
    try:
        src = SRC_OF.get(period, period)
        dur = DUR[src] if src in DUR else _DAY_DUR
        cnt = SRC_FETCH_COUNT.get(src, WIN)
        cache = getattr(slot, "_kline_cache", None)
        if not cache:
            return None
        want = _prod_code(symbol)
        k = None
        for (s, d, c, e) in cache.keys():
            if d == dur and c == cnt and e is None and _prod_code(s) == want:
                k = cache.get((s, d, c, e))
                break
        if k is None:
            return None            # 对象还没建好 -> 交回正常流程(它会去建)
        n = len(k)
        if n < cnt:
            return False           # 未填满
        try:
            return float(k["datetime"].iloc[0]) > 0
        except Exception:
            return n > 0
    except Exception:
        return None


def _split_ready(slot, need, period):
    """把 need 分成 (已就绪, 未就绪/待轮转) 两组。仅当探针可用时才对冲, 否则原样返回。"""
    ready, wait = [], []
    for sym in (need or []):
        r = _probe_ready_now(slot, sym, period)
        if r is True:
            ready.append(sym)
        else:
            wait.append(sym)
    # 探针全部拿不到对象(首次启动, 对象还没建) -> 不做分流, 全部走正常流程
    if not ready and wait and all(_probe_ready_now(slot, s, period) is None for s in wait[:5]):
        return [], list(need or [])
    return ready, wait


# ---------------------------------------------------------------- 仓库读窗
def _bars_to_df(bars):
    """仓库 bars(df, index=bar_time 北京时间) -> 判定用 df(与 _fetch_kline_df 同形)。"""
    d = bars.reset_index()   # bar_time, open, high, low, close, volume
    bt = pd.to_datetime(d["bar_time"])
    d["datetime"] = bt.dt.tz_localize("Asia/Shanghai").dt.tz_convert("UTC").astype("int64")
    return d[["datetime", "open", "high", "low", "close", "volume"]]


# 判定侧是否优先读库中已算好的指标(用户 2026-10-14拍板: 数据已入库, 出状态应直接读库)
# 开关: 环境变量 IND_FROM_STORE=0 可一键回退到"读 bar 现算"(排查用)
def _ind_from_store_enabled():
    return os.environ.get("IND_FROM_STORE", "1").strip().lower() not in ("0", "false", "no", "off")


def _ind_from_store(symbol, period, bars):
    """从指标库读已算好的全指标, 转成 detect_signals 需要的 ind 字典。

    返回 None 表示"库里没有可用指标"(调用方回退到 compute_all 现算),
    这样即使指标表落后/缺失, 判定也不会失效 —— 正确性优先于性能。

    🔴 窗口口径纪律(2026-10-14 实测踩坑, 勿改):
      库中指标是入库时用 `compute_all(仓库全部已收盘bar)` 算的, 每根的值都"从仓库
      最早bar起算"——包括 rolling 型(wvad/vr/vroc/boll/ma/rsi/atr)与累计量(obv/pvt/ad)。
      判定窗口(load_window)只取近 N 根, 若拿现算结果与库值比:
        - 窗口头部 ma/boll/rsi 等因预热不足而偏小(实测 ma60 差 59 处);
        - 累计量整体偏移一个常数(规则只做相对比较, 不影响判定)。
      **库值本身是对的**(全窗口径 508 根对拍差0.000000)。所以直接 reindex 取用即可,
      不需要给判定窗口补预热 —— 因为库值不是"按窗口起算"的, 而是"按仓库起点起算"的,
      每根都已含其全部历史。
      实测: rb/day(窗口=仓库全量500根) 逐位零差异; 窗口300根时仅头部若干根预热差异,
      而这些差异在现算路径同样存在(现算也是从窗口头起算), 属同一口径。
      切换后判定仍用 bars 对齐的行, 不会把窗口外的行喂给 detect_signals。
    """
    atomic = ATOMIC_OF.get(period, period)
    if atomic != period:
        return None            # 派生周期: 现算(库里只有源周期的 ind, 粒度不同不可混用)
        # 🔴 2026-10-19 派生制: 15m/30m/60m 现在也走这条分支(与周/月/季同理)——
        #    库里存的是 5m 的指标, 拿去算 60m 的 MACD 会整体错档。
        #    代价 = 每拍现算 compute_all(300 根 pandas ewm, 亚毫秒级), 可接受。
    try:
        from services import kline_store as ks
        n = len(bars)
        if n <= 0:
            return None
        ind_df = ks.get_inds(symbol, period, count=n + 120)
        if ind_df is None or ind_df.empty:
            return None
        ind_df = ind_df.reindex(bars.index)   # 只取与判定窗口对齐的行
        if ind_df["dif"].notna().sum() < max(10, int(min(n, ks.MACD_SEED_MIN) * 0.6)):
            return None        # 覆盖不足 -> 回退现算
        # 🔴 [2026-10-21 16:20 jd 14:45 金叉漏报实锤] 指标表【尾部】缺失也必须回退:
        #   calc_incremental 运行期节流(2026-10-20 裁定) -> 指标表停在启动补齐窗口的末根
        #   (实锤: jd 5m 指标停摆 14:35, bar 已到 14:55) -> reindex 后新桶全 NaN ->
        #   detect_macd_cross 跳过 None -> 新交叉完全不可见。原覆盖率检查只防"整表空",
        #   防不了"部分缺失拿旧指标判新 bar"。判定窗口尾部 5 根内 dif/dea 有 NaN 一律
        #   回退现算(亚毫秒级, 与库值逐位一致), 宁可多算不可漏判。
        _tail_chk = ind_df[["dif", "dea"]].tail(5)
        if _tail_chk.isna().any().any():
            return None
        ind = {}
        for key, col in ks.IND_KEY2COL.items():
            if col in ind_df.columns:
                ser = ind_df[col]
                ind[key] = [None if pd.isna(v) else float(v) for v in ser.tolist()]
        # 🔴 [2026-11-18 KDJ 口径切换] 库里的 kdj_k/d/j 是入库时按【旧口径 SMA(3,1) 系数1/3】
        #   算的, 而全局已切天勤客户端口径 EMA3(系数1/2)。若不覆盖, 会出现
        #   "K线图/技术分析=新口径, 监控信号=旧口径"的分裂(同一根 bar 金叉落点差一根)。
        #   这里用当前 bars 按新口径现算 KDJ 覆盖三列, 保证判定侧与图上口径一致。
        #   注意: 只用 bars(判定窗口)尾部值, KDJ 递推 >50 根即收敛, 窗口远大于此,
        #   与"全窗口径"的库值在尾部逐位一致(已实测), 不影响其它指标列。
        if ind:
            try:
                from services import indicators as _IND
                _kk, _kd, _kj = _IND.kdj(list(bars["high"]), list(bars["low"]),
                                          list(bars["close"]))
                # ind 序列与 bars 等长同序; 对齐到 ind_df 的 bar_time 顺序
                _n = len(ind.get(next(iter(ind)), []))
                if len(_kk) == len(bars) == _n:
                    ind["kdjK"], ind["kdjD"], ind["kdjJ"] = (
                        list(_kk), list(_kd), list(_kj))
            except Exception:
                pass  # 覆盖失败则保留库值(旧口径), 不影响其它指标判定
        return ind or None
    except Exception:
        return None


def _derive_from_intraday(src_bars, period, count, now=None, drop_unfinished=True):
    """由 5m 仓库派生 15m/30m/60m(自然时钟向下取整, 与天勤分桶规则完全一致)。

    🔴 规则来源: tmp/probe_bucket_rule.py 实证反推 + tmp/probe_derive_v3.py 逐根对账。
       天勤分钟桶 = floor(bar_time 到 dur), 【不是】按时段起点累加, 也【不是】按品种时段表:
         - 休市时段没有 bar, 自然断桶(10:15-10:30 不产生任何桶);
         - 末桶不足 dur 也成柱(30m 的 10:00 桶只有 3 根 5m);
         - 桶内跨休市合并(60m 的 10:00 桶含 10:00~10:10 + 10:30~10:55 共 9 根);
         - 标签是桶起点而非首根 bar(60m 下午标签 13:00, 其首根 5m 是 13:30)。
       聚合: open=first / high=max / low=min / close=last / volume=sum。
    输入 src_bars: df(index=bar_time 北京时间), 含 open/high/low/close/volume。

    🔴 [2026-10-21] now 参数 + 丢弃【当前未完成桶】(残缺桶防线):
       桶起点+dur > now 的桶还在进行中, 源序列里只有部分 5m(如 09:29 时桶 09:15
       只有 09:15/09:20 两根) -> 残缺桶被当完整 bar 判定, 造成:
         ① 提前出信号(实锤 09:29:24 落库 15m 09:15 信号, 而该桶 09:30 才收盘);
         ② 收盘后同一根 bar 再判一次 -> 信号"复活"(09:30:39 又落库一条 15m 09:15)。
       与"末桶不足 dur 也成柱"不冲突: 那是【收盘后】的真实末桶(结束时间已过, 保留)。
       历史回放(判过去 bar)时 now=当前时间, 过去桶一律保留, 行为不变。
       🔴 [2026-10-21 11:50] drop_unfinished=False: 【幻影信号】专用 ——
          保留成型中的桶, 用于"未闭合即报"(用户裁定: 实时性优先)。
          正式信号链路必须保持 True(否则会提前误判未闭合桶)。
    """
    secs = DUR.get(period)
    if not secs:
        return None
    df = src_bars.copy()
    if df.empty:
        return None
    step = int(secs) * 10 ** 9
    ns = pd.to_datetime(df.index).astype("int64")
    df["_bt"] = pd.to_datetime((ns // step) * step)
    df = df.set_index("_bt")
    agg_map = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    agg = df.resample(pd.Timedelta(seconds=secs)).agg(agg_map).dropna(subset=["close"])
    # 🔴 [2026-10-21] 丢掉还在进行中的桶(桶起点+dur > now); 幻影链路传 False 保留
    if drop_unfinished:
        _now = now if now is not None else _bj_now()
        try:
            _now_naive = pd.Timestamp(_now).tz_localize(None) if pd.Timestamp(_now).tzinfo else pd.Timestamp(_now)
        except Exception:
            _now_naive = pd.Timestamp(_now)
        agg = agg[agg.index + pd.Timedelta(seconds=secs) <= _now_naive]
    agg = agg.tail(count)
    agg.index.name = "bar_time"        # _bars_to_df 依赖该索引名(取仓库窗口时索引即 bar_time)
    return agg


def _derive_from_daily(daily_bars, period, count):
    """由日线仓库派生周/月/季(口径与 futures_kline._resample_daily 完全一致)。

    聚合: open=first / high=max / low=min / close=last / volume=sum, 按北京自然日历重采样;
    周线标签 pandas 'W'=周日结束, 减 6 天对齐到中国习惯的周一。
    """
    freq = {"week": "W", "month": "MS", "quarter": "QS"}[period]
    df = daily_bars.copy()
    df["_bt"] = pd.to_datetime(df.index)
    df = df.set_index("_bt")
    agg_map = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    agg = df.resample(freq).agg(agg_map).dropna(subset=["close"])
    if period == "week":
        agg.index = agg.index - pd.Timedelta(days=6)
    agg = agg.tail(count)
    # 关键: resample 后索引无名, 而 _bars_to_df 依赖名为 bar_time 的索引
    # (取仓库窗口时索引即 bar_time)。这里显式命名, 否则周/月/季取窗直接 KeyError。
    agg.index.name = "bar_time"
    return agg


def load_window(symbol, period, cutoff=None, win=None):
    """读该周期在 cutoff(已收盘上界)之前的定稿窗口。返回 bars(df, index=bar_time) 或 None。

    窗口根数来自设置「计算根数」(services/kline_settings):
      - 原子周期(1m/5m/day): 直接取用户配置的根数;
      - 派生周期(15m/30m/60m 由 5m; 周/月/季 由 day): 先按换算系数从【源周期】多读,
        再本地派生, 最后 tail 到该周期的计算根数。源深度不足时以实际派出的根数为准
        (kline_settings.get_effective_calc_bars 已按同一系数提前钳制并在设置面板提示)。
    """
    from services import kline_settings as ks_set
    cutoff = cutoff if cutoff is not None else _closed_cutoff(period)
    src = SRC_OF.get(period, period)      # 该周期的数据源原子周期
    n_out = None                            # 该周期最终保留多少根(= 计算根数)
    if win is None:
        eff = ks_set.get_effective_calc_bars(period)   # 该周期实际可用根数
        n_out = eff if eff > 0 else WIN
        if period in DERIVED:
            # 读源周期的根数要够派生出 n_out 根该周期(上界=源周期实际取数深度,
            # 天勤给不满时 get_bars 返回多少就是多少, 派生后不足 n_out 根按实际根数判定)
            factor = DERIVE_FACTOR[period]
            cap = SRC_FETCH_COUNT.get(src, WIN)
            win = max(factor, min(cap, n_out * factor))
        else:
            win = n_out
    try:
        bars = ks.get_bars(symbol, src, count=win)
    except Exception as e:
        _set_error(f"get_bars {symbol}/{period}: {e}")
        return None
    if bars is None or bars.empty:
        return None
    # 只保留已收盘 bar: 成型中 bar 绝不参与判定(仓库里可能残留建库时的成型柱)
    # 🔴 [2026-10-21] 派生周期额外按【源周期】的已收盘上界收紧(残缺桶根因):
    #   调用方传进来的 cutoff 常常是"当前时刻"(seed 补扫 end=_now), 用标签比较
    #   `bars.index <= cutoff` 会把【成型中】的源 bar(5m 标签 09:25, 09:30 才收盘)
    #   也算进来 -> 派生出的 15m 桶 09:15 凑满 3 根, 却在 09:30 收盘前被判定
    #   (实锤 09:29:24 落库 15m 09:15 信号; 收盘后 09:30:39 又判一次 -> 信号复活)。
    #   这里按源周期(5m)的已收盘上界再卡一道: 成型中的源 bar 一律不参与派生。
    _cut = pd.Timestamp(cutoff)
    if period in DERIVED and SRC_OF.get(period) not in (None, period):
        try:
            _src_cut = pd.Timestamp(_closed_cutoff(SRC_OF[period]))
            if _src_cut < _cut:
                _cut = _src_cut
        except Exception:
            pass
    bars = bars[bars.index <= _cut]
    if bars.empty:
        return None
    if period in DERIVED:
        # tail 的长度是"该周期"的根数(不是源周期的根数)
        fn = _derive_from_intraday if SRC_OF[period] == "5m" else _derive_from_daily
        bars = fn(bars, period, n_out or WIN)
        if bars is None or bars.empty:
            return None
    return bars


# ---------------------------------------------------------------- 取数: 天勤 -> 仓库
# 同一源周期被多个周期共享(15m/30m/60m 共用 5m 源; 周/月/季 共用 day 源), 而每个周期
# 各有一条监控线程 —— 同一拍里会对同一 (symbol, src) 重复调用 ingest。用一个短 TTL
# 折叠同时刻的重复调用(只省重复的 df copy + coverage 查询, 不影响任何周期的判定节奏:
# 每条线程自己的间隔 >= 5s, TTL=3s 不会把自己的下一拍也挡掉)。
_INGEST_LOCK = threading.Lock()
_INGEST_LAST = {}          # (symbol, src) -> 上次真正取数的时刻
_INGEST_TTL = 3.0          # 秒


def _ingest_guard_take(symbol, src):
    """本拍是否该由本调用真正取数。TTL 内重复调用返回 False(= 跳过, 幂等无副作用)。"""
    key = (symbol, src)
    now = time.time()
    with _INGEST_LOCK:
        last = _INGEST_LAST.get(key) or 0.0
        if now - last < _INGEST_TTL:
            return False
        _INGEST_LAST[key] = now
        return True


def ingest_closed_bars(slot, symbol, period, cutoff=None, count_override=None):
    """把该标的该周期"新收盘"的 bar 写进仓库。返回写入根数。

    天勤是推送模型: _fetch_kline_df 只读内存序列, 无网络往返。

    🔴 派生制(2026-10-19): 15m/30m/60m 不再各自订阅, 而是【统一取 5m 源】,
       周/月/季 统一取 day 源(派生在 load_window 本地做, 实测与天勤直取逐根一致)。
       因此每个标的每拍只可能新增 1m/5m/day 三个对象, 与模板勾了几个周期无关 ——
       这正是"全市场 87 只主连 = 174 个对象"能装进预算的原因。

    🔴 count 必须【固定 SRC_FETCH_COUNT[源周期】, 不得跟随设置里的「计算根数」变化!
       原因: 天勤 K 线对象的缓存键含 count, 改 count = 新建订阅对象。
       2026-10-13 实锤: 补扫用 400 而实时用 300, 每标的多 2~4 个对象,
       60 只主连直接把监控槽打到 420/420 天勤静默失效阈值, 15m 起不来、会话冻死。
       正确分工: ingest 按【源周期固定根数】取 -> 落仓库;
                 判定时按设置「计算根数」从【仓库】读(仓库是持久层, 取多少都读得到)。
       这样用户把计算根数调到 500/1000 也只是多读库, 不会多占天勤订阅。
    🔴 count_override 仅给【尾盘补齐】(backfill_intraday_tail) 用: 用不同 count 强制新建
       kline 对象(绕过日内创建的陈旧对象, 该对象对不活跃合约尾盘 bar 未及时更新), 一次性抓取
       已固化的尾盘。属"一次性 transient 对象", 用完释放, 不占持续订阅。
    """
    src = SRC_OF.get(period, period)
    # cutoff 用【源周期】的收盘边界: 派生周期的 cutoff 更粗(如 15m 在 10:20 的 cutoff=10:00),
    # 直接沿用会漏掉已收盘的 5m bar(10:05/10:10/10:15)。多写入是安全的 ——
    # load_window 会按【该周期】自己的 cutoff 再过滤一次, 成型柱永远进不了判定窗口。
    if cutoff is None or period in DERIVED:
        cutoff = _closed_cutoff(src)
    if count_override is None and not _ingest_guard_take(symbol, src):
        return 0
    _count = count_override if count_override else SRC_FETCH_COUNT.get(src, WIN)
    _dur = DUR[src] if src in DUR else _DAY_DUR
    # [PM] 埋点: 缓存命中判定 + 分段计时(临时, 跑完删)
    # _pm_ms 用【累计偏移量】记录每段净耗时(相邻两段相减), 避免反复 time.time() 干扰。
    _pm_t0 = time.time() if PM_PROBE else 0.0
    _pm_ms = {"fetch": 0, "prep": 0, "rollchk": 0, "upsert": 0, "refresh": 0, "calc": 0}
    _pm_cache = _pm_cache_state(slot, symbol, _dur, _count) if PM_PROBE else None
    try:
        from services import futures_kline as fk
        # 🔴 [2026-10-21 16:20 jd 14:45 金叉漏报实锤] ingest 取数必须 allow_unfinished=True:
        #   天勤进行中末根 datetime=0 -> 修复前 _kline_ready 永不就绪 -> 收盘瞬间取数失败,
        #   新定稿 bar 拖数十秒~数分钟才入库(实锤: jd 5m 14:45 桶 14:50 收盘, 14:51:03 才入库;
        #   14:50 桶拖 295s)。入库延迟恰好错过 take=1 的判定机会窗口(每桶只在自己作末根的
        #   5 分钟内被判), 之后 judged 已推进 -> 信号永久丢失。
        #   放行后: 进行中根(datetime=0, _bt=1970)由下方增量过滤 d['_bt'] > last 自然挡掉,
        #   只多写入刚定稿的真 bar -> 收盘瞬间即可入库, 判定拍当拍就能判到。
        df, real = fk._fetch_kline_df(slot, symbol, _dur, _count,
                                      deadline_sec=INGEST_WAIT_SEC, allow_short_history=True,
                                      allow_unfinished=True)
    except Exception as e:
        _set_error(f"fetch {symbol}/{period}: {e}")
        if PM_PROBE:
            _pm("ingest_err", sym=symbol, per=period, src=src, err=str(e)[:60],
                ms=int((time.time() - _pm_t0) * 1000))
        return 0
    if PM_PROBE:      # [PM] 段1: 天勤取数(_fetch_kline_df 内部含就绪轮询)
        _pm_ms["fetch"] = int((time.time() - _pm_t0) * 1000)
    if df is None or df.empty:
        if PM_PROBE:
            _pm("ingest_none", sym=symbol, per=period, src=src, cache=_pm_cache,
                fetch=_pm_ms["fetch"], ms=int((time.time() - _pm_t0) * 1000))
        return 0
    try:
        d = df.copy()
        d["_bt"] = pd.to_datetime(d["datetime"].astype("int64"), unit="ns") + _dt.timedelta(hours=8)
        d = d[d["_bt"] <= pd.Timestamp(cutoff)]        # 只留已收盘
        if PM_PROBE:      # [PM] 段2: DataFrame 预处理(copy + 时间戳 + cutoff 过滤)
            _pm_ms["prep"] = int((time.time() - _pm_t0) * 1000)
        if d.empty:
            return 0
        atomic = src
        # ---------------------------------------------------------------- 换月检测(2026-10-17)
        # 天勤主连 K 线 = 当前主力合约的完整历史(无拼接): 换月后实时口径整体切换为
        # 新合约价格, 而 ingest 是增量语义(只写 >coverage.max_time 的新 bar),
        # 历史段永远停留在旧合约 -> 仓库成"多合约拼凑序列"。
        # MACD(12,26,9) 全程 EMA 递推: 旧口径几百点的差异一路影响到当前 bar,
        # 恰好骑在交叉线上的 bar, 死叉/金叉落点被挤错位(10-16 乙二醇 60m 实锤:
        # 监控列表 22:00 死叉 vs K 线图 21:00, 同算法不同数据)。
        # 处置: real 与已记录值不同 -> 清该 (symbol, atomic) 全部历史
        #       (bar/ind/coverage) -> 本次序列全量重灌。新品种首次进来时库本就是
        #       空的, "清+全量灌" = 原行为, 零副作用。roll 在重灌成功后记录,
        #       中途失败则 roll 不更新, 下次 ingest 自动重来, 不会锁死半清状态。
        full_reload = False
        if KLINE_ROLL_REFRESH_ENABLED and real:
            try:
                prev_real = ks.get_roll(symbol, atomic)
            except Exception:
                prev_real = None
            if prev_real != real:
                try:
                    ks.purge_symbol_period(symbol, atomic)
                    _purge_recent_signals(symbol)
                    _bump("roll_refresh", 1)
                except Exception as _pe:
                    _set_error(f"roll refresh {symbol}/{period}: {_pe}")
                    return 0
                full_reload = True
        if PM_PROBE:      # [PM] 段3: 换月检测 + 增量过滤(get_roll + get_coverage)
            _pm_ms["rollchk"] = int((time.time() - _pm_t0) * 1000)
        if not full_reload:
            # 只写比库里更新的(增量, 幂等)
            try:
                cov = ks.get_coverage(symbol, atomic) or {}
            except Exception:
                cov = {}
            last = cov.get("max_time")
            if last:
                d = d[d["_bt"] > pd.Timestamp(last)]
                if d.empty:
                    if PM_PROBE:      # [PM] 埋点: 取到了但无新 bar(最常见路径) —— 跑完删
                        _pm("ingest_nochange", sym=symbol, per=period, src=src,
                            cache=_pm_cache, last=str(last)[5:19],
                            fetch=_pm_ms["fetch"], prep=_pm_ms["prep"],
                            rollchk=_pm_ms["rollchk"],
                            ms=int((time.time() - _pm_t0) * 1000))
                    return 0
        rows = []
        for i in range(len(d)):
            c = _num(d["close"].iloc[i])
            if c is None or c <= 0:
                continue
            rows.append({
                "bar_time": d["_bt"].iloc[i].to_pydatetime(),
                "open": _num(d["open"].iloc[i]), "high": _num(d["high"].iloc[i]),
                "low": _num(d["low"].iloc[i]), "close": c,
                "volume": _num(d["volume"].iloc[i]) if "volume" in d.columns else 0,
                "oi": _num(d["open_interest"].iloc[i]) if "open_interest" in d.columns else None,
            })
        if not rows:
            return 0
        # 🔴 [PM] klen = 本次取回的 bar 总行数(df 全长, 不是新增的 rows)。
        #    _fetch_kline_df 只返回 (df, real), 天勤对象 k 不在本作用域, 故用 len(df)。
        klen = len(df) if PM_PROBE else 0
        ks.upsert_bars(symbol, atomic, rows)
        if PM_PROBE:      # [PM] 段4: upsert_bars 写库
            _pm_ms["upsert"] = int((time.time() - _pm_t0) * 1000)
        # 🔴 2026-10-15 修复(性能 P0): 写完 bar 必须刷新 coverage。
        # coverage.max_time 是"增量过滤"的唯一依据(见上 cov/max_time -> d['_bt'] > last)。
        # 此前实时 ingest 链路从不调 refresh_coverage(只在 tmp/backfill_*.py 离线脚本与
        # AsyncWriter 的 coverage 队列里调), 导致 coverage.max_time 长期停在夜盘(实测
        # KQ.m@SHFE.cu 1m: bar 表已到 13:34/880根, coverage 却是 00:59/740根) ->
        # 每轮 ingest 都把全部历史 bar 判定为"新"重复重写 + recompute_forward 全量重算指标
        # (420 组合 x 每轮 -> 摄入极慢, 页面看起来"没数据")。
        # 口径说明: 派生周期与源周期共用同一份 bar/ind/coverage(atomic = src),
        # coverage 只有一个 5m 行与一个 day 行 —— 派生周期不再单列。
        try:
            ks.refresh_coverage(symbol, atomic)
        except Exception as _ce:
            _set_error(f"coverage {symbol}/{period}: {_ce}")
        # 🔴 [PM] 埋点: refresh_coverage 单独计时(临时, 跑完删)
        if PM_PROBE:
            _pm_ms["refresh"] = int((time.time() - _pm_t0) * 1000)
        # 指标层补算(仓库 MACD 是审计/对账用; 判定侧自己按读窗重算, 不依赖此表)。
        # 2026-10-15: 改用 calc_incremental(幂等, 只写"表中缺失"的行)。
        # 原先调 recompute_forward —— 它每轮都对全部 ~800 根重算并 upsert 全部行,
        # 420 组合热路径上是纯浪费; 两者口径逐位一致(都取全窗 compute_all)。
        # 🔴 [2026-10-20 用户裁定] 加节流: 只在"启动后补齐窗口"内补, 运行期跳过
        # (判定侧读不到指标表会自动回退 compute_all 现算, 亚毫秒级, 结果一致)。
        # 回滚: 置环境变量 IND_RECALC_MODE=always 即恢复改动前的每拍补算行为。
        if _ind_recalc_due(symbol, atomic):
            ks.calc_incremental(symbol, atomic)
        # 🔴 [PM] 埋点: calc_incremental 单独计时(临时, 跑完删)
        if PM_PROBE:
            _pm_ms["calc"] = int((time.time() - _pm_t0) * 1000)
        # 换月跟踪: 重灌成功才记录主力名(失败时 roll 不更新 -> 下次继续触发重刷)
        if KLINE_ROLL_REFRESH_ENABLED and real:
            try:
                ks.set_roll(symbol, atomic, real)
            except Exception:
                pass
        _bump("ingested", len(rows))
        if PM_PROBE:      # [PM] 埋点: 成功落库 + 分段明细 —— 跑完删
            _pm("ingest_ok", sym=symbol, per=period, src=src, cache=_pm_cache,
                rows=len(rows), roll=int(full_reload),
                len=klen, fetch=_pm_ms["fetch"], prep=_pm_ms["prep"],
                rollchk=_pm_ms["rollchk"], upsert=_pm_ms["upsert"],
                refresh=_pm_ms["refresh"], calc=_pm_ms["calc"],
                ms=int((time.time() - _pm_t0) * 1000))
        return len(rows)
    except Exception as e:
        _set_error(f"ingest {symbol}/{period}: {e}")
        return 0


def _kline_obj_ready(slot, symbol, period):
    """该标的该周期是否【已有可用的 kline 对象】(已在缓存里)。

    供尾盘补齐做预检: 没有对象就跳过, 绝不新建 —— 新建对象 = 空对象 = 白等 15 秒
    + 顶爆会话对象预算。判据复用 _probe_ready_now(它只读 slot._kline_cache, 零等待)。

    返回 True/False; 探针无法判断时返回 False(保守跳过, 不冒险新建)。
    """
    try:
        r = _probe_ready_now(slot, symbol, period)
        # _probe_ready_now 语义:
        #   True  = 对象在缓存里且已填满(>=count) -> 可以补
        #   False = 对象在缓存里但【没填满】      -> 可以试(数据可能正在来), 但多半要等
        #   None  = 【对象不存在】                -> 必须跳过(新建 = 空对象 = 白等 15 秒)
        if r is None:
            return False        # 对象不存在 -> 跳过, 不新建
        return True             # 对象在(填满或未满) -> 允许试一次
    except Exception:
        return False


def backfill_intraday_tail(slot, symbols, periods, count_override=None, with_detail=False):
    """收盘后尾盘补齐(2026-10-15 修复, 实锤 60/60 品种 1m 全停在 14:55):
    天勤对不活跃合约的日内 kline 对象(在盘中创建)尾盘那几根 bar(14:56~14:59)未及时固化,
    首次收盘 ingest 漏掉 -> 监控尾盘信号整体缺失。用"不同 count 强制新建 kline 对象"
    (天勤缓存键含 count, 新键=新对象, 会按当前服务端已固化的完整序列填充)重新拉取,
    把漏掉的尾盘 bar 补进仓库。幂等(只写比 coverage.max_time 更新的)。

    仅作用于日内周期(1m/5m/15m/30m/60m); day/week/month/quarter 不走此路径。
    count_override 默认 WIN+20(新键), 顺序处理 + 小憩, 避免一次性瞬时对象过多冲击订阅。

    🔴 [2026-10-20 用户要求] with_detail=True 时返回 (总根数, {period: 根数}),
       供调用方打印"补了多久/各周期补了多少"的时间记录(可复盘)。

    🔴 [2026-10-20 17:05 关键修复] 尾盘补齐【不新建对象】了。
       原实现每次用 count_override=320 -> count 是天勤缓存键的一部分 -> 每只都新建
       kline 对象 -> 新对象里没有数据 -> 就绪判据永不满足 -> 每只干等
       INGEST_WAIT_SEC(15s) -> 一轮 87 只 x 4 周期 = 87 分钟, 而 _maybe_backfill_tail
       每 20 分钟触发一次, 永远追不上; 且 348 个新对象顶爆会话预算(420),
       实锤 GIL 被占 -> /api/scan 响应 66 秒, 页面信号停在 11:43。
       现在: count_override 不再传 -> 复用【实时已在用的】对象(同一个 count 键),
       数据已在内存里, 立即就绪, 补齐变成"读已就绪的对象"而不是"新建并干等"。
       新建对象的能力保留在 count_override 显式传入时(仅用于确实需要绕开陈旧对象的场景)。
    """
    intraday = [p for p in (periods or []) if p in DUR]
    if not intraday or not symbols:
        return (0, {}) if with_detail else 0
    # 🔴 关键: 不传 count_override -> 复用实时链路的同一 count 键(数据已在内存, 立即就绪)
    _count = count_override
    _total = 0
    _detail = {}
    for period in intraday:
        cutoff = _closed_cutoff(period)
        _p_n = 0
        for sym in symbols:
            # 🔴🔴 [2026-10-20 17:30 关键修复] 【只补"对象已就绪"的标的】
            #   实锤根因: _get_kline_obj 会先试真实合约(新 key)再回退连续合约(又一个新 key),
            #   两者都不在 slot._kline_cache 时就【新建两个 kline 对象】, 而新对象里没有数据
            #   -> 就绪判据(cur>=count and head_ok)永不满足 -> 每只干等 INGEST_WAIT_SEC(15s)
            #   -> 一轮 87 只 x 4 周期 = 87 分钟, 且新建 348 个对象顶爆会话预算(420)
            #   -> GIL 被占, /api/scan 响应 66 秒, 页面信号停在 11:43。
            #   现在: 补齐前先看【该标的是否已有可用的 kline 对象】, 没有就跳过(不新建、不等待)。
            #   语义: 尾盘补齐的用途是"把【已存在的对象】里晚固化的尾盘 bar 补进仓库",
            #         而不是"给没有对象的标的凭空造一个" —— 后者由实时监控链路负责。
            if not _kline_obj_ready(slot, sym, period):
                continue
            try:
                _p_n += ingest_closed_bars(slot, sym, period, cutoff=cutoff, count_override=_count)
            except Exception:
                pass
            time.sleep(0.05)   # 批间小憩, 降瞬时订阅压力
        if _p_n:
            _detail[period] = _p_n
        _total += _p_n
    if with_detail:
        return _total, _detail
    return _total


def _num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if f != f or f in (float("inf"), float("-inf")):
        return None
    return f


def _purge_recent_signals(symbol, days=7):
    """换月重刷时作废该标的最近 days 天的信号历史(2026-10-17)。

    理由: 信号是"新 bar 收盘事件"驱动, 只判最近一根; 历史重刷后那些 bar 不会
    重新判定(已超出取值窗口), 不清则列表永远残留旧口径的错误信号
    (10-16 乙二醇 60m: 22:00 假死叉会一直挂在列表里)。
    只删 scan_time 在最近 days 天内落库的行, 不动更早的有效信号。
    """
    from services import futures_db
    conn = futures_db.get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM t_scan_signal_history WHERE symbol=%s AND scan_time >= %s",
                (symbol, datetime.now() - _dt.timedelta(days=days)))
        conn.commit()
    finally:
        conn.close()


def _ma_at(closes, i, k):
    """第 i 根(0-based)处的 k 周期简单移动均线; 不足 k 根返回 None。

    与监控列表"最新价"同口径: 同一根 bar 的收盘价序列上取 MA,
    供前端在涨跌幅旁渲染 60/20 标签(均线高于现价=绿, 低于=红)。
    """
    if i is None or k is None or k <= 0:
        return None
    if i < k - 1 or i >= len(closes):
        return None
    seg = closes[i - k + 1:i + 1]
    if len(seg) < k:
        return None
    return _num(sum(seg) / k)


# ---------------------------------------------------------------- 判定
def _resolve_rules(symbol, rules, symbol_rules):
    """逐标的规则: 命中 symbol_rules 则用该标的的"最严合并集"(同 _scan_one)。"""
    if symbol_rules:
        _sr = symbol_rules.get(symbol)
        cand = None
        if isinstance(_sr, dict):
            cand = _sr.get("rules")
        elif isinstance(_sr, list):
            cand = _sr
        if cand:
            return cand
    if rules:
        return rules
    # 🔴 [2026-10-21 16:20 jd 14:45 金叉漏报实锤] 回放/复判路径(rules=None)的规则源统一:
    #   judge_closed(复判) / _judge_at(补扫逐根回放) 的 rules 形参为 None 时, 原来直接返回
    #   None -> _rules_for_pinned_bar(None) = 空规则集 -> 回放一个信号都判不出(静默);
    #   或调用方误用 DEFAULT_RULES(trend_mode="match") -> "下降趋势中的金叉"被旧口径滤掉
    #   (与实时 trend 口径不一致, 2026-10-21 上午 edge_scan_loop 同族问题的最后一处残留)。
    #   统一回退到监控规则源(与实时判定同一份), 保证"实时报得出的, 回放也报得出"。
    try:
        from services import futures_kline as fk
        _mr = fk._monitor_rules()
        if _mr:
            return _mr
    except Exception:
        pass
    return rules or []


def _template_tags(symbol, symbol_rules, symbol_tpl):
    _sr = symbol_rules.get(symbol) if symbol_rules else None
    tps = None
    if isinstance(_sr, dict):
        tps = _sr.get("templates") or []
    if symbol_tpl is not None:
        _st = symbol_tpl.get(symbol)
        if isinstance(_st, dict):
            tps = _st.get("templates") or []
        elif isinstance(_st, list):
            tps = _st
    ids, names = [], []
    for t in (tps or []):
        if not isinstance(t, dict):
            continue
        if t.get("id") is not None:
            ids.append(t["id"])
        if t.get("name"):
            names.append(t["name"])
    return ids, names


def _is_cross_rule_type(t):
    """交叉类规则(需 recent_bars 窗口放宽的三种): macd_cross / ma_cross / kdj_cross。

    [2026-11-16] ma_cross/kdj_cross 加入 —— 否则补扫逐根回放/取值窗口会因
    recent_bars=3 扫不到中段 bar, 补扫静默漏信号(2026-10-13 macd 实锤过的同款坑)。"""
    return str(t or "").startswith("macd_cross") or str(t or "") in ("ma_cross", "kdj_cross")


def _rules_for_pinned_bar(rules, n_bars):
    """判定"指定的那一根 bar"时, 把 recent_bars 放宽到覆盖整窗。

    为什么必须放宽(2026-10-13 实锤坑):
      macd_cross 规则的 recent_bars 默认 3, 语义是"只看最近 3 根"(实时在线行为, 正确)。
      但本模块判定的是【已被 pin 死的某一根 bar】(定稿制/补扫逐根回放), 该 bar 可能在
      窗口中段 —— recent_bars=3 会让 detect_signals 根本扫不到它, 补扫静默漏信号。
      我们判完后已用 `s.get("idx") == pos` 精确过滤, 放宽窗口不会引入额外信号。
    """
    out = []
    for r in (rules or []):
        if not isinstance(r, dict):
            continue
        if _is_cross_rule_type(r.get("type")):
            r2 = dict(r)
            p = dict(r2.get("params") or {})
            cur = p.get("recent_bars")
            try:
                cur_i = int(cur) if cur is not None else 3
            except (TypeError, ValueError):
                cur_i = 3
            if cur_i < n_bars:
                p["recent_bars"] = int(n_bars)
            r2["params"] = p
            out.append(r2)
        else:
            out.append(r)
    return out


def _rules_for_take_window(rules, take_bars, n_bars):
    """把规则的 recent_bars 对齐到用户设置的「取值根数」(每周期一个值)。

    语义(用户 2026-10-13 确认): 最近 N 根【已收盘】bar 内出现过状态就记录。
    与【被 pin 死的那一根】判定(_rules_for_pinned_bar)是两种不同场景:
      - 取值窗口(本函数): 允许最近 take_bars 根都算, 命中就记录(各自归自己的 bar_time);
      - pin 判定: 只认指定那一根, 但 recent_bars 要放宽到能扫到它, 否则中段 bar 扫不到。
    这里取 max(用户取值根数, 已有值), 保证用户设得越大越宽松; 用户设得比 pin 需要的
    小也不影响 pin 路径(pin 路径走 _rules_for_pinned_bar)。
    """
    out = []
    for r in (rules or []):
        if not isinstance(r, dict):
            continue
        if _is_cross_rule_type(r.get("type")):
            r2 = dict(r)
            p = dict(r2.get("params") or {})
            try:
                cur = int(p.get("recent_bars") or 0)
            except (TypeError, ValueError):
                cur = 0
            want = max(cur, int(take_bars or 1))
            if want > n_bars:
                want = n_bars
            p["recent_bars"] = want
            r2["params"] = p
            out.append(r2)
        else:
            out.append(r)
    return out


def _boll_dirs_row(closes, n=20, k=2):
    """本周期 BOLL 三轨方向(末根 vs 前一根): 1=上行 -1=下行 0=持平; 算不出返回 None。

    [2026-10-27] 与 scan_engine._boll_dirs 同口径 —— 期货监控列表"BOLL方向"列,
    用户裁定按【本时间范围】(行周期)计算; 随 signal_json 落库/内存累积自动带到行上。"""
    try:
        closes = list(closes)
        if len(closes) < n + 2:
            return None
        bu, bm, bl = indicators.boll(closes, n, k)

        def _d(series):
            vals = [v for v in series[-3:] if v is not None]
            try:
                a, b = float(vals[-1]), float(vals[-2])
            except Exception:
                return 0
            if a > b:
                return 1
            if a < b:
                return -1
            return 0
        return {"u": _d(bu), "m": _d(bm), "l": _d(bl)}
    except Exception:
        return None


def _stamp_signals(signals, df, bars, period):
    """给每个信号打上【它自己所在 bar】的时间(不是扫描时刻, 也不是末根时间)。

    这是"不报之前日期金叉"的关键: idx=i 的信号归属 bars.index[i],
    而不是"今天"或"末根"。判定输出与落库都以这个 bar_time 为准。
    """
    n = len(df)
    closes = list(df["close"])
    # [2026-10-16] MA60/MA20 盖【行级末根】值(与 item.close/落库 close_price 同根):
    #   库里 close_price 取的是 item.close(末根), 不是信号自身 bar 的收盘价,
    #   所以随 signal_json 落库的 MA 也必须同口径, 否则重启后从库回填的条目、
    #   扫描历史弹窗里"最新价 vs MA"不同根 -> 配色错。
    row_ma60 = _ma_at(closes, n - 1, 60)
    row_ma20 = _ma_at(closes, n - 1, 20)
    # [2026-10-27] 本周期 BOLL 三轨方向(行级末根口径, 与 ma60/ma20 同根), 随信号落库/累积
    _bd = _boll_dirs_row(closes)
    for s in signals:
        s["boll_u_dir"] = (_bd["u"] if _bd else None)
        s["boll_m_dir"] = (_bd["m"] if _bd else None)
        s["boll_l_dir"] = (_bd["l"] if _bd else None)
    for s in signals:
        i = s.get("idx")
        if i is None or not (0 <= i < n):
            s["trigger_time"] = None
            continue
        t = pd.Timestamp(bars.index[i])
        s["trigger_time"] = t.strftime("%Y-%m-%d %H:%M")
        s["trigger_time_ns"] = int(t.tz_localize("Asia/Shanghai").tz_convert("UTC").value)
        s["bar_time"] = t.to_pydatetime()
        s["ma60"] = row_ma60
        s["ma20"] = row_ma20
    return signals


def _empty_judge_result(symbol):
    """"已判定但无信号"的空结果(2026-10-20 21:00, 见 judge_closed docstring)。

    字段与有信号结果保持同构(signals 为空), 让 scan_period_from_store 的
     judged 推进/去重/分组逻辑无需任何特例分支。
    """
    # [2026-11-19] display_name 中文兜底: 空结果此前直接把裸码当 display_name,
    #   一旦进入页面即显示原始代码(如 KQ.m@CZCE.SH)。统一走 symbol_display_name。
    try:
        from services import futures_db as _fdb
        _dn = _fdb.symbol_display_name(symbol, symbol)
    except Exception:
        _dn = symbol
    return {
        "symbol": symbol, "real_symbol": symbol, "display_name": _dn,
        "close": None, "change": None, "change_pct": None,
        "ma60": None, "ma20": None, "signals": [],
    }


def judge_closed(symbol, period, slot=None, rules=None, cutoff=None,
                 only_bar_time=None, symbol_rules=None, symbol_tpl=None):
    """判定该周期【最近 N 根已收盘 bar】上的信号(N = 设置里的「取值根数」)。

    only_bar_time=None -> 取值窗口模式: 最近 take_bars 根已收盘 bar 内出现过状态就记录,
                          每个信号归属自己那一根的 bar_time;
    only_bar_time 有值 -> pin 模式: 只判定该时刻那一根(补扫逐根回放用)。

    🔴 [2026-10-20 21:00] 返回值语义收紧(为"中间 bar 缺口检测"铺路):
       有信号   -> {..., "signals": [..]}          (同旧行为)
       无信号   -> {..., "signals": []}            (旧: None) —— 空结果也是"已判定",
                   让调用方把 judged 推进到该 bar, 否则无信号标的每拍重复判同一根,
                   且批量落库后"跳过了哪些中间 bar"根本无从发现;
       判定异常 / 窗口不足 MIN_BARS -> None         (旧行为不变, 不推进 judged,
                   下一拍重试保持自愈; 盘内补扫会兜底)。
    🔴 取值窗口里的 bar 全部【已收盘】(cutoff 已排除成型 bar), 所以放宽到 N 根
       并不会让幻影信号回来 —— 幻影的根因是"判定成型中的 bar", 不是"看多根"。
    """
    from services import scan_engine as se   # 延迟导入: 避免与 scan_engine 循环依赖
    from services import kline_settings as ks_set
    try:
        cfg_rules = _resolve_rules(symbol, rules, symbol_rules)
        # [2026-11-16] 周期裁剪: rule.params.periods 有值的规则(如 MA5/10 仅日线)只在
        # 指定周期判定; 老规则无该参数, 行为零变化。
        cfg_rules = se.filter_rules_for_period(cfg_rules, period)
        cutoff = cutoff if cutoff is not None else _closed_cutoff(period)
        bars = load_window(symbol, period, cutoff=cutoff)
        if bars is None or len(bars) < MIN_BARS:
            _bump("skipped_short")
            return None
        df = _bars_to_df(bars)
        n = len(df)
        # 指标来源: 优先读指标库中已算好的全指标(2026-10-14 优化);
        # 派生周期/覆盖不足/开关关闭 -> 回退现算(正确性优先)。
        ind = None
        if _ind_from_store_enabled():
            ind = _ind_from_store(symbol, period, bars)
        if ind is None:
            ind = indicators.compute_all(df)
        tids, tnames = _template_tags(symbol, symbol_rules, symbol_tpl)

        if only_bar_time is not None:
            # pin 模式: 只认指定那一根
            target = pd.Timestamp(only_bar_time)
            if target not in bars.index:
                return None
            pos = int(bars.index.get_loc(target))
            signals = se.detect_signals(df, ind, _rules_for_pinned_bar(cfg_rules, n))
            picked = [s for s in signals if s.get("idx") == pos]
        else:
            # 取值窗口模式: 最近 take_bars 根已收盘 bar 内出现过状态就记录
            take = ks_set.get_take_bars(period)
            lo = max(0, n - max(1, int(take)))
            signals = se.detect_signals(df, ind, _rules_for_take_window(cfg_rules, take, n))
            picked = [s for s in signals
                      if s.get("idx") is not None and lo <= int(s["idx"]) < n]
        if not picked:
            return _empty_judge_result(symbol)     # 无信号: 空结果(已判定), 见 docstring
        if (tids or tnames):
            for s in picked:
                s["template_ids"] = tids
                s["template_names"] = tnames
        picked = _stamp_signals(picked, df, bars, period)
        picked = [s for s in picked if s.get("trigger_time")]
        if not picked:
            return _empty_judge_result(symbol)     # 无信号: 空结果(已判定)
        close_pos = n - 1
        close_val = _num(df["close"].iloc[close_pos])
        pre_settlement = None
        if slot is not None:
            try:
                q = slot.client.get_quote(symbol)
                pre_settlement = _num(getattr(q, "pre_settlement", None))
            except Exception:
                pass
        if pre_settlement is None or pre_settlement <= 0:
            pre_settlement = _num(df["open"].iloc[0])
        change = change_pct = None
        if close_val is not None and pre_settlement and pre_settlement > 0:
            change = round(close_val - pre_settlement, 4)
            change_pct = round((change / pre_settlement) * 100, 2)
        # [2026-10-16] 行级 MA60/MA20: 取窗口最后一根(=行内"最新价"同一根),
        # 供监控列表在涨跌幅旁渲染均线标签; 不足周期根数时为 None(前端不渲染)。
        closes_all = list(df["close"])
        ma60 = _ma_at(closes_all, n - 1, 60)
        ma20 = _ma_at(closes_all, n - 1, 20)
        _bump("judged")
        return {
            "symbol": symbol, "real_symbol": symbol,
            "display_name": se._symbol_display_name(symbol, symbol),
            "close": close_val, "change": change, "change_pct": change_pct,
            "ma60": ma60, "ma20": ma20,
            "signals": picked,
        }
    except Exception as e:
        _set_error(f"judge {symbol}/{period}: {e}")
        return None


# ---------------------------------------------------------------- 幂等落库
def _existing_keys(period, symbols, bar_time=None, bar_from=None, bar_to=None):
    """一次查询拿到本批 (symbol, rule_id, signal_type, trigger_time) 已存在的集合。

    bar_time: 精确时刻(= 单根);
    bar_from/bar_to: 区间(取值根数放开后一批可能跨多根 -> 一次范围查询搞定, 避免 N 次往返)。
    """
    syms = [s for s in symbols if s]
    if not syms:
        return set()
    out = set()
    try:
        from services import futures_db
        conn = futures_db.get_connection()
        try:
            with conn.cursor() as cur:
                if bar_from is not None and bar_to is not None:
                    where_t = "AND trigger_time >= %s AND trigger_time <= %s"
                    targs = [bar_from, bar_to]
                else:
                    where_t = "AND trigger_time = %s"
                    targs = [bar_time]
                B = 400
                for i in range(0, len(syms), B):
                    chunk = syms[i:i + B]
                    ph = ",".join(["%s"] * len(chunk))
                    cur.execute(
                        "SELECT symbol, rule_id, signal_type, trigger_time "
                        "FROM t_scan_signal_history "
                        f"WHERE period=%s {where_t} AND symbol IN ({ph})",
                        tuple([period] + targs + chunk))
                    for r in cur.fetchall():
                        out.add((r[0], r[1] or "", r[2] or "", r[3]))
        finally:
            conn.close()
    except Exception as e:
        _set_error(f"dedup query: {e}")
    return out


def _mk_result(period, long_items, short_items, extra=None):
    r = {
        "ok": True,
        "scan_time": datetime.now().isoformat(timespec="seconds"),
        "period": period,
        "live_only": bool(extra and extra.get("live_only")),
        "live_data": True,
        "elapsed": round((extra or {}).get("elapsed", 0.0), 2),
        "stats": {
            "total": (extra or {}).get("total", 0),
            "scanned": (extra or {}).get("scanned", 0),
            "failed": (extra or {}).get("failed", 0),
            "no_live": 0,
            "long_count": len(long_items),
            "short_count": len(short_items),
            # 🔴 [2026-10-20 21:00] 中间 bar 缺口(本拍只判了末根, 被跳过的中间 bar 所属标的)。
            #   上层 _period_loop 据此触发一次盘内补扫; 空列表 = 无缺口。
            "gap_symbols": list((extra or {}).get("gap_symbols") or []),
            # 🔴 [2026-11-17] 缺口起点(sym -> bar_time), 供精准补判只回放缺口小段。
            "gap_starts": dict((extra or {}).get("gap_starts") or {}),
        },
        "long": long_items,
        "short": short_items,
    }
    return r


def _side_split(item):
    long_s = [s for s in item["signals"] if s.get("side") == "long"]
    short_s = [s for s in item["signals"] if s.get("side") == "short"]
    out = []
    for sigs, side in ((long_s, "long"), (short_s, "short")):
        if sigs:
            it = {k: v for k, v in item.items() if k != "signals"}
            it["signals"] = sigs
            out.append((side, it))
    return out


def scan_period_from_store(symbols, slot, period="day", rules=None, max_workers=8,
                           executor=None, symbol_rules=None, symbol_tpl=None,
                           judged=None, skip_ingest=False, ingest_delegate=None):
    """收盘事件驱动的一拍: ingest 新收盘 bar -> 只对"新的已收盘 bar"判定 -> 幂等结果。

    judged: {symbol: 最后判定的 bar_time(datetime)}, 跨拍去重(同一根 bar 只判一次)。
             传 None 则每拍都判最近一根已收盘 bar(靠落库幂等兜底)。
    skip_ingest: True = 本拍【完全不发起取数】(休市期"不补根数"用), 但 judge 段照跑。
             见 _period_loop 的 IDLE_JUDGE_ONLY 说明。
    ingest_delegate: 可调用 obj(period, symbols) -> bool。缺口标的数 >= HANDOFF_MIN 时
             调用它把取数【整体移交】给多账户补数线程(非阻塞); 返回 True 则本拍不取数
             直接判定(补数与监控两边同时进行, 用户 2026-10-20 裁定); 返回 False/异常
             则本线程照旧全量 ingest(零风险回退)。传 None = 完全不移交(旧行为)。

    stats.gap_symbols: 本拍发现"跳过了中间 bar"的标的(批量落库后出现) —— 上层据此
             触发一次盘内补扫(scan_engine._catchup_gap), 否则中间 bar 的信号永久丢失。
    """
    t0 = time.time()
    rules = rules or []
    judged = judged if judged is not None else {}
    cutoff = _closed_cutoff(period)

    # 🔴 [2026-10-21] 派生周期(15m/30m/60m)的【读窗口 cutoff 与取窗根数】必须按源周期(5m)口径,
    #   否则 target 选择会把快窗过滤成空 -> 整拍跳过 -> 实时判定整周期失效。
    #   病灶(用户 2026-10-21 11:00 实锤): 15m 桶 10:00(10:15 闭合) 落库拖到 10:18~10:30,
    #   全靠补扫兜; 桶 10:45(11:00 闭合) 却 11:00:26 准点 —— 节奏取决于补扫何时跑。
    #   原因: cutoff = _closed_cutoff("15m") = floor(now,15m)-15m = 10:00(10:15:10 时),
    #         而最近 2 根源 bar 是 [10:10, 10:05] -> bars.index <= 10:00 过滤成 0 根 -> continue,
    #         直到 10:30 cutoff 跳到 10:15 才判得出桶 10:00 -> 整整晚一个周期。
    #   修法: 窗口 cutoff 取【源周期已收盘上界】(15m -> _closed_cutoff("5m") = 10:10),
    #         且源 bar 根数要够【构成一个完整桶】(15m 需 3 根 5m -> 取 4 根留余量),
    #         否则会拿残缺桶(缺首根)去判定 -> 指标失真。
    #   ⚠️ 只改"读窗口"这一路; 完结判定(_est/完结上界)仍用本周期 cutoff, 语义不变。
    _win_cut = cutoff
    _win = 2
    if period in DERIVED and SRC_OF.get(period) == "5m":
        try:
            _sc = _closed_cutoff("5m")
            if _sc > _win_cut:
                _win_cut = _sc
            _win = max(2, int(DERIVE_FACTOR.get(period, 1)) + 1)
        except Exception:
            pass

    # ================================================================ 完结短路
    # [2026-10-20 用户裁定] 先判完结, 完结则【完全不发起取数】(原行为是取完再丢弃):
    #   原来每拍对 symbols 逐只走 ingest_closed_bars -> _fetch_kline_df(读天勤内存序列)
    #   + df.copy/to_datetime + get_roll + get_coverage, 开销付出后才比对 max_time
    #   发现"没新 bar"写 0 根。实锤 3062 次/分钟里 99% 是这种空转。
    #   现在: 一次 coverage 全表快照(TTL 3s) -> 只对【未完结】的标的取数。
    #   坑3 兜底: 完结上界含盘次封顶 + cutoff 每拍重算(推进即自动解禁) +
    #   gap_flag=1 一律判未完结 -> 天勤漏推一根时下一拍就会重新取数, 不会成永久缺口。
    _need = list(symbols or [])
    _est = {}                # 完结标的的"最后一根已收盘 bar"上界估计(judge 阶段免查库用)
    if COMPLETE_SHORTCUT_ENABLED and period not in COMPLETE_NO_PERIODS and symbols:
        try:
            ub = complete_upper_bound(period)
            src = SRC_OF.get(period, period)
            _snap = coverage_snapshot(period=src)
            if _snap:
                _n = []
                for sym in symbols:
                    row = _snap.get((sym, src))
                    ok = False
                    if row and not row.get("gap_flag"):
                        mt = row.get("max_time") or row.get("last_closed_time")
                        if mt is not None:
                            try:
                                ok = pd.Timestamp(mt) >= pd.Timestamp(ub)
                            except Exception:
                                ok = False
                            if ok:
                                # load_window 的末根 bar_time 恒 <= min(库末根, cutoff)
                                # (派生周期同理: 其末根标签 <= 源周期末根 bar_time)
                                _est[sym] = min(pd.Timestamp(mt), pd.Timestamp(cutoff))
                    if not ok:
                        _n.append(sym)
                _need = _n
                _bump("skip_complete", len(symbols) - len(_n))
            # _snap 为 None(查库失败) -> _need 保持全量, 保守取数, 不因优化丢数据
        except Exception as e:
            _set_error(f"complete_gate {period}: {e}")
            _need = list(symbols or [])
            _est = {}
    # --------------------------------------------------------------- 1) ingest
    # [PM] 埋点: 一拍分段计时(临时, 跑完删)。pm_ing0/monotonic 只在 PM 开启时有值。
    pm_ing0 = time.time() if PM_PROBE else 0.0
    # 🔴 [2026-10-20 16:20] 接上停机锚点: 启动后的【第一拍】读一次 coverage 锚点,
    #   判定"上一轮完结时间与本轮是否紧邻"。不紧邻(停机过/落后多) -> 需要补根数;
    #   紧邻 -> 不补, 直接走下面的完结短路(逐标的判断)。
    #   结果缓存在 _ANCHOR_STATE, 只算一次, 不会每拍查库。
    #   回滚: 置环境变量 ANCHOR_DISABLE=1 即完全不做锚点判定(等同改动前)。
    if not ANCHOR_DISABLE:
        try:
            _anc = _read_boot_anchor()
            if _anc.get("checked") and _anc.get("need_backfill"):
                # 需要补: 强制走全量取数(忽略下面的完结短路), 把停机期间的缺口补齐
                _need = list(symbols or [])
                _est = {}
        except Exception as e:
            _set_error(f"anchor_gate {period}: {e}")
    # 🔴 [2026-10-20 21:00] 补数移交: 缺口大 -> 取数整体交给多账户补数线程, 本拍直接判定。
    #   原行为: 本线程对 _need 全量 ingest, 停机重启后一拍几分钟, 监控判定被堵
    #           (用户实锤: "补充完了, 然后才会触发监控")。
    #   现在: delegate 非阻塞入队即返回; 补数线程按账户并行填仓库, 本拍照常 judge,
    #          两边同时进行。重复的 bar 由 ingest 增量语义 + upsert 幂等天然去重。
    #   移交被拒(补数线程没起来/队列满) -> 返回 False, 本线程照旧全量 ingest, 零风险。
    _handed_off = False
    if (HANDOFF_ENABLED and ingest_delegate is not None and not skip_ingest
            and _need and len(_need) >= HANDOFF_MIN):
        try:
            _handed_off = bool(ingest_delegate(list(_need), period))
            if _handed_off:
                _bump("handoff", len(_need))
        except Exception as e:
            _set_error(f"ingest_delegate {period}: {e}")
            _handed_off = False
    # 🔴 [2026-10-20 G 方案·用户裁定] "补一个, 监控一个" —— 不再等全部标的取完再判。
    #
    # 🔴 [2026-10-20 15:55 修正] 本段由【总开关 SCAN_SPLIT_GATE 控制, 默认 0(关闭)】。
    #   自查发现原实现有语义 bug: `_batch = pm_ready + pm_wait` 把【已就绪】的也全量 ingest 了
    #   (实测 ready=86 batch=87 ms=113763), 等于没优化还多跑一轮探针。
    #   现默认走回原串行全量(干净逻辑), 保留本段代码便于回退/对比。
    #   需要重新启用时: 置环境变量 SCAN_SPLIT_GATE=1。
    #
    # 原设计说明(保留):
    #   1) 先用一次【零等待的探测】把"已经填满序列"的标的挑出来(见 _split_ready);
    #   2) 只对这部分跑 ingest -> 立即进 judge;
    #   3) 未就绪的按【轮转切片】处理(每拍只处理 INGEST_ROTATE_BUDGET 个)。
    pm_ready, pm_wait = ([], [])
    if SCAN_SPLIT_GATE and symbols:
        try:
            # 🔴 必须【按 symbol 排序】再做轮转: _need 来自 coverage 快照(dict 序),
            #   每拍顺序可能不同 -> 若按不稳定的下标切片, 某些标的会反复被跳过(饥饿)。
            pm_ready, pm_wait = _split_ready(slot, sorted(_need), period)
        except Exception as e:
            _set_error(f"split_ready {period}: {e}")
            pm_ready, pm_wait = list(_need), []
    # 轮转预算: 未就绪的每拍只处理 N 只, 保证一拍不会被长尾拖死。
    if SCAN_SPLIT_GATE and len(pm_wait) > INGEST_ROTATE_BUDGET:
        _rot = _ROT_STATE.setdefault(period, {"i": 0})
        st = _ROT_STATE[period]["i"] % len(pm_wait)
        pm_wait = pm_wait[st:st + INGEST_ROTATE_BUDGET]
        _ROT_STATE[period]["i"] = st + INGEST_ROTATE_BUDGET
    elif not SCAN_SPLIT_GATE:
        # 开关关闭: 保持改动前的行为 —— 未完结的【全部】参与(不做轮转切片)
        pm_wait = list(_need)
    # 🔴 [2026-10-20 20:20 用户口径第三条] "如果没开盘, 则补根数功能就可以不用走了, 直接监控":
    #   上一盘已完结 + 当前未开盘时, _period_loop 传 skip_ingest=True 进来。
    #   本拍【完全不发起取数】(batch 清空), 但下面的 judge 段照常跑 ——
    #   否则重启后 judged 全空, 却因为"整拍跳过"一直判不了上一盘末根,
    #   前台要干等到下一盘(21:00)才出新数据(用户实锤截图: 重启后整段没新数据)。
    #   判定开销可控: 完结标的的 est 已在上面算好, judged 到位的直接免查库跳过。
    if skip_ingest:
        pm_ready, pm_wait = [], []
    # 🔴 [2026-10-20 21:00] 已整体移交补数线程 -> 本拍不再取数(避免与补数线程重复劳动),
    #   但下面的 judge 段照常跑(补数线程填进来的 bar, 下一拍/本拍就能判到)。
    if _handed_off:
        pm_ready, pm_wait = [], []
    # 本拍实际要 ingest 的 = 已就绪的(全做) + 轮转到的未就绪的(少量)
    _batch = pm_ready + pm_wait
    for sym in _batch:
        try:
            ingest_closed_bars(slot, sym, period, cutoff=cutoff)
        except Exception:
            pass
    # [PM] ingest 段结束 —— 与下面 judge 段的时间差即为"取数+写库"总开销
    if PM_PROBE:
        _pm("tick_ingest", per=period, total=len(symbols), need=len(_need),
            ready=len(pm_ready), rotate=len(pm_wait), batch=len(_batch),
            skipped=len(symbols) - len(_need), slot=type(slot).__name__,
            ms=int((time.time() - pm_ing0) * 1000))

    # 独立换月巡检(坑2): 完结短路后 ingest 不再跑, roll 检测必须独立存在。
    # 只在源周期(5m/day)线程上跑, 且低频(ROLL_SCAN_INTERVAL=5 分钟);
    # 只巡检【未完结标的】(本就要取数, 巡检顺带), 不额外增加取数。
    if (KLINE_ROLL_REFRESH_ENABLED and period in ("5m", "day")
            and _need and roll_scan_due() and slot is not None):
        try:
            roll_scan_once(slot, _need)
        except Exception as e:
            _set_error(f"roll_scan {period}: {e}")

    # 2) judge: 仅当最近一根已收盘 bar 比上次判定的新
    #    完结标的(2026-10-20 短路): 库里末根就是上界且本周期不会再有新 bar ->
    #    若 judged 已到该上界, 本拍无需再查库(load_window 实测 11.5ms/只)。
    #    未判过(judged 缺该项)则照常判一次, 保证重启后不漏判。
    # 🔴 [PM] 埋点: judge 段0(逐只 load_window 扫窗口)计时 —— 跑完删
    pm_judge0 = time.time() if PM_PROBE else 0.0
    pm_scanned_win = 0
    todo = []
    # 🔴 [2026-10-20 21:00] 中间 bar 缺口检测: 本拍只判【最新一根】, 而补数线程/停机重启
    #   会把一批 bar 一次性灌进仓库 -> prev 与 target 之间的 bar 永远不会被实时判定触到
    #   (10-20 实锤: 下午盘 5m 信号从 11:25 直接跳到 14:55, 中间 13:00-14:50 全丢)。
    #   检测到就记进 stats.gap_symbols, 由上层(_period_loop)触发一次盘内补扫兜底
    #   (backfill_from_store 逐根判 + 唯一键幂等落库, 见 scan_engine._catchup_gap)。
    gap_syms = []
    gap_starts = {}   # 🔴 [2026-11-17] sym -> 缺口起点(判定推进到的上一根 bar_time);
                      #   供 _catchup_gap 只回放缺口小段(而非整盘), 秒级补齐。
    for sym in symbols:
        est = _est.get(sym)
        if est is not None:
            prev = judged.get(sym)
            if prev is not None and pd.Timestamp(prev) >= est:
                continue                  # 完结且已判过 -> 免查库直接跳过
        bars = None
        try:
            bars = load_window(sym, period, cutoff=_win_cut, win=_win)
        except Exception:
            bars = None
        pm_scanned_win += 1
        if bars is None or bars.empty:
            continue
        target = bars.index[-1]
        prev = judged.get(sym)
        if prev is not None and pd.Timestamp(prev) >= target:
            continue                      # 这根已判过 -> 本拍跳过(事件驱动)
        if prev is not None:
            try:
                # prev 与 target 之间还有已收盘 bar -> 本拍只判 target, 中间的会被跳过
                _pi = bars.index.get_loc(pd.Timestamp(prev))
                if bars.index.get_loc(target) - _pi > 1:
                    gap_syms.append(sym)
                    gap_starts[sym] = pd.Timestamp(prev).to_pydatetime()
            except (KeyError, ValueError):
                # 🔴 [2026-10-21 16:20 jd 14:45 金叉漏报实锤] prev 滑出 win=2 预检窗口
                #   (judged 停在更早的 bar, 如重启后补数高峰挤压判定拍 -> 一次落后 >=2 根):
                #   原 except pass 直接吞掉 -> gap 兜底永不触发, 中间 bar 的信号永久丢失。
                #   prev 在窗口下界之前 = target 与 prev 之间至少隔 1 根未判 bar -> 同样是缺口。
                try:
                    if pd.Timestamp(prev) < bars.index[0]:
                        gap_syms.append(sym)
                        # 起点取窗口下界(prev 已滑出, 用窗口最早 bar 作保守起点, 幂等无害)
                        gap_starts[sym] = bars.index[0].to_pydatetime()
                except Exception:
                    pass           # 换月重灌等异常窗口: 放弃本拍缺口标记
            except Exception:
                pass                       # prev 不在窗口内(换月重灌等): 不判缺口
        todo.append((sym, target))
    if PM_PROBE:      # [PM] 埋点: judge 段0(扫窗口)统计 —— 跑完删
        _pm("judge_scanwin", per=period, total=len(symbols), need=len(_need),
            est=len(_est), queried=pm_scanned_win, todo=len(todo),
            ms=int((time.time() - pm_judge0) * 1000))
    if not todo:
        if PM_PROBE:      # [PM] 埋点: 整拍无新判定(跑完删)
            _pm("tick", per=period, total=len(symbols), need=len(_need), judged=0,
                ing_ms=int((time.time() - pm_ing0) * 1000),
                all_ms=int((time.time() - t0) * 1000))
        return _mk_result(period, [], [], {
            "elapsed": time.time() - t0, "total": len(symbols),
            "gap_symbols": gap_syms, "gap_starts": gap_starts,
        })

    own = executor is None
    exe = executor if executor is not None else ThreadPoolExecutor(max_workers=max_workers)
    items, scanned, failed = [], 0, 0
    try:
        futs = {exe.submit(judge_closed, sym, period, slot, rules, _win_cut, tgt,
                           symbol_rules, symbol_tpl): (sym, tgt) for sym, tgt in todo}
        for fut in as_completed(futs):
            sym, tgt = futs[fut]
            scanned += 1
            try:
                res = fut.result(timeout=30)
            except Exception:
                failed += 1
                continue
            if not res:
                continue
            items.append((sym, tgt, res))
    finally:
        if own:
            exe.shutdown(wait=False)
    # 🔴 [PM] 埋点: judge 段1(并发判定)结束 —— 跑完删
    if PM_PROBE:
        _pm("judge_exec", per=period, todo=len(todo), scanned=scanned,
            failed=failed, items=len(items),
            ms=int((time.time() - pm_ing0) * 1000))

    # 3) 幂等: 同一 (symbol, rule_id, type, 【该信号自己那一根的 bar_time】) 已落库则跳过。
    #    注意: 取值根数放开后, 一个标的的结果可能含【多根 bar】上的信号, 所以必须按
    #    信号自身的 bar_time 分组去重, 不能按"末根 target"去重(否则同批里较早 bar 的信号
    #    会互相误判为重复, 或跨批重复落库)。
    long_items, short_items = [], []
    by_bar = {}
    for sym, tgt, res in items:
        for s in res["signals"]:
            bt = s.get("bar_time")
            if bt is None:
                continue
            by_bar.setdefault(pd.Timestamp(bt), []).append((sym, s))
    exist_cache = {}
    if by_bar:
        all_syms = sorted({sym for grp in by_bar.values() for sym, _ in grp})
        lo = min(by_bar.keys()).to_pydatetime()
        hi = max(by_bar.keys()).to_pydatetime()
        # 一次范围查询覆盖本批所有 bar(取值根数放开后跨多根)
        all_exist = _existing_keys(period, all_syms, bar_from=lo, bar_to=hi)
        for bt in by_bar:
            btt = bt.to_pydatetime()
            exist_cache[bt] = {k for k in all_exist if k[3] == btt}
    # 同一标的的多条信号聚回一个 item, 前端仍按品种展示
    per_sym = {}
    for bt, group in by_bar.items():
        exist = exist_cache[bt]
        for sym, s in group:
            key = (sym, s.get("rule_id") or "", s.get("type") or "", bt.to_pydatetime())
            if key in exist:
                _bump("skipped_dup")
                continue
            exist.add(key)
            slot_d = per_sym.setdefault(sym, {"signals": [], "meta": None})
            slot_d["signals"].append(s)
            if slot_d["meta"] is None:
                for sym2, tgt2, res2 in items:
                    if sym2 == sym:
                        slot_d["meta"] = res2
                        break
    for sym, d in per_sym.items():
        if d["meta"]:
            meta = d["meta"]
            # [2026-11-19] 若 meta 里的 display_name 仍是裸码(主连码), 补中文映射
            if not meta.get("display_name") or meta.get("display_name") == sym \
                    or meta.get("display_name") == meta.get("real_symbol"):
                try:
                    from services import futures_db as _fdb
                    meta = dict(meta)
                    meta["display_name"] = _fdb.symbol_display_name(
                        sym, meta.get("real_symbol") or sym)
                except Exception:
                    pass
        else:
            try:
                from services import futures_db as _fdb
                _dn = _fdb.symbol_display_name(sym, sym)
            except Exception:
                _dn = sym
            meta = {"symbol": sym, "real_symbol": sym,
                    "display_name": _dn, "close": None,
                    "change": None, "change_pct": None,
                    "ma60": None, "ma20": None}
        res = dict(meta)
        res["signals"] = d["signals"]
        for side, it in _side_split(res):
            (long_items if side == "long" else short_items).append(it)
    for sym, tgt, _res in items:
        judged[sym] = tgt.to_pydatetime()

    if PM_PROBE:      # [PM] 埋点: 整拍(judge 完成) —— 跑完删
        _pm("tick", per=period, total=len(symbols), need=len(_need), judged=len(todo),
            scanned=scanned, failed=failed, sigs=len(per_sym),
            ing_ms=int((time.time() - pm_ing0) * 1000),
            all_ms=int((time.time() - t0) * 1000))

    return _mk_result(period, long_items, short_items, {
        "elapsed": time.time() - t0, "total": len(symbols),
        "scanned": scanned, "failed": failed,
        "gap_symbols": gap_syms, "gap_starts": gap_starts,
    })


def backfill_from_store(symbols, slot, period="day", rules=None, start=None, end=None,
                        max_workers=8, executor=None, symbol_rules=None, symbol_tpl=None,
                        on_progress=None):
    """补扫: 把 [start, end] 区间内【每一根已收盘 bar】逐根判定, 信号精确归位。

    这是 lu 周线错档与"今天翻出前几天金叉"的正解 —— 不翻历史窗口找交叉,
    而是每根 bar 在它自己收盘那一刻被判定一次(此处是离线回放同一判定)。
    派生周期(周/月/季)先由日线仓库本地重采样再逐根判(同 _resample_daily 口径)。

    🔴 [2026-10-21] on_progress 增量回调(可选): 默认 None = 旧行为(全收齐才返回)。
      传入时每收集 20 个新判定结果就把"已判出的 items 片段"交给回调
      (调用方自行 merge+落库) —— 治"5m 补扫 7根x87只判 3 分钟才一次性出信号,
      用户观感 15m 先出、5m 卡住"(dev 09:25 启动实锤: 15m 09:30 出, 5m 09:33 才出)。
      回调抛异常只吞不传播; 不传的调用方(_catchup_gap 等)行为零变化。
    """
    t0 = time.time()
    rules = rules or []
    cutoff = _closed_cutoff(period)
    end = end or cutoff
    start = start or (end - _dt.timedelta(days=1))

    own = executor is None
    exe = executor if executor is not None else ThreadPoolExecutor(max_workers=max_workers)
    out = {}
    scanned = failed = 0
    try:
        # 先算每个标的在区间内的目标 bar 列表(读一次库)
        plans = []
        for sym in symbols:
            try:
                bars = load_window(sym, period, cutoff=end)
            except Exception:
                bars = None
            if bars is None or len(bars) < MIN_BARS:
                continue
            idxs = [t for t in bars.index if pd.Timestamp(start) <= t <= pd.Timestamp(end)]
            if not idxs:
                continue
            plans.append((sym, bars, idxs))

        futs = {}
        for sym, bars, idxs in plans:
            for t in idxs:
                futs[exe.submit(_judge_at, sym, period, slot, rules, bars, t,
                                symbol_rules, symbol_tpl)] = (sym, t)
        _fresh = []          # 自上次 flush 以来新判出的 key(增量回调用)
        for fut in as_completed(futs):
            scanned += 1
            try:
                res = fut.result(timeout=30)
            except Exception:
                failed += 1
                continue
            if not res:
                continue
            sym, t = futs[fut]
            key = (sym, t)
            if key not in out:
                out[key] = res
                _fresh.append(key)
            # 🔴 [2026-10-21] 增量 flush: 每 20 个新判定就把片段交给调用方,
            #   不用等整批(5m 补扫 609 次判定, 整批要几分钟, 期间前端无信号)。
            if on_progress is not None and len(_fresh) >= 20:
                _pl, _ps = [], []
                for k in _fresh:
                    for side, it in _side_split(out[k]):
                        (_pl if side == "long" else _ps).append(it)
                try:
                    on_progress({"ok": True, "period": period,
                                 "long": _pl, "short": _ps})
                except Exception:
                    pass
                _fresh.clear()
        if on_progress is not None and _fresh:     # 尾批 flush
            _pl, _ps = [], []
            for k in _fresh:
                for side, it in _side_split(out[k]):
                    (_pl if side == "long" else _ps).append(it)
            try:
                on_progress({"ok": True, "period": period, "long": _pl, "short": _ps})
            except Exception:
                pass
    finally:
        if own:
            exe.shutdown(wait=False)

    long_items, short_items = [], []
    for (sym, t), res in sorted(out.items(), key=lambda kv: kv[0][1]):
        for side, it in _side_split(res):
            (long_items if side == "long" else short_items).append(it)
    return _mk_result(period, long_items, short_items, {
        "elapsed": time.time() - t0, "total": len(symbols),
        "scanned": scanned, "failed": failed,
    })


def _judge_at(symbol, period, slot, rules, bars, target, symbol_rules, symbol_tpl):
    """对已加载窗口中的指定 bar 判定(补扫内部用, 避免重复读库)。"""
    from services import scan_engine as se
    try:
        cfg_rules = _resolve_rules(symbol, rules, symbol_rules)
        # [2026-11-16] 周期裁剪(与 judge_closed 同口径): MA5/10 金叉死叉仅日线回放。
        cfg_rules = se.filter_rules_for_period(cfg_rules, period)
        target = pd.Timestamp(target)
        if target not in bars.index or len(bars) < MIN_BARS:
            return None
        df = _bars_to_df(bars)
        pos = int(bars.index.get_loc(target))
        ind = None
        if _ind_from_store_enabled():
            ind = _ind_from_store(symbol, period, bars)
        if ind is None:
            ind = indicators.compute_all(df)
        signals = se.detect_signals(df, ind, _rules_for_pinned_bar(cfg_rules, len(df)))
        picked = [s for s in signals if s.get("idx") == pos]
        if not picked:
            return None
        tids, tnames = _template_tags(symbol, symbol_rules, symbol_tpl)
        if (tids or tnames):
            for s in picked:
                s["template_ids"] = tids
                s["template_names"] = tnames
        tstr = target.strftime("%Y-%m-%d %H:%M")
        tns = int(target.tz_localize("Asia/Shanghai").tz_convert("UTC").value)
        scan_now = datetime.now()
        for s in picked:
            s["trigger_time"] = tstr
            s["trigger_time_ns"] = tns
            s["bar_time"] = target.to_pydatetime()
            s["scan_time"] = scan_now
        close_val = _num(df["close"].iloc[pos])
        pre_settlement = None
        if slot is not None:
            try:
                q = slot.client.get_quote(symbol)
                pre_settlement = _num(getattr(q, "pre_settlement", None))
            except Exception:
                pass
        if pre_settlement is None or pre_settlement <= 0:
            pre_settlement = _num(df["open"].iloc[0])
        change = change_pct = None
        if close_val is not None and pre_settlement and pre_settlement > 0:
            change = round(close_val - pre_settlement, 4)
            change_pct = round((change / pre_settlement) * 100, 2)
        # [2026-10-16] MA60/MA20 取该 bar 自身位置(与 close 同根), 同 judge_closed 口径
        closes_all = list(df["close"])
        ma60 = _ma_at(closes_all, pos, 60)
        ma20 = _ma_at(closes_all, pos, 20)
        # [2026-10-27] BOLL 方向按钉住 bar 位置(只用该 bar 及之前的数据, 不偷看后文)
        _bd = _boll_dirs_row(closes_all[:pos + 1])
        for s in picked:
            s["ma60"] = ma60
            s["ma20"] = ma20
            s["boll_u_dir"] = (_bd["u"] if _bd else None)
            s["boll_m_dir"] = (_bd["m"] if _bd else None)
            s["boll_l_dir"] = (_bd["l"] if _bd else None)
        _bump("judged")
        return {
            "symbol": symbol, "real_symbol": symbol,
            "display_name": se._symbol_display_name(symbol, symbol),
            "close": close_val, "change": change, "change_pct": change_pct,
            "ma60": ma60, "ma20": ma20,
            "signals": picked,
        }
    except Exception as e:
        _set_error(f"judge_at {symbol}/{period}@{target}: {e}")
        return None

# =============================================================================
# 【幻影信号】成型中(未闭合)即报 —— 2026-10-21 用户裁定
# -----------------------------------------------------------------------------
# 需求原话: "我调查了, 确实存在你说的幻影金叉的情况, 但是, 我需要实时性,
#   如果当前金叉没闭合, 计算是金叉, 我仍然需要你放出来, 但是, 你可以改一个颜色,
#   让用户自己判断, 你只告诉用户是幻影金叉就好。死叉也需要。"
#
# 机制: 成型中的那根 bar(天勤 K 线对象末根)不在仓库里(ingest 只写已收盘),
#   所以【正式信号】永远要等它闭合。本链路把 slot 实时序列的末根接进窗口,
#   派生后判定末根(成型中的桶)上的交叉 -> 立即落独立表 -> 前端换色 + 标注
#   "幻影金叉/幻影死叉"。收盘定型后由正式信号表接管(前端按 bar_time 匹配去重)。
#
# 为什么单独一张表: t_scan_signal_history 有业务唯一键
#   (period, symbol, rule_id, signal_type, trigger_time), 幻影信号与定型后的
#   正式信号【同一根 bar 同一类型】会撞键 -> 幻影必须独立存储。
EDGE_ENABLED = _env_flag("EDGE_SIGNAL_ENABLED", "1")     # 默认开(用户 2026-10-21 裁定: 实时性优先)
EDGE_PERIODS = ["5m", "15m", "day"]                       # 5m/15m + day(日线重算极廉价: 一天一根bar)
EDGE_MIN_BARS = 45                                        # MACD 种子门槛(同 MIN_BARS)
EDGE_SAVE_INTERVAL = 5.0                                  # 落库节流(秒)
_EDGE_LAST_SAVE = {}                                      # (period) -> 上次落库时刻
_EDGE_LOCK = threading.Lock()

# 🔴 [2026-11-12 性能整改 #1] 成型 bar 指纹缓存(用户 11-12 批准)
#   背景: 幻影扫描每 5s 对 87 只 x 3 周期全量重算 compute_all + detect_signals,
#   11-12 cross_trace.log 实锤扫描占空比 96%(7.7 分钟里 7.4 分钟在跑), 检出信号
#   77~93% 被 INSERT IGNORE 丢弃 —— 同一根成型 bar 被反复全量重算约 60 次。
#   做法: 缓存键 = (symbol, period, 源序列末根指纹)。指纹不变 => 派生/指标/判定结果
#   逐位相同 => 直接复用上次结果, 连派生(resample)都跳过, 零语义损失。
#   ⚠️ 不能只按 bar_time 缓存: 成型中那根 bar 的价格在收盘前持续变动, 交叉可能
#      在 bar 中途才形成; 只按 bar_time 跳会漏掉"盘中刚出现的幻影金叉/死叉",
#      直接违背 10-21 用户裁定「实时性优先」。指纹含末根 OHLCV, 价格一变立即重算。
#   指纹额外含【倒数第二根 datetime】: 天勤成型中末根 datetime=0, 换 bar 时单看
#      末根 OHLCV 可能与上一根末值撞车(一字线僵尸品种), 倒数第二根必变, 可靠区分。
EDGE_BAR_CACHE_ENABLED = _env_flag("EDGE_BAR_CACHE", "1")

# 🔴 [2026-11-12 性能整改 #5, 用户批准「其它状态不在幻影上算就别浪费资源」]
#   实证(11-12, tmp/probe_edge_macd_only_1112.py):
#     * t_scan_edge_signal 全表 2512 条只有 macd_golden(1196) / macd_death(1316),
#       背离/RSI/KDJ/BOLL 等其它状态【一条都没产出过】;
#     * 幻影规则源 fk._monitor_rules() 实际是 4 条(2 条 macd_cross + 2 条 divergence),
#       但 84 组「把真实交叉截成末根」定向用例里 divergence 在末根产出 0 条;
#     * 裁成「只判 macd_cross」后信号集合与现状完全一致, 金叉/死叉全保留;
#     * compute_all(22 个指标) 与单算 macd() 的 DIF/DEA/BAR 逐位一致。
#   语义依据: 幻影的原始需求是「金叉/死叉没闭合也放出来」(见 EDGE 段首注释),
#       其它状态本就不属于幻影; 正式信号链路仍跑全套规则, 不受本开关影响。
#   回退: 环境变量 EDGE_ONLY_MACD=0 -> 恢复 compute_all + 全规则并集。
EDGE_ONLY_MACD = _env_flag("EDGE_ONLY_MACD", "1")
_EDGE_CROSS_RULE_TYPES = ("macd_cross",)


def _edge_cross_rules(rules):
    """幻影只留交叉类规则(其余状态由正式信号链路负责)。"""
    if not EDGE_ONLY_MACD:
        return rules
    return [r for r in (rules or [])
            if isinstance(r, dict)
            and str(r.get("type", "")).startswith(_EDGE_CROSS_RULE_TYPES)]


def _edge_macd_indicators(df):
    """幻影判定只需 DIF/DEA/BAR —— 与 compute_all 内 macd(c) 逐位一致, 省掉其余 19 个指标。"""
    dif, dea, bar = indicators.macd(df["close"].astype(float))
    return {"macdDif": dif, "macdDea": dea, "macdBar": bar}

_EDGE_BAR_CACHE = {}          # (symbol, period, fingerprint) -> result(只读快照)
_EDGE_BAR_LAST_KEY = {}       # (symbol, period) -> 当前指纹 key(换 bar 时清旧条目)
_EDGE_BAR_LOCK = threading.Lock()
_EDGE_BAR_CACHE_MAX = 4096    # 上限保护(87 只 x 3 周期, 正常 < 1000)


def _edge_bar_fingerprint(df):
    """源 K 线序列末根指纹: 换 bar / 任何 tick 变动都会改变它。"""
    try:
        n = len(df)
        prev_dt = int(df["datetime"].iloc[-2]) if n >= 2 else 0
        last_dt = int(df["datetime"].iloc[-1])
        r = df.iloc[-1]
        return (prev_dt, last_dt,
                float(r.get("open", 0) or 0), float(r.get("high", 0) or 0),
                float(r.get("low", 0) or 0), float(r.get("close", 0) or 0),
                float(r.get("volume", 0) or 0))
    except Exception:
        return None


def _edge_cache_get(key):
    """命中返回深拷贝(signals 内的 dict 会被调用方改写 symbol, 不能共享)。"""
    with _EDGE_BAR_LOCK:
        hit = _EDGE_BAR_CACHE.get(key)
    if hit is None:
        return None
    out = dict(hit)
    out["signals"] = [dict(s) for s in (hit.get("signals") or [])]
    return out


def _edge_cache_put(key, result):
    """每个 (symbol, period) 只留当前指纹一条, 换 bar 自动淘汰旧条目。"""
    snap = dict(result)
    snap["signals"] = [dict(s) for s in (result.get("signals") or [])]
    with _EDGE_BAR_LOCK:
        sk = key[:2]
        old = _EDGE_BAR_LAST_KEY.get(sk)
        if old is not None and old != key:
            _EDGE_BAR_CACHE.pop(old, None)
        if len(_EDGE_BAR_CACHE) > _EDGE_BAR_CACHE_MAX:
            _EDGE_BAR_CACHE.clear()
            _EDGE_BAR_LAST_KEY.clear()
        _EDGE_BAR_CACHE[key] = snap
        _EDGE_BAR_LAST_KEY[sk] = key

_EDGE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS t_scan_edge_signal (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  symbol VARCHAR(64) NOT NULL,
  period VARCHAR(16) NOT NULL,
  side VARCHAR(8) NOT NULL,
  signal_type VARCHAR(32) NOT NULL,
  rule_id VARCHAR(64) NOT NULL,
  rule_name VARCHAR(128) NULL,
  bar_time DATETIME NOT NULL,
  trigger_time DATETIME NOT NULL,
  close_price DECIMAL(18,6) NULL,
  change_pct DECIMAL(18,6) NULL,
  detected_at DATETIME NOT NULL,
  UNIQUE KEY uk_edge (period, symbol, rule_id, signal_type, bar_time),
  KEY idx_edge_bar (bar_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""


def ensure_edge_table():
    """幂等建表(独立于正式信号表)。"""
    try:
        from services import futures_db as fdb
        conn = fdb.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(_EDGE_TABLE_SQL)
            conn.commit()
        finally:
            try:
                conn.close()
            except Exception:
                pass
        return True
    except Exception as e:
        print(f"[幻影信号] 建表失败: {e}")
        return False


def detect_edge_signals(symbol, period, slot=None, rules=None, symbol_rules=None, symbol_tpl=None):
    """判定【成型中那根】上的交叉信号(幻影信号)。

    返回: {"ok": bool, "forming": bool, "bar_time": datetime|None,
           "signals": [ {rule_id, rule_name, type, side, bar_time, close, ...} ]}
    - 数据来源: slot 的天勤 K 线对象(复用已有订阅, 【不新建对象】, 不撞订阅上限)
    - 成型判定: 末根 bar_time + 周期 > now -> 该根尚未闭合
    - 只取【末根】上的信号(中间的已收盘 bar 由正式信号链路负责)
    """
    if not EDGE_ENABLED:
        return {"ok": False, "forming": False, "bar_time": None, "signals": []}
    if period not in EDGE_PERIODS or slot is None:
        return {"ok": False, "forming": False, "bar_time": None, "signals": []}
    try:
        from services import futures_kline as fk
        from services import indicators
        from services import scan_engine as se
        src = SRC_OF.get(period, period)
        # 🔴 [2026-10-29] day 不在 DUR(只有 1m~60m), 必须回落 _DAY_DUR(86400),
        #   否则 dur=None 被下方 if not dur 拦截 -> 幻影永远扫不出 day 信号。
        dur = DUR.get(period) or _DAY_DUR
        if not dur:
            return {"ok": False, "forming": False, "bar_time": None, "signals": []}
        count = SRC_FETCH_COUNT.get(src, 600)
        # 复用监控已有的 K 线对象读实时序列(末根=成型中那根)
        _dur = DUR[src] if src in DUR else _DAY_DUR   # duration 是【秒数】(同 ingest 口径)
        # 🔴 [2026-10-21] allow_unfinished=True: 天勤进行中末根 datetime=0(收盘后才推),
        #   旧就绪判据要求"末根 datetime>0" -> 成型窗口内永不就绪 -> 幻影全天 0 条。
        df, real = fk._fetch_kline_df(slot, symbol, _dur, count, deadline_sec=2.0,
                                      allow_unfinished=True)
        if df is None or len(df) < EDGE_MIN_BARS:
            return {"ok": False, "forming": False, "bar_time": None, "signals": []}
        df = df.copy()
        # [2026-11-12 #1] 成型 bar 指纹缓存: 数据没变 -> 派生/指标/判定结果必然相同,
        #   直接复用, 跳过后面最贵的 resample + compute_all + 全规则 detect_signals。
        _cache_key = None
        if EDGE_BAR_CACHE_ENABLED:
            _fp = _edge_bar_fingerprint(df)
            if _fp is not None:
                _cache_key = (str(symbol), str(period), _fp)
                _hit = _edge_cache_get(_cache_key)
                if _hit is not None:
                    return _hit
        # 🔴 [2026-10-21 幻影链路两层修复] 全天 0 条实锤(t_scan_edge_signal 全表空):
        # ① 原来用 pd.to_datetime(df.index) —— df 的 index 是 RangeIndex(0..n-1),
        #    转出来全是 1970 -> 成型判定 1970+dur <= now 恒真 -> 永远判"已闭合"返回空。
        #    正确口径 = datetime 列(UTC 纳秒) + 8h -> 北京时间(与本文件派生口径一致)。
        # ② 天勤【进行中末根 datetime=0, 收盘后才推】: 修复①后该根 index 仍是 1970,
        #    会落错派生桶/毒化成型判定 -> 用 floor(now, 源周期) 推算它的真实桶起点
        #    (与 _derive_from_intraday 自然时钟分桶同口径)。配合修复①两层缺一不可。
        _bt = pd.to_datetime(df["datetime"].astype("int64"), unit="ns") + _dt.timedelta(hours=8)
        try:
            if _bt.iloc[-1] < pd.Timestamp("2000-01-01"):
                src_dur = int(DUR.get(src, 300))
                _now_ns = int(pd.Timestamp(_bj_now()).value)
                _bt.iloc[-1] = pd.Timestamp(
                    (_now_ns // (src_dur * 10 ** 9)) * (src_dur * 10 ** 9))
        except Exception:
            pass
        df["_bt"] = _bt
        df = df.set_index("_bt")
        df = df.sort_index()
        # 派生(保留成型中的桶!)
        bars = df
        if period in DERIVED:
            # 🔴 [2026-10-22 性能修复] 旧实现把全量 count(5m=3600) 根 5m 直接喂给
            #   _derive_from_intraday -> resample 对 3600 行重采样成 ~1200 根 15m 再算 MACD,
            #   计算量约为监控侧(现算 ~300 根, 见 _ind_from_store 注释)的 4~8 倍, 且每轮对
            #   87 只重复, 在 GIL 竞争下把幻影扫描单轮从 ~26s 劣化到数分钟(实锤: 15m 幻影
            #   延迟 1.5~11 分钟, 5m 因只 tail(135) 故大多 ~1 分钟, 不对称铁证)。
            #   修复: 只取派生所需的最近源根数尾部(15m 由 5m 派生, ~135 根 15m 需 ~405~700
            #   根 5m, 含成型中的那根), 输出也限 EDGE_MIN_BARS*3 —— 与监控侧同量级, 且不动
            #   count(取数缓存键, 改了=新建订阅撞上限)。天勤 K 线对象已焐热, 取 3600 是瞬时
            #   切片, 此处截尾只省 resample/MACD 计算, 不省网络。
            _factor = DERIVE_FACTOR.get(period, 3)
            _src_tail = max(_factor * EDGE_MIN_BARS * 3, 700)
            bars = _derive_from_intraday(df.tail(_src_tail), period, EDGE_MIN_BARS * 3,
                                        drop_unfinished=False)
            if bars is None or len(bars) < EDGE_MIN_BARS:
                return {"ok": False, "forming": False, "bar_time": None, "signals": []}
        else:
            bars = df.tail(EDGE_MIN_BARS * 3)
        if bars is None or bars.empty:
            return {"ok": False, "forming": False, "bar_time": None, "signals": []}
        # 🔴 [2026-11-12 性能整改 #2] 无成交/僵尸品种前置跳过。
        #   detect_signals 末尾(10-09 无成交过滤)本来就会丢弃触发 bar volume<=0
        #   的全部信号, 但那时 compute_all(22 个指标) + 10 类规则全序列判定已跑完。
        #   这里在重算前用【同一 bars 同一末根】判断, 结果逐位一致, 纯省 CPU, 零漏报。
        if "volume" in bars.columns:
            _last_vol = float(bars["volume"].iloc[-1])
            if not (_last_vol == _last_vol and _last_vol > 0):
                _empty = {"ok": False, "forming": False, "bar_time": None, "signals": []}
                if _cache_key is not None:
                    _edge_cache_put(_cache_key, _empty)
                return _empty
        last = pd.Timestamp(bars.index[-1])
        now = pd.Timestamp(_bj_now())
        if last + pd.Timedelta(seconds=dur) <= now:
            _empty = {"ok": False, "forming": False, "bar_time": None,
                      "signals": []}       # 末根已闭合 -> 不是幻影, 交给正式链路
            if _cache_key is not None:
                _edge_cache_put(_cache_key, _empty)
            return _empty
        # 指标 + 判定(只取末根)
        # [2026-11-12 #5] 幻影只判交叉 -> 只算 MACD 三序列 + 裁掉 divergence 等其它规则。
        #   正式信号链路(scan_symbols / judge_closed)完全不变, 仍跑全套 22 指标与全部规则。
        ind = (_edge_macd_indicators(bars) if EDGE_ONLY_MACD
               else indicators.compute_all(bars))
        cfg_rules = _edge_cross_rules(_resolve_rules(symbol, rules or [], symbol_rules))
        sigs = se.detect_signals(bars, ind, _rules_for_pinned_bar(cfg_rules, len(bars)))
        n = len(bars)
        picked = [s for s in (sigs or []) if s.get("idx") is not None and int(s["idx"]) == n - 1]
        out = []
        for s in picked:
            item = dict(s)
            item["bar_time"] = last.to_pydatetime()
            item["trigger_time"] = last.strftime("%Y-%m-%d %H:%M")
            item["close"] = _num(bars["close"].iloc[-1])
            item["real_symbol"] = real
            out.append(item)
        _result = {"ok": True, "forming": True, "bar_time": last.to_pydatetime(),
                   "signals": out}
        if _cache_key is not None:
            _edge_cache_put(_cache_key, _result)
        return _result
    except Exception as e:
        return {"ok": False, "forming": False, "bar_time": None, "signals": [],
                "error": str(e)}


def save_edge_signals(period, items):
    """幻影信号落独立表(INSERT IGNORE + 唯一键幂等: 同一根 bar 反复判定只存一条)。"""
    if not items:
        return 0
    try:
        from services import futures_db as fdb
        now = datetime.now()
        rows = []
        for it in items:
            bt = it.get("bar_time")
            if bt is None:
                continue
            rows.append((it.get("symbol") or "", period, it.get("side") or "long",
                         it.get("type") or "", it.get("rule_id") or "",
                         it.get("rule_name") or "", bt, bt,
                         it.get("close"), it.get("change_pct"), now))
        if not rows:
            return 0
        conn = fdb.get_connection()
        try:
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT IGNORE INTO t_scan_edge_signal "
                    "(symbol, period, side, signal_type, rule_id, rule_name, bar_time, "
                    " trigger_time, close_price, change_pct, detected_at) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", rows)
                _n = cur.rowcount or 0
            conn.commit()
        finally:
            try:
                conn.close()
            except Exception:
                pass
        return _n
    except Exception as e:
        print(f"[幻影信号] 落库失败({period}): {e}")
        return 0


def query_edge_signals(period=None, since_minutes=180, limit=200, since_dt=None):
    """查最近的幻影信号(供前端渲染)。
    since_dt 优先: 传入绝对起点(如交易日起点)时按它过滤; 否则用 since_minutes 相对窗口。
    [2026-10-22] 新增 since_dt, 让幻影保留到整个交易日(与 /multi/today 交易日视图对齐),
    不再用固定相对窗口 -> 盘中幻影不会提前消失, 满足"幻影叉保留"诉求。"""
    try:
        from services import futures_db as fdb
        if since_dt is not None:
            since = since_dt
        else:
            since = datetime.now() - _dt.timedelta(minutes=int(since_minutes))
        conn = fdb.get_connection()
        try:
            rows = None
            confirmed_keys = set()
            with conn.cursor() as cur:
                if period:
                    cur.execute(
                        "SELECT symbol, period, side, signal_type, rule_id, rule_name, "
                        "bar_time, trigger_time, close_price, change_pct, detected_at "
                        "FROM t_scan_edge_signal WHERE period=%s AND detected_at >= %s "
                        "ORDER BY detected_at DESC LIMIT %s", (period, since, int(limit)))
                else:
                    cur.execute(
                        "SELECT symbol, period, side, signal_type, rule_id, rule_name, "
                        "bar_time, trigger_time, close_price, change_pct, detected_at "
                        "FROM t_scan_edge_signal WHERE detected_at >= %s "
                        "ORDER BY detected_at DESC LIMIT %s", (since, int(limit)))
                rows = cur.fetchall()
                # 🔴 [2026-10-22] 两只 SELECT 在同一 REPEATABLE READ 快照内: 若真叉在
                #   第一条(幻影)查询之后才提交, 第二条(确认)查询会因快照旧而漏看 ->
                #   单次请求内也可能误判"虚惊"。两条之间主动 rollback 结束当前快照,
                #   让确认查询拿到最新已提交数据(配合 _return_connection 的归还回滚,
                #   同时杜绝跨请求旧快照)。
                try:
                    conn.rollback()
                except Exception:
                    pass
                # [2026-10-22] 实时判定每只幻影是否被收盘真叉确认:
                #   真叉 t_scan_signal_history 的 trigger_time = 该 bar 起始时间(与幻影
                #   bar_time 同源同值), 唯一键 (period,symbol,rule_id,signal_type,trigger_time);
                #   故用 (period,symbol,signal_type,rule_id,bar_time) 关联即可。不删记录,
                #   只算状态, 满足"幻影保留、收盘无真叉标未确认(虚惊)"。
                _bts = sorted({str(r[6]) for r in rows}) if rows else []
                if _bts:
                    try:
                        cur.execute(
                            "SELECT period, symbol, signal_type, rule_id, trigger_time "
                            "FROM t_scan_signal_history WHERE trigger_time IN %s", (_bts,))
                        for h in cur.fetchall():
                            confirmed_keys.add((h[0], h[1], h[2],
                                                (h[3] or ''), str(h[4])))
                    except Exception as _e:
                        print(f"[幻影信号] 确认关联查询失败: {_e}")
        finally:
            try:
                conn.close()
            except Exception:
                pass
        out = []
        _now = datetime.now()
        for r in rows or []:
            _sym, _per, _side, _stype = r[0], r[1], r[2], r[3]
            _rid = (r[4] or '')
            _bt = r[6]
            # 收盘判定: bar 起始 + 周期秒长 + 缓冲(等真叉落库); 否则视为成型中(pending)
            try:
                _bt_str = str(_bt)
                try:
                    _bt_dt = datetime.strptime(_bt_str, "%Y-%m-%d %H:%M:%S")
                except ValueError:
                    _bt_dt = datetime.strptime(_bt_str, "%Y-%m-%d %H:%M")
                _dur = DUR.get(_per, 300)
                _closed = (_now - _bt_dt).total_seconds() >= (_dur + 180)
            except Exception:
                _closed = False
            _key = (_per, _sym, _stype, _rid, str(_bt))
            if not _closed:
                _status = "pending"
            elif _key in confirmed_keys:
                _status = "confirmed"
            else:
                _status = "unconfirmed"
            out.append({"symbol": _sym, "period": _per, "side": _side, "type": _stype,
                        "rule_id": _rid, "rule_name": r[5], "bar_time": str(_bt),
                        "trigger_time": str(r[7]), "close": r[8], "change_pct": r[9],
                        "detected_at": str(r[10]), "edge": True,
                        "edge_status": _status,
                        # [2026-10-22] 幻影信号补中文合约名: 否则前端 fkMergeEdge 默认
                        # display_name=e.symbol 会显示原始代码(如 KQ.m@DCE.bb)。
                        "display_name": fdb.symbol_display_name(_sym, _sym)})
        return out
    except Exception as e:
        print(f"[幻影信号] 查询失败: {e}")
        return []


def purge_edge_signals(keep_minutes=240):
    """清理老幻影记录(只保留最近 N 分钟, 防表无限增长)。"""
    try:
        from services import futures_db as fdb
        since = datetime.now() - _dt.timedelta(minutes=int(keep_minutes))
        conn = fdb.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM t_scan_edge_signal WHERE detected_at < %s", (since,))
                n = cur.rowcount or 0
            conn.commit()
        finally:
            try:
                conn.close()
            except Exception:
                pass
        return n
    except Exception:
        return 0
