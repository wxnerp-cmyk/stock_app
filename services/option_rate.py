# -*- coding: utf-8 -*-
"""期权费率模块（独立大模块，路由前缀 /optrate）。

需求人定义：
    期权费率 = 平值期权价格 / 对应标的价格 × 365 / 到期天数
即把"期权价格占标的的百分比"按剩余天数【年化】后的比率(%)。

用途：
    费率极低(< 5%)  = 期权相对标的极便宜（隐含波动率极低 / 情绪冰点）
    费率极高(> 500%) = 期权相对标的极贵（隐含波动率爆表 / 恐慌或投机）
    两端都是"异常值"，故分两个分区各自排序展示。

🔴 排序方向（需求人确认无误）：
    低费率区(< 下限)：【升序】—— 最便宜的排最前
    高费率区(> 上限)：【降序】—— 最贵的排最前
    两区都是"最极端的排最上面"，逻辑自洽。

🔴 采集范围（2026-10-26 按需求原文对齐）：
    需求原话"标的有80多种期货有对应的期权，另外就是股指和ETF也有期权"
    => 【全品种扫描】（约 70 个品种：五家商品所期货期权 + 中金所股指期权 + 沪深 ETF 期权），
    不再按"涨跌幅 top20"截断（那是早期性能妥协，不在需求里）。

🔴 架构（2026-10-26 改造，用户拍板"一份全市场共享缓存 + 后台定时扫描"）：
    后台扫描线程：交易时段内每 _SCAN_INTERVAL 秒全品种扫一轮 -> 算出【全部】费率行
        （不按阈值过滤）-> 写入模块级 _RATE_CACHE；非扫描窗口停扫。
        扫描账号：按角色(primary -> shared)自动挑选有效账户，钉死后连续失败 3 轮自动
        failover 换下一个账号（排除 monitor 专用账户，不与期货监控抢连接）。
        ETF 权限探测：首次扫描对 ETF 区做端到端试算（标的价+期权价），拿不到则整区
        降级隐藏并在页面标注，绝不硬碰（防无权限标的拖垮会话）。
    前台页面：【读缓存 + 按用户阈值过滤排序】，毫秒级响应 —— 正好实现"只要有天勤
        账号就给数据"：任何登录用户共享同一份全市场结果，与自己账号的行情权限解耦。
        阈值(5%/500%/15天)在请求时过滤，改阈值零等待、不用等下一轮扫描。

模块结构（与 股票/期货/期权 等大模块一致）：
    - 本文件是**独立模块**，不寄生在 opt_special_pages 里；
    - 网关 stock_main 的 modules 表有一行 module_key='optrate'，
      与 stockkline / stocktech / optchain 并列出现在左侧菜单；
    - 路由前缀 /optrate，由 main.py 调 register_routes() 挂载。

数据层复用 opt_special_pages 已有的行情工具（_batch_quote_map / _list_option_products /
_rest_days / _fmt），不重复实现，避免两套口径漂移。
性能约定：只订阅每个品种最近月份的平值 CALL/PUT，不整链冷订阅。
"""
import bisect
import html
import threading
import time
from datetime import datetime, date

from flask import request, jsonify

from services import futures_db, option_greeks
from services.opt_special_pages import (
    _batch_quote_map, _list_option_products, list_option_expiry_pairs,
    _rest_days, _fmt, _fetch_underlying_hv,
)

# 由 register_routes 注入
_SLOTS = None
_DEFAULT_KEY = None
_GET_SLOT = None  # 请求感知的账号解析器（来自 main.py 的 _resolve_slot）
_SLOT_FACTORY = None  # main.py 的 get_slot(user, pwd)：按账号取/建槽(后台线程无请求上下文时用)

# ===================== 费率口径与阈值 =====================
# 单位约定：rate / 阈值 / 显示一律用【百分数】（5 表示 5%，500 表示 500%），
#   仅在计算瞬间做小数相除，避免 0.05 与 5 混用产生歧义。
RATE_DEF_LOW = 5.0        # 低费率上限(%)：低于此值进低分区
RATE_DEF_HIGH = 500.0     # 高费率下限(%)：高于此值进高分区
RATE_DEF_MIN_DAYS = 15    # 低分区额外要求：到期天数 > 此值(天)
RATE_BASIS = 365.0        # 年化基准天数

# ===================== 后台扫描器 =====================
_ETF_EXCHANGES = ('SSE', 'SZSE')   # ETF 期权所在交易所（标的为场内基金）
_SCAN_INTERVAL = 120               # 扫描窗口内每轮间隔(秒)
_IDLE_INTERVAL = 300               # 非扫描窗口的唤醒检查间隔(秒)
_FAIL_FAILOVER = 3                 # 连续失败 N 轮 -> 换账号

_RATE_LOCK = threading.Lock()
_RATE_CACHE = {                    # 全市场共享缓存（唯一数据源，页面只读快照）
    'ts': 0.0,                     # 本轮完成时刻(time.time())
    'rows': [],                    # 全部已算出的费率行【未按阈值过滤】
    'stats': {},                   # 自诊断统计
    'acct': '',                    # 本轮扫描用的天勤账号
    'etf_ok': None,                # None=未探测 / True=ETF 区可用 / False=降级隐藏
    'etf_note': '',
    'window': False,               # 本轮是否处于扫描窗口(供前端决定是否自动刷新)
}
_SCAN_LOCK = threading.Lock()
_SCAN_STATE = {                    # 扫描器运行态（与数据缓存分离，页面不读它）
    'slot_user': None,             # 当前钉住的扫描账号
    'excluded': [],                # failover 已排除的账号
    'fail_streak': 0,
    'etf_ok': None,                # 探测结果跟账号走，切账号后重探
    'etf_note': '',
}
_SCAN_STOP = threading.Event()
_SCAN_STARTED = False

# ===================== 历史波动率缓存 =====================
# 每个标的 300s TTL（日线波动率不随时间秒变，重算纯本地、零网络）。
# 按标的去重取数 + 单次扫描预算封顶，避免首轮冷扫描一次性向天勤槽下发 70+ 条
# 日线订阅把扫描拖死（get_kline 底层已按 (symbol,duration,count) 去重，不会泄漏订阅）。
_HV_CACHE = {}          # underlying -> (ts, hv)
_HV_TTL = 300.0
_HV_LOCK = threading.Lock()
_HV_BUDGET = 60.0       # 单次扫描 HV 取数总预算(秒)，超预算标的本轮留空、下一轮补


def _get_underlying_hv(underlying, slot):
    """带 TTL 缓存的标的日线历史波动率；缓存未命中才走天勤日线（零网络重算）。

    返回小数形式年化波动率（如 0.2588）或 None（无权限/数据不足）。
    """
    now = time.time()
    with _HV_LOCK:
        c = _HV_CACHE.get(underlying)
        if c is not None and now - c[0] < _HV_TTL:
            return c[1]
    hv = _fetch_underlying_hv(underlying, slot)
    with _HV_LOCK:
        _HV_CACHE[underlying] = (now, hv)
    return hv


# ===================== 平值 IV 历史落库 + IVP(隐波百分位) =====================
# [2026-11-02] IVP 口径(对齐 openvlab): 当前平值 IV 在过去一年(~250交易日)每日平值 IV
# 序列中的百分位——80% 表示当前 IV 比 200 天都高, 偏贵(卖权为主); 越接近 0% 越便宜(买权为主)。
# 数据分层(用户拍板): 现值用扫描实时 IV(立即可用); HIV 历史每日落库自然积累 +
# 盘后慢进程回填(另案); n>=20 才出 IVP, 不足时展示 IV 现值(11-12 由 60 放宽, 覆盖新上市期权)。
def _prefix_of(underlying):
    """DCE.m2611 -> DCE.m / CZCE.UR508 -> CZCE.UR / SSE.10002513 -> SSE.(过滤)"""
    u = str(underlying or '')
    i = len(u) - 1
    while i >= 0 and u[i].isdigit():
        i -= 1
    pre = u[:i + 1]
    if not pre or pre.endswith('.') or not pre[-1].isalpha():
        return None          # ETF期权标的(纯数字代码)等异常前缀
    return pre


def _front_month_iv_by_prefix(rows):
    """按品种前缀挑【前月(最临到期)】平值 CALL/PUT 平均 IV —— IVP 现值与历史落库共用口径。

    [2026-11-04 IVP 口径对齐] 历史回填(tmp/backfill_hiv)与竞品口径均为: 每日【前月】ATM
    CALL/PUT 平均。之前现值/落库都把扫描到的【所有到期日】混平均 —— 期限结构上翘时
    (远月IV>近月, 如 jd/lh/AP) 现值被系统性抬高, IVP 虚高(实测 jd 99.6% vs 竞品 96%)。
    """
    tmp = {}
    for r in rows:
        if r.get('impv') is None:
            continue
        pre = _prefix_of(r.get('underlying'))
        if pre:
            tmp.setdefault(pre, []).append(r)
    out = {}
    for pre, rs in tmp.items():
        exs = [r.get('exercise') for r in rs if r.get('exercise')]
        if exs:
            minex = min(exs)
            vs = [float(r['impv']) for r in rs if r.get('exercise') == minex]
        else:                       # 行缺失到期日(异常)时回落全平均, 不至于空值
            vs = [float(r['impv']) for r in rs]
        if vs:
            out[pre] = sum(vs) / len(vs)
    return out


def _persist_atm_iv(cur):
    """把本轮「当前平值 IV」按品种前缀 upsert 当日一条(legacy / 30d, 逐字保留)。

    legacy: cur=前月 last 口径；30d: cur=近月+次月中间价插值到 30 天的固定期限隐波。
    [2026-11-13] strict 不再走这里: 盘中每轮覆盖当日行会把噪声写进历史, 且 15:05 后
    到夜盘逐轮覆盖最终会归档成夜盘 last, 与回填的日线 close 不同源。strict 的每日
    观测由 _finalize_daily_iv() 在日盘收盘后一次性定稿, DB 与内存写同一份。
    """
    if not cur or _ivp_mode() == 'strict':
        return
    today = datetime.now().strftime('%Y-%m-%d')
    items = [(pre, today, iv) for pre, iv in cur.items()]
    futures_db.upsert_iv_hist(items)


# strict 模式的历史序列: 每日一个 30 天固定期限平值隐波观测(由 backfill_hiv --mode 30d 回填)。
# 定义在文件靠前, 供 _persist_atm_iv(本文件上方) 与 _iv_hist_table 共用。
_STRICT_IV_TABLE = 't_option_iv_hist_30d'

# ===================== 30 天固定期限平值隐波（2026-11-10，对齐竞品「1个月滚动窗口」） =====================
# 竞品原文: 「平值隐波(1个月滚动窗口)的现值处于过去一年历史数据中的百分位」。
# 我们原实现用【最临到期前月】的 ATM IV：剩余天数在 30→0 天之间周期性变化，临到期
# 几天的薄合约最新成交价噪声极大（实测豆油 6 分钟内现值 11.48%→11.82%，IVP 29.6%→40.7%，
# 一行代码没改）。固定 30 天期限 + 买卖中间价能把现值稳定下来，且与回填后的历史同口径。
_IVP30_TTL = 300.0                 # 5min 节流: 固定期限现值无需秒级更新, 避免每轮多订阅一倍合约
_IV30_LOCK = threading.Lock()
_IV30_CACHE = {'ts': 0.0, 'data': {}}
_IVP_MODE_TTL = 60.0
_IVP_MODE_CACHE = {'mode': 'legacy', 'ts': 0.0}


def _ivp_mode():
    """DB meta 开关(60s 缓存): 'legacy' 默认 / '30d' 由盘后全量回填成功后写入 /
    'strict' 严格按竞品 IVP 定义(本轮新增, 见 compute_ivp_strict)。"""
    now = time.time()
    if _IVP_MODE_CACHE['ts'] and now - _IVP_MODE_CACHE['ts'] < _IVP_MODE_TTL:
        return _IVP_MODE_CACHE['mode']
    mode = futures_db.get_ivp_mode()
    _IVP_MODE_CACHE.update({'mode': mode, 'ts': now})
    return mode


def _compute_const30_iv(slot, wanted=None, strict=False):
    """近月/次月等多档 ATM 反解 IV，再按剩余自然日插值到 30 天固定期限。

    只读行情、零落库、零额外连接(复用费率扫描同一个 slot)；最多取 3 档未到期月份
    (通常 2 档就能夹住 30 天)，每品种多约一组平值 CALL/PUT，由 _IVP30_TTL 限制
    为每 5min 一次。wanted 为优先池前缀集合时只算子集(快扫用)；返回 {prefix: iv30}。

    [2026-11-16 实测升级] 价格源改为买卖中间价(mid)优先 —— 用闲置账户与 OpenVlab
      同档实时对表(2026-11-16), 确认其口径为「30 天窗口档 + 平值 CALL/PUT 平均 +
      bid/ask 中间价 + 交易日年化」, 5/6 品种残差 0.3~1.2 个 IV 点。薄合约的陈旧
      last 会带来 3 点级失真(PX 实测 last 27.69 / mid 30.94 / 对方 29.70, last 单边
      偏离), 且这正是临到期冻结平台的同类病灶 —— 故 strict 现值翻转成 mid 优先,
      无盘口才回落 last。历史分母仍为日线 close(天勤不提供逐日历史 bid/ask, 无法
      回填 mid), mid-close 属随机噪声非系统性偏差, B 阶段全量重跑后以横截面对比
      验收残差。
    [2026-11-12 strict] 现值与历史序列同口径的其余约束保持：
      · 年化剩余时间 t 统一以【当日 00:00】为基准 —— 历史回填逐日用的是
        annualized_t_trading(ex, now=该日00:00)，含当日；而盘中/盘后用 datetime.now()
        会在 15:00 后从次日起算，t 偏小使反解 IV 被放大 sqrt 倍(实测临到期 5 天
        的品种放大 1.155 ≈ +2.5 个隐波点)。统一基准后分子分母才是同一把尺子。
    [2026-11-12 二轮] 再补两条同源约束(与 backfill_hiv --mode 30d 完全一致):
      · 剔除剩余自然日 < option_greeks.CONST30_MIN_DTE(7) 的临到期档 —— 历史回填
        已用 const30_iv 过滤掉这些失真档, 现值若继续订阅并混入会让分子偏高；
      · 合成只调 option_greeks.const30_iv(), 不再另写 (30.0,'linear') 参数。
    ivp_mode='30d' 的旧路径逐字保留(它从未上线, 但仍不擅自改变其行为)。
    """
    if slot is None or slot.status != 'online' or slot.client is None:
        return {}
    pairs = list_option_expiry_pairs()
    today = date.today()
    # strict 与历史回填共用同一个临到期过滤阈值; 30d 旧路径仍是 dte>0(即 >=1)
    min_dte = option_greeks.CONST30_MIN_DTE if strict else 1
    by_pre = {}
    for pk, items in pairs.items():
        if not items:
            continue
        # 🔴 先剔掉今日/已到期档: 它们 dte<=0 在插值前必被丢弃, 提前过滤既少订阅一组
        # 平值 CALL/PUT, 也避免"取前三档"被到期档占位导致实际只剩一档夹不住 30 天。
        # [2026-11-12 strict] 进一步剔除 dte<7 的临到期失真档(与 const30_iv / 历史回填同源)。
        live = []
        for u, ex in items:
            try:
                if (date.fromisoformat(ex) - today).days >= min_dte:
                    live.append((u, ex))
            except Exception:
                continue
        if not live:
            continue
        pre = _prefix_of(live[0][0])
        if not pre or (wanted and pre not in wanted):
            continue
        # 取前三档未到期月份: 两档通常就能夹住 30 天, 多留一档防单档行情缺失;
        # 每品种最多 3 个月份 × 平值 CALL/PUT, 且 5min 才跑一次。
        by_pre[pre] = list(live[:3])
    if not by_pre:
        return {}
    us = sorted({u for its in by_pre.values() for u, _e in its})
    uq = _batch_quote_map(us, max_wait=4.0, slot=slot)
    if not uq:
        uq = _batch_quote_map(us, max_wait=6.0, slot=slot)
    entries, opt_syms = [], []
    for pre, its in by_pre.items():
        for u, ex in its:
            S = (uq.get(u) or {}).get('last')
            if not S:
                continue
            try:
                # [2026-11-18] 只取本系列行权日的腿: 排除过期系列组合合约(MSC/-MS-)遮蔽
                chain = _get_option_chain(u, ex)
            except Exception:
                continue
            if not chain or not chain.get('strikes'):
                continue
            best = pick_atm(chain, S)
            if not best:
                continue
            # [2026-11-18] 双保险: 逐腿校验行权日必须等于本系列 ex —— 防 DB 其它错挂数据
            #   (组合合约/错系列腿的 exercise 与 (u, ex) 不一致, 一律弃用该腿)
            def _leg_ok(leg):
                return bool(leg) and str(leg.get('exercise') or '') == str(ex)
            csym = best['call']['symbol'] if _leg_ok(best.get('call')) else None
            psym = best['put']['symbol'] if _leg_ok(best.get('put')) else None
            if not csym and not psym:
                continue
            entries.append((pre, ex, float(S), float(best['strike']), csym, psym))
            for s in (csym, psym):
                if s:
                    opt_syms.append(s)
    if not entries:
        return {}
    # 🔴 期权必须 require_last=False: 薄近月/次月常常整场没有一笔成交(last 为空),
    # 但 bid/ask 是有的。若沿用默认 require_last=True, _batch_quote_map 会把这些合约
    # 全部判为"行情未到达"丢弃 —— 中间价口径就退化成 last, 30 天对齐等于白做。
    qmap = _batch_quote_map(opt_syms, max_wait=3.0, slot=slot, require_last=False)
    if opt_syms and not qmap:
        qmap = _batch_quote_map(opt_syms, max_wait=6.0, slot=slot, require_last=False)
    r_free = option_greeks.RISK_FREE_RATE
    # strict: t 基准与历史回填逐日口径一致(该日 00:00, 含当日)
    t_base = datetime.combine(today, datetime.min.time()) if strict else None
    per_pre = {}
    for pre, ex, S, K, csym, psym in entries:
        try:
            dte = (date.fromisoformat(ex) - today).days
        except Exception:
            continue
        if dte < min_dte:
            continue
        t = (option_greeks.annualized_t_trading(ex, now=t_base) if strict
             else option_greeks.annualized_t_trading(ex))
        if not t or t <= 0:
            continue
        ivs = []
        for side, sym in (('CALL', csym), ('PUT', psym)):
            q = qmap.get(sym) or {}
            bid, ask, last = q.get('bid'), q.get('ask'), q.get('last')
            mid = ((bid + ask) / 2.0 if (bid and ask and bid > 0 and ask > 0) else None)
            # [2026-11-16] strict 与 30d 统一: 现值优先买卖中间价(mid, 挂单共识, 不受
            # 薄合约陈旧 last 污染 —— 实测 PX last 偏 3 点, mid 与 OpenVlab 残差
            # 0.3~1.2 点); 无盘口才回落 last。历史分母是日线 close(天勤无逐日历史
            # bid/ask 可回填), mid-close 为随机噪声, 横截面对比在 B 阶段验收。
            px = mid if mid else (last if (last and last > 0) else None)
            if not px or px <= 0:
                continue
            iv = option_greeks.compute_impv(S, px, K, r_free, t, side)
            if iv:
                ivs.append(iv)
        if ivs:
            per_pre.setdefault(pre, []).append((dte, sum(ivs) / len(ivs)))
    out = {}
    for pre, pts in per_pre.items():
        # strict: 唯一同源口径(过滤临到期失真档), 与历史回填 const30_iv 完全一致;
        # 30d 旧模式保持原调用, 行为零回归。
        iv = (option_greeks.const30_iv(pts) if strict
              else option_greeks.const_maturity_iv(pts, 30.0, 'linear'))
        if iv:
            out[pre] = iv
    return out


def _maybe_refresh_iv30(slot, wanted=None):
    """全量轮调用：模式为 30d / strict 且缓存过期才重算；算空保留旧值、30s 后重试。"""
    mode = _ivp_mode()
    if mode not in ('30d', 'strict'):
        return
    now = time.time()
    with _IV30_LOCK:
        if _IV30_CACHE['ts'] and now - _IV30_CACHE['ts'] < _IVP30_TTL:
            return
    try:
        data = _compute_const30_iv(slot, wanted, strict=(mode == 'strict'))
    except Exception as e:
        print('[期权费率] 30天平值隐波计算失败(保留旧值):', repr(e)[:120], flush=True)
        data = {}
    with _IV30_LOCK:
        if data:
            _IV30_CACHE.update({'ts': now, 'data': data})
        else:
            _IV30_CACHE['ts'] = now - _IVP30_TTL + 30.0


def _current_iv_map(rows):
    """IVP 现值唯一入口：模式决定口径，legacy 行为逐字不变。"""
    if _ivp_mode() in ('30d', 'strict'):
        with _IV30_LOCK:
            return dict(_IV30_CACHE.get('data') or {})
    return _front_month_iv_by_prefix(rows)


# ===================== 严格按竞品定义的 IVP（2026-11-12，模式 strict） =====================
# 竞品原文: 「平值隐波(1个月滚动窗口)的现值处于过去一年历史数据中的百分位…
#   一年约 250 个交易日，把这 250 天每天的隐波从低到高排序，看当前隐波能排到什么位置。」
# 拆解出的硬约束:
#   ① 分母 = 过去一年【每日一个】同口径的「30 天固定期限平值隐波」观测, 不含当前值本身;
#   ② 分子 = 【同一个指标】的当前值(可以实时, 但期限/价格源/年化 t 必须与分母一致);
#   ③ 排名 = 当前值插入升序序列后的位置 / 序列长度, 0~100%; 不设样本门槛
#      (竞品对上市不足一年的品种按已有全部历史算分位, 页面用 n 标注真实天数)。
# 因此 strict 与 legacy 的差别不是「调参数」, 而是分子分母是否同口径:
#   legacy = 前月(0~30天摆动)+盘中last+盘后少算一天t  vs  日线close前月历史(尾部还混了实时值)
#   strict = 30天固定期限+最新成交价+当日00:00的t      vs  30天固定期限+日线close+同日00:00的t
# 开关: t_ivp_meta ivp_mode='strict'(空表=legacy, 线上默认零变化); 切模式需重启以重载历史序列。


def _iv_hist_table():
    """strict 读 30d 影子表(每日固定期限序列); 其它模式仍读主表。"""
    return _STRICT_IV_TABLE if _ivp_mode() == 'strict' else 't_option_iv_hist'


def compute_ivp_strict(series_values, current_iv):
    """纯函数：把当前值插入过去一年每日序列, 返回 (百分位, 样本数)。

    series_values 应为【不含当前值本身】的历史观测；current_iv 为其同口径现值。
    无门槛(竞品定义里没有「不足 N 天不显示」), 仅 n<2 时不足以谈分位, 返回 (None, n)。
    用 bisect_left 实现「从低到高排序看排到哪」, 与 sum(v<x)/n 数值等价。
    """
    vals = []
    for v in series_values or []:
        try:
            f = float(v)
            if f > 0:
                vals.append(f)
        except (TypeError, ValueError):
            continue
    vals.sort()
    n = len(vals)
    if current_iv is None or n < 2:
        return None, n
    try:
        x = float(current_iv)
    except (TypeError, ValueError):
        return None, n
    if x <= 0:
        return None, n
    return round(bisect.bisect_left(vals, x) / n * 100.0, 1), n


# ===================== IVP 内存快照（后台线程拥有，请求路径只读） =====================
# [2026-11-05] 架构调整：历史序列来自 t_option_iv_hist(日内静态, 仅当日一行被 upsert 覆盖)。
# 旧实现在【请求路径】同步读 15326 行 + 算排名, 600s 缓存过期那一发撞盘中 GIL 饱和
# 会被放大到 40s 超时。现在：后台扫描线程读一次全表常驻内存 -> 每轮把当日值在内存里
# 同日覆盖/跨日追加 -> 算好 68 前缀快照；/api/ivp 只读字典, 零 DB 零计算。
# [2026-11-12] 60 -> 20: 原门槛把「新上市期权」整类挡在百分位之外, 只回退显示原始 IV 现值,
# 与竞品(按上市以来全部已有历史算分位)根本不是同一个指标。实例: 不锈钢 SHFE.ss n=39,
# 页面显示 14.x%(原始IV) vs 竞品 70%(百分位); 用同一段 39 天历史实算分位 = 69~72%, 精确对齐。
# 20 天以下(如 CZCE.ZC 仅 7 天)分位数无统计意义, 仍回退显示 IV 现值。
_IVP_MIN_N = 20                        # 历史样本 >=20 才出 IVP; 不足只出 IV 现值

# [2026-11-13 strict 日频定稿] 竞品「过去一年」约 250 个交易日。分子/分母都用收盘
# 定稿观测 -> 日内不漂、重启不跳、逐日可比; 样本不足直接不出数(不显示不准的值)。
_IVP_WINDOW_DAYS = 250                 # 分母窗口: 定稿日之前最多 250 个交易日
_IVP_STRICT_MIN_N = 240                # 少于 240 天不出 IVP(容忍 <=10 天缺档)
_IV_FINALIZE_START = 15 * 60 + 5       # 日盘收(15:00)后开始定稿
_IV_FINALIZE_END = 21 * 60             # 夜盘开(21:00)后不再定稿: last 变夜盘价, 与日线 close 不同源
# 定稿门禁比离线清洗(CONST30_MAX_STEP=0.08)宽松: 清洗能看「次日是否回落」判孤立尖峰,
# 定稿看不到次日。旧影子表实测 >8 点跳变 627 次、top10 全是 40~60 点的临到期反解失真,
# 但真实高波动日也是 8~15 点且正是分位尾部 -> 只硬拦 >20 点的极端失真, 8~20 点告警留痕。
_IV_FINALIZE_MAX_STEP = 0.20
_IV_FINALIZE_STATE = {'day': None, 'ts': 0.0, 'done': set()}  # 当日已定稿品种 + 15min 重算节流
_IV_SERIES_LOCK = threading.RLock()    # 嵌套调用链必须 RLock
_IV_SERIES = None                      # {prefix: [(day_str, iv), ...]} 按日升序, 进程内常驻
_IV_SNAPSHOT = {'data': {}, 'ts': 0.0}
_IV_PRI_LIVE = {}                      # {prefix: (ts, iv)} 优先池快扫产出(比全量轮新才覆盖)
_IVP_PRIORITY = {}                     # {prefix: last_seen_ts} 页面上报的优先池
_IV_PRI_LOCK = threading.Lock()
_IVP_PRI_TTL = 900.0                   # 15min 未再上报则移出优先池
_SCAN_WAKE = threading.Event()         # 新前缀 -> 唤醒扫描线程快扫(不触发全量轮)


def _load_iv_series_once():
    """后台线程调用：一次性把 IV 历史表全表读进内存(约 1.5 万行/0.28s)。
    之后不再回查 DB —— 日内当日值由 _merge_today_iv 在内存里同日覆盖/跨日追加。
    [2026-11-12] strict 模式改读 30d 影子表(每日固定期限序列), 表由 _iv_hist_table 白名单给出。
    ⚠️ 切 ivp_mode 后必须重启: 本函数只在启动预热时跑一次, 运行中切模式不会重载序列。
    """
    global _IV_SERIES
    conn = futures_db.get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT prefix, day, iv FROM %s ORDER BY prefix, day"
                        % _iv_hist_table())
            rows = cur.fetchall()
    finally:
        conn.close()
    ser = {}
    for pre, day, iv in rows:
        try:
            ser.setdefault(pre, []).append((str(day), float(iv)))
        except (TypeError, ValueError):
            continue
    with _IV_SERIES_LOCK:
        _IV_SERIES = ser
    return len(rows)


def _load_iv_series_once_if_needed():
    """启动预热失败(DB 抖动)时, 由扫描线程惰性重试一次; 已加载则直接跳过。"""
    with _IV_SERIES_LOCK:
        if _IV_SERIES is not None:
            return False
    _load_iv_series_once()
    refresh_ivp_snapshot()
    return True


def _merge_today_iv(cur):
    """扫描轮产物(前月 IV)合进内存序列：同日覆盖, 跨日追加。cur={prefix: iv}。

    [2026-11-13] strict 下不再合并: 历史序列只由 _finalize_daily_iv() 收盘后写一条,
    盘中实时值并入会让次日分母带上噪声, 且重启前后(内存 vs DB)不一致。
    """
    global _IV_SERIES
    if not cur or _ivp_mode() == 'strict':
        return
    today = datetime.now().strftime('%Y-%m-%d')
    with _IV_SERIES_LOCK:
        if _IV_SERIES is None:
            _IV_SERIES = {}
        for pre, iv in cur.items():
            arr = _IV_SERIES.setdefault(pre, [])
            if arr and arr[-1][0] == today:
                arr[-1] = (today, float(iv))
            else:
                arr.append((today, float(iv)))


def _finalize_daily_iv(slot):
    """[2026-11-13 strict] 日盘收盘后一次性定稿当日唯一一条 30d 观测。

    修掉的三个稳定性缺口:
      ① 旧 _merge_today_iv 每轮把盘中实时值写进内存序列, 次日进分母, 与 DB 归档值
         (15:05 后逐轮覆盖) 不一致 -> 重启前后 IVP 跳;
      ② 旧 _persist_atm_iv 的跳变门禁拿 arr[-1] 当「前一日」, 而它已被 ① 覆盖成
         同日实时值, abs(diff)≈0 -> 门禁恒不触发, 坏 tick 会进 250 天历史;
      ③ 15:05 后到夜盘每 120s 覆盖当日行, 最终归档成夜盘 last, 与回填日线 close 不同源。

    规则: 只在 15:05~21:00(行情静止, last=日盘收盘成交价)定稿, 15min 节流按品种补定;
    当日已有观测(含重启后从 DB 读到 / 回填补过)则跳过; 门禁比前一交易日归档值;
    DB 与内存写同一份。
    """
    global _IV_SERIES
    now = datetime.now()
    today = now.strftime('%Y-%m-%d')
    minute = now.hour * 60 + now.minute
    if not (_IV_FINALIZE_START <= minute < _IV_FINALIZE_END):
        return 0
    if _IV_FINALIZE_STATE.get('day') != today:
        _IV_FINALIZE_STATE.update({'day': today, 'ts': 0.0, 'done': set()})
    if _IV_FINALIZE_STATE['ts'] and (time.time() - _IV_FINALIZE_STATE['ts']) < 900.0:
        return 0                       # 15min 节流: 窗口内不反复重算 30d
    done = _IV_FINALIZE_STATE['done']
    with _IV_SERIES_LOCK:
        ser = dict(_IV_SERIES or {})
    # 强制重算, 不复用 5min 缓存(缓存可能还是 15:00 前的盘中值)
    cur = _compute_const30_iv(slot, strict=True)
    _IV_FINALIZE_STATE['ts'] = time.time()
    if not cur:
        return 0                       # 行情/账户未就绪 -> 15min 后重试, 不写伪值
    items, skipped, warns = [], [], []
    for pre, iv in cur.items():
        if pre in done:
            continue                   # 本日已定稿/已判异常, 不重复
        try:
            v = float(iv)
        except (TypeError, ValueError):
            continue
        if v <= 0:
            continue
        arr = ser.get(pre) or []
        if any(d == today for d, _v in arr):
            done.add(pre)              # 幂等: 当日已有观测(重启/回填), 不覆盖
            continue
        # 门禁比【前一交易日归档值】, 不再拿同日实时值比较
        prev = None
        for d, old in reversed(arr):
            if d < today:
                try:
                    prev = float(old)
                except (TypeError, ValueError):
                    prev = None
                break
        if prev is not None:
            delta = abs(v - prev)
            if delta > _IV_FINALIZE_MAX_STEP:
                # 极端失真(临到期反解/坏 tick 会把 IV 冲到 40%~90%), 不写
                skipped.append('%s(%.3f->%.3f)' % (pre, prev, v))
                done.add(pre)
                continue
            if delta > option_greeks.CONST30_MAX_STEP:
                # 真实高波动日也在这个区间, 照常写入, 只留痕供巡检/离线清洗复核
                warns.append('%s(%.3f->%.3f)' % (pre, prev, v))
        items.append((pre, today, v))
    if skipped:
        print('[期权费率] strict 定稿极端失真, 跳过归档: %s'
              % ', '.join(skipped[:5]), flush=True)
    if warns:
        print('[期权费率] strict 定稿大幅跳变(已写入, 待离线清洗复核): %s'
              % ', '.join(warns[:5]), flush=True)
    if not items:
        return 0
    futures_db.upsert_iv_hist(items, table=_STRICT_IV_TABLE)
    # DB 写成功后才同步内存, 两边必须是同一份 items
    with _IV_SERIES_LOCK:
        if _IV_SERIES is None:
            _IV_SERIES = {}
        for pre, day, v in items:
            arr = _IV_SERIES.setdefault(pre, [])
            arr.append((day, v))
            arr.sort(key=lambda x: x[0])
            done.add(pre)
    print('[期权费率] strict 当日观测已定稿: %d 个品种 (%s)'
          % (len(items), today), flush=True)
    return len(items)


def note_ivp_priority(prefixes):
    """请求线程调用：只写内存集合, 绝不碰行情(TqApi 创建/wait_update/get_quote 必须同线程)。
    出现新前缀则唤醒扫描线程做一次优先池快扫(30s 节流, 不触发全量轮)。"""
    if not prefixes:
        return 0
    now = time.time()
    fresh = 0
    with _IV_PRI_LOCK:
        for k in [k for k, t in _IVP_PRIORITY.items() if now - t > _IVP_PRI_TTL]:
            _IVP_PRIORITY.pop(k, None)
        for p in prefixes:
            p = str(p).strip()
            if not p or len(p) > 32 or '.' not in p:
                continue
            if p not in _IVP_PRIORITY:
                fresh += 1
            _IVP_PRIORITY[p] = now
    if fresh:
        _SCAN_WAKE.set()
    return fresh


def _priority_prefixes():
    with _IV_PRI_LOCK:
        return list(_IVP_PRIORITY.keys())


def refresh_ivp_snapshot():
    """后台线程调用：用内存序列 + 实时 IV 算好全前缀快照。请求路径不再做任何 DB 读/排名。

    [2026-11-12 strict] 严格按竞品定义: 分母排除当日观测(当前值不能给自己当分母)、
    现值与历史同口径(见 compute_ivp_strict / _compute_const30_iv)。
    [2026-11-13] strict 改为【日频定稿快照】: 分子取最近一条收盘定稿观测, 分母取它
    之前的 250 个交易日, 全程不碰实时值; 样本不足 240 天直接不出数。
    legacy / 30d 分支逐字保留旧行为, 保证开关关闭时零回归。
    """
    global _IV_SNAPSHOT
    with _RATE_LOCK:
        rows = _RATE_CACHE.get('rows') or []
        rate_ts = _RATE_CACHE.get('ts') or 0.0
    strict = (_ivp_mode() == 'strict')
    cur = _current_iv_map(rows)
    with _IV_SERIES_LOCK:
        # 优先池快扫的实时 IV 比全量轮新时才覆盖(全量轮一到自然失效)。
        # strict 下快扫并不重算 30d 现值(只是复用缓存), 覆盖无意义且会污染同口径分子。
        if not strict:
            for pre, (pts, iv) in list(_IV_PRI_LIVE.items()):
                if pts >= rate_ts:
                    cur[pre] = iv
        series = _IV_SERIES or {}
        out = {}
        for pre in set(cur) | set(series):
            arr = series.get(pre) or []
            if strict:
                # [2026-11-13 日频定稿] 分子 = 最近一条收盘定稿观测(今日已定稿=今日,
                # 否则=上一交易日); 分母 = 该日之前的过去一年(250 交易日)。
                # 不碰实时值 -> 日内零漂移; 序列从 DB 恢复 -> 重启前后完全一致。
                # 样本不足则 ivp/iv 都置空 -> 前端 fkIvpHtml 不渲染, 不显示不准的数。
                if not arr:
                    continue
                arr = sorted(arr, key=lambda x: x[0])
                s = [v for _d, v in arr[:-1]][-_IVP_WINDOW_DAYS:]
                iv = arr[-1][1]
                d = {'iv': iv, 'n': len(s), 'ivp': None, 'live': True}
                if len(s) >= _IVP_STRICT_MIN_N:
                    d['ivp'] = compute_ivp_strict(s, iv)[0]
                else:
                    d['iv'] = None
                out[pre] = d
                continue
            s = [v for _d, v in arr]
            iv = cur.get(pre)
            live = iv is not None
            if iv is None and s:
                # 实时 IV 未就绪(冷启动/暖机): 用最近交易日收盘 IV 兜底, 暖机后自动切回
                iv = s[-1]
            d = {'iv': iv, 'n': len(s), 'ivp': None, 'live': live}
            if iv is not None and len(s) >= _IVP_MIN_N:
                d['ivp'] = round(sum(1 for v in s if v < iv) / len(s) * 100.0, 1)
            out[pre] = d
        _IV_SNAPSHOT = {'data': out, 'ts': time.time()}
    return out


def get_ivp_map():
    """请求路径只读内存快照(零 DB/零计算)。快照由扫描线程启动预热 + 每轮刷新。"""
    with _IV_SERIES_LOCK:
        return _IV_SNAPSHOT.get('data') or {}


# ===================== 期权链缓存 =====================
# 期权链(strikes/行权日)日内基本静态(极偶发新挂合约), 无需每 120s 扫描都查库。
# 缓存 1 小时可削掉每轮 70 次 DB 读 -> 直接削平磁盘/DB 突发; 且不影响选平值与费率计算
# (费率分子/分母来自实时报价, 非链; 链只提供 strikes/exercise, 日内不变)。
_CHAIN_CACHE = {}        # underlying -> (ts, chain)
_CHAIN_TTL = 3600.0
_CHAIN_LOCK = threading.Lock()


def _get_option_chain(underlying, exercise_date=None):
    """带 TTL 缓存的期权链查询(底层 futures_db.query_option_chain 是纯 SELECT 读, 无副作用)。
    [2026-11-18] exercise_date 透传: 只取该系列行权日的腿。🔴 实锤根因(菜油 IVP=0):
      t_option_expiry 里混入了过期系列(2611)的组合合约(MSC/MSP/-MS-C-), 挂在 2701 系列
      underlying 下; 链聚合"同 strike 取最早行权日"让组合(11-11)压过真合约(12-11);
      组合合约在 TqSdk 仍有【停走报价】(MSC9900 last=33.5, datetime=11-11), 用它反解
      ATM IV 崩到 0.7% -> IVP=0%。按系列行权日过滤后组合被排除, pick_atm 落到真单腿。"""
    key = (underlying, str(exercise_date) if exercise_date else None)
    now = time.time()
    with _CHAIN_LOCK:
        c = _CHAIN_CACHE.get(key)
        if c is not None and now - c[0] < _CHAIN_TTL:
            return c[1]
    chain = futures_db.query_option_chain(underlying, exercise_date=exercise_date)
    with _CHAIN_LOCK:
        _CHAIN_CACHE[key] = (now, chain)
    return chain


def _pct(v):
    """小数波动率 -> 百分比字符串；None -> 破折号。"""
    if v is None:
        return '—'
    try:
        return f'{float(v) * 100.0:.2f}%'
    except Exception:
        return '—'


def rate_params(src=None):
    """从 query string 取三个阈值；非法/空/负数一律回落默认（保证页面永远能开）。

    上限必须大于下限，否则两区重叠或恒空 —— 直接交换之（而非报错）。
    """
    def _f(key, dflt):
        try:
            raw = (src or {}).get(key)
            if raw is None or str(raw).strip() == '':
                return dflt
            v = float(raw)
            if v != v or v < 0:        # NaN / 负数
                return dflt
            return v
        except (TypeError, ValueError):
            return dflt

    def _i(key, dflt):
        try:
            raw = (src or {}).get(key)
            if raw is None or str(raw).strip() == '':
                return dflt
            v = int(float(raw))
            return v if v >= 0 else dflt
        except (TypeError, ValueError):
            return dflt

    low = _f('low', RATE_DEF_LOW)
    high = _f('high', RATE_DEF_HIGH)
    mind = _i('mindays', RATE_DEF_MIN_DAYS)
    if high <= low:
        low, high = high, low
    return {'low': low, 'high': high, 'mindays': mind}


def calc_option_rate(opt_price, S, rest_days):
    """期权费率(%) = 平值期权价 / 标的价格 × 365 / 到期天数。

    返回 None 表示无法计算（价格/标的缺失、非正数、NaN、到期天数 <= 0）。
    🔴 到期天数 <= 0（已到期）必须拒绝 —— 否则 365/天数 会放大成天文数字，
       把高分区彻底污染（真实高费率只有 500%~2000% 量级）。
    """
    if opt_price is None or S is None:
        return None
    try:
        p, s, d = float(opt_price), float(S), float(rest_days)
    except (TypeError, ValueError):
        return None
    if p != p or s != s or d != d:
        return None
    if p <= 0 or s <= 0 or d <= 0:
        return None
    return p / s * RATE_BASIS / d * 100.0


def pick_atm(chain, S):
    """从期权链取最接近标的价格 S 的行权价条目（= 平值）。跳过 strike 非法的条目。

    需求原话"平值期权那里可能要做个判断，哪个是平值"—— 口径即【行权价最接近标的价】。
    """
    strikes = (chain or {}).get('strikes') or []
    best, best_d = None, None
    for st in strikes:
        try:
            k = float(st['strike'])
        except (KeyError, TypeError, ValueError):
            continue
        d = abs(k - S)
        if best_d is None or d < best_d:
            best, best_d = st, d
    return best


# ===================== 扫描窗口与账号选择 =====================
def _scan_window_now(now=None):
    """扫描窗口判定：覆盖商品期权日盘+夜盘（部分品种夜盘到次日 01:00/02:30）。

    安静期 = 每日 02:45-08:45 + 全天周日 + 周六 02:45 之后（周五夜盘收在周六凌晨）。
    多扫几轮无害（订阅已就位、行情不动），少扫不漏即可。
    """
    now = now or datetime.now()
    wd = now.weekday()                       # Mon=0 .. Sun=6
    m = now.hour * 60 + now.minute
    if wd == 6:                              # 周日全天无行情
        return False
    if wd == 5 and m >= 165:                 # 周六 02:45 之后
        return False
    if 165 <= m < 525:                       # 每日 02:45-08:45
        return False
    return True


def _find_slot_by_user(user):
    for slot in (_SLOTS or {}).values():
        if getattr(slot, 'tq_user', None) == user:
            return slot
    return None


def _resolve_scan_slot():
    """选扫描槽：优先复用已钉住的账号槽(掉线则解钉)；否则按角色 primary -> shared 挑
    有效账号并 get_slot 建/取槽。绝不使用 monitor 角色账户（期货监控专用隔离）。
    返回 (slot, user)。"""
    # 1) 已钉住的账号
    if _SCAN_STATE.get('slot_user'):
        slot = _find_slot_by_user(_SCAN_STATE['slot_user'])
        if slot is not None and slot.status == 'online':
            return slot, _SCAN_STATE['slot_user']
        # 掉线/失效 -> 解钉重选
        print(f"[期权费率] 扫描账号 {_SCAN_STATE['slot_user']} 槽不可用, 重选账号", flush=True)
        _SCAN_STATE['slot_user'] = None
    # 2) 按角色挑账号
    if _SLOT_FACTORY is not None:
        try:
            from services import futures_kline
        except Exception as e:
            print(f"[期权费率] 选账号失败(无 futures_kline): {e}", flush=True)
            futures_kline = None
        if futures_kline is not None:
            for role in ('primary', 'shared'):
                try:
                    acct = None
                    for _try in range(3):   # 该角色下逐个试(排除已失败的)
                        cand = futures_kline._pick_role_tq_account(
                            role, exclude_user=_SCAN_STATE['slot_user'])
                        if not cand:
                            break
                        user, pwd = cand
                        if user in _SCAN_STATE['excluded']:
                            # _pick_role_tq_account 只支持排除一个, 这里轮换排除对象再试
                            _SCAN_STATE['slot_user'] = user
                            continue
                        acct = cand
                        break
                    if not acct:
                        continue
                    user, pwd = acct
                    slot = _SLOT_FACTORY(user, pwd)
                    if slot is not None:
                        _SCAN_STATE['slot_user'] = user
                        print(f"[期权费率] 扫描账号选定: {user} (角色 {role})", flush=True)
                        return slot, user
                except Exception as e:
                    print(f"[期权费率] 角色 {role} 选账号异常: {e}", flush=True)
    # 3) 兜底: 默认槽(账号未知, 仅应急)
    slot = (_SLOTS or {}).get(_DEFAULT_KEY) if (_SLOTS and _DEFAULT_KEY) else None
    return (slot, getattr(slot, 'tq_user', '')) if slot else (None, '')


def _scan_once(fast=False, products_override=None):
    """后台扫描一轮：全品种 -> 全部费率行（不按阈值过滤）-> 写 _RATE_CACHE。

    [2026-11-05] fast=True 为「优先池快扫」：只扫页面上报的品种子集, 跳过 HV 取数,
    不写费率页缓存/不落库, 只把实时 IV 灌进 IVP 快照(见 _scan_priority_fast)。
    返回 True=本轮有产出（拿到平值组合）；False=空转（账号无行情/未就绪），
    连续 False 达 _FAIL_FAILOVER 轮触发 failover。
    """
    slot, user = _resolve_scan_slot()
    if slot is None or slot.status != 'online' or slot.client is None or slot.client.api is None:
        print('[期权费率] 扫描跳过: 暂无可用账户槽', flush=True)
        return False
    t0 = time.time()
    all_products = _list_option_products()
    total = len(all_products)
    products = (list(products_override) if products_override is not None
                else list(all_products))
    # ETF 区按探测结果决定是否纳入（False=该账号无 ETF 权限, 整区剔除）
    if _SCAN_STATE.get('etf_ok') is False:
        products = [p for p in products if p['exchange'] not in _ETF_EXCHANGES]
    with_quote = 0
    entries, opt_symbols = [], []
    etf_entries = 0
    if products:
        uq_syms = [p['underlying'] for p in products]
        uqmap = _batch_quote_map(uq_syms, max_wait=4.0, slot=slot)
        if not uqmap:
            # 冷槽兜底：连接刚建立/订阅未回包时首拍可能全空
            uqmap = _batch_quote_map(uq_syms, max_wait=6.0, slot=slot)
        for p in products:
            S = uqmap.get(p['underlying'], {}).get('last')
            if S is None:
                continue
            with_quote += 1
            try:
                chain = _get_option_chain(p['underlying'])
            except Exception as e:
                print(f"[期权费率] 期权链查询失败 {p['underlying']}: {e}", flush=True)
                chain = None
            if not chain or not chain.get('strikes'):
                continue
            best = pick_atm(chain, S)
            if not best:
                continue
            csym = best['call']['symbol'] if best.get('call') else None
            psym = best['put']['symbol'] if best.get('put') else None
            ex = (best['call']['exercise'] if best.get('call')
                  else (best['put']['exercise'] if best.get('put')
                        else (chain.get('exercise_dates') or [None])[0]))
            entries.append({'p': p, 'S': S, 'K': best['strike'], 'exercise': ex,
                            'days': _rest_days(ex), 'csym': csym, 'psym': psym})
            if p['exchange'] in _ETF_EXCHANGES:
                etf_entries += 1
            for s in (csym, psym):
                if s:
                    opt_symbols.append(s)

    rows = []
    computed = 0
    if entries:
        # 只订阅平值合约：冷数据 3s 足够首包；已预热的热数据毫秒级
        opt_qmap = _batch_quote_map(opt_symbols, max_wait=3.0, slot=slot)
        if opt_symbols and not opt_qmap:
            opt_qmap = _batch_quote_map(opt_symbols, max_wait=6.0, slot=slot)
        # 历史波动率：按标的去重取数，TTL 缓存 + 预算封顶，避免首轮扫描拖垮天勤槽。
        # [2026-11-05] 优先池快扫跳过 HV（IVP 只需要 标的价格+平值期权价->BS 反解 IV,
        #   HV 是费率页字段, 单轮最多吃 60s 预算, 是暖机慢的主因）。
        hv_map = {}
        if not fast:
            hv_deadline = time.time() + _HV_BUDGET
            _uniq_u, _seen_u = [], set()
            for e in entries:
                u = e['p']['underlying']
                if u not in _seen_u:
                    _seen_u.add(u)
                    _uniq_u.append(u)
            for u in _uniq_u:
                if time.time() > hv_deadline:
                    break
                hv_map[u] = _get_underlying_hv(u, slot)
        etf_tried = etf_got = 0
        r_free = option_greeks.RISK_FREE_RATE
        for e in entries:
            S, days = e['S'], e['days']
            is_etf = e['p']['exchange'] in _ETF_EXCHANGES
            for side, key, label in (('call', 'csym', '平值认购 CALL'),
                                     ('put', 'psym', '平值认沽 PUT')):
                sym = e[key]
                if not sym:
                    continue
                q = opt_qmap.get(sym, {})
                opt_price = q.get('last')
                rate = calc_option_rate(opt_price, S, days)
                if is_etf:
                    etf_tried += 1
                    if rate is not None:
                        etf_got += 1
                if rate is None:
                    continue
                computed += 1
                # —— 竞品对齐字段（纯本地 BS 计算，零网络零风险）——
                # 2026-11-02: IV 反解 T 改交易日/250 口径（对齐 openvlab；秒级日历口径近月高估 IV ~3 个点）
                cls = 'CALL' if side == 'call' else 'PUT'
                t = option_greeks.annualized_t_trading(e['exercise']) if e['exercise'] else 0.0
                impv = (option_greeks.compute_impv(S, opt_price, e['K'], r_free, t, cls)
                        if (opt_price is not None and opt_price > 0 and t > 0) else None)
                bs_value = (option_greeks.compute_bs_value(S, e['K'], r_free,
                                                          option_greeks.DEFAULT_VOL, t, cls)
                            if t > 0 else None)
                intrinsic = option_greeks.compute_intrinsic_value(S, e['K'], cls)
                time_value = (option_greeks.compute_time_value(opt_price, intrinsic)
                              if opt_price is not None else None)
                moneyness = option_greeks.compute_moneyness_value(S, e['K'], cls)
                hv = hv_map.get(e['p']['underlying'])
                rows.append({'ex_name': e['p']['ex_name'], 'prod_name': e['p']['prod_name'],
                             'underlying': e['p']['underlying'], 'side_label': label,
                             'sym': sym, 'S': S, 'K': e['K'], 'price': opt_price,
                             'days': days, 'rate': rate, 'exercise': e['exercise'],
                             'chg': q.get('chg'),
                             'impv': impv, 'hv': hv, 'bs_value': bs_value,
                             'intrinsic': intrinsic, 'time_value': time_value,
                             'moneyness': moneyness})
        # ETF 权限探测（仅当前账号未定时做一次，切账号后重探）。
        # 快扫只覆盖子集, 不能据此判断整区权限 -> 跳过, 交给全量轮。
        if (not fast) and _SCAN_STATE.get('etf_ok') is None and (etf_tried > 0 or etf_entries == 0):
            with _SCAN_LOCK:
                if _SCAN_STATE.get('etf_ok') is None:
                    if etf_tried == 0:
                        _SCAN_STATE['etf_ok'] = False
                        _SCAN_STATE['etf_note'] = ('ETF 期权暂缺: 扫描账户无 A股/ETF 实时行情'
                                                   '权限（标的价取不到），升级账户后自动亮起')
                    elif etf_got == 0:
                        _SCAN_STATE['etf_ok'] = False
                        _SCAN_STATE['etf_note'] = ('ETF 期权暂缺: 扫描账户无 ETF 期权行情权限，'
                                                   '升级账户后自动亮起')
                    else:
                        _SCAN_STATE['etf_ok'] = True
                        print('[期权费率] ETF 期权权限探测: 可用', flush=True)
    stats = {'products': total, 'scanned': len(products), 'with_quote': with_quote,
             'entries': len(entries), 'computed': computed, 'rows': len(rows),
             'hv_rows': sum(1 for r in rows if r.get('hv') is not None),
             'dur': round(time.time() - t0, 1)}
    if not fast:
        _maybe_refresh_iv30(slot)
    cur_iv = _current_iv_map(rows)
    if fast:
        # 优先池插队: 只把实时 IV 灌进快照, 不碰费率页缓存/不落库(全量轮负责历史数据源)。
        # 带时间戳, 全量轮一到 _RATE_CACHE.ts 更新后这些值自然失效, 不会盖掉更新的全量值。
        _ts = time.time()
        with _IV_SERIES_LOCK:
            for pre, iv in cur_iv.items():
                _IV_PRI_LIVE[pre] = (_ts, iv)
        refresh_ivp_snapshot()
        print(f"[期权费率] 优先池快扫: {stats['scanned']} 品种, 前月IV {len(cur_iv)} 个, "
              f"耗时 {stats['dur']}s", flush=True)
        return len(entries) > 0

    in_window = _scan_window_now()
    with _RATE_LOCK:
        _RATE_CACHE.update({
            'ts': time.time(), 'rows': rows, 'stats': stats, 'acct': user,
            'etf_ok': _SCAN_STATE.get('etf_ok'), 'etf_note': _SCAN_STATE.get('etf_note', ''),
            'window': in_window,
        })
    # [2026-11-13 strict] 每日一条收盘定稿观测, 替代盘中逐轮 upsert/merge。
    if _ivp_mode() == 'strict':
        try:
            _finalize_daily_iv(slot)
        except Exception as _e:
            print('[期权费率] strict 当日观测定稿失败(下轮重试):', repr(_e))
    # 平值 IV 历史落库(IVP 数据基座): 每轮 upsert 当日一条, 当日值随扫描覆盖为最新。
    # 失败只打印不拖垮扫描(下一轮重试); 表不存在自动建。
    try:
        _persist_atm_iv(cur_iv)
    except Exception as _e:
        print('[期权费率] IV 历史落库失败(下轮重试):', repr(_e))
    # [2026-11-05] 当日值同步合进内存序列(同日覆盖/跨日追加), 不再回查 DB; 再刷新快照。
    _merge_today_iv(cur_iv)
    refresh_ivp_snapshot()
    print(f"[期权费率] 扫描完成({user}): 品种 {stats['scanned']}/{total}, "
          f"有行情 {with_quote}, 平值组合 {stats['entries']}, 费率行 {computed}, "
          f"耗时 {stats['dur']}s", flush=True)
    return len(entries) > 0


def _failover_account():
    """连续空转达标 -> 换下一个账号重扫（排除已失败者与 monitor 角色）。"""
    old = _SCAN_STATE.get('slot_user')
    with _SCAN_LOCK:
        if old and old not in _SCAN_STATE['excluded']:
            _SCAN_STATE['excluded'].append(old)
        _SCAN_STATE['slot_user'] = None
        _SCAN_STATE['fail_streak'] = 0
        _SCAN_STATE['etf_ok'] = None       # 换账号 -> ETF 权限重探
        _SCAN_STATE['etf_note'] = ''
    print(f"[期权费率] 连续 {_FAIL_FAILOVER} 轮无产出, 扫描账号 {old} -> failover "
          f"(已排除: {_SCAN_STATE['excluded']})", flush=True)


def _scan_priority_fast():
    """优先池快扫：只扫页面/监控池上报的品种, 跳过 HV(最多省 60s), 产出实时 IV 立即刷新快照。

    硬约束：全市场 80 品种扫描与当日落库不因此停摆 —— _persist_atm_iv 是 250 天历史序列
    的唯一数据源, 只扫优先池会让其它品种当天缺记录、长期稀释百分位。这里只改顺序不改范围。
    """
    pre_list = _priority_prefixes()
    if not pre_list:
        return
    wanted = set(pre_list)
    # 本地过滤: 只有在 80 品种期权表里的才可能有 IVP —— 国债/股指等无期权品种
    # (页面里显示 —) 天然被排除, 不会白等一个订阅超时, 也不会毒化天勤会话。
    all_products = _list_option_products()
    sub = [p for p in all_products if _prefix_of(p['underlying']) in wanted]
    if _SCAN_STATE.get('etf_ok') is False:
        sub = [p for p in sub if p['exchange'] not in _ETF_EXCHANGES]
    if not sub:
        return
    try:
        _scan_once(fast=True, products_override=sub)
    except Exception as e:
        print(f'[期权费率] 优先池快扫异常: {e}', flush=True)


def _scanner_worker():
    print('[期权费率] 后台扫描线程启动', flush=True)
    # [2026-11-05] 启动即预热: 后台线程读一次历史全表 + 用最近收盘 IV 兜底算好快照,
    # 页面首拉只读内存字典, 不再有任何请求路径 DB 读, 也不会出现"重启后几分钟空白"。
    try:
        n = _load_iv_series_once()
        refresh_ivp_snapshot()
        print(f'[期权费率] IVP 快照预热完成: 历史 {n} 行', flush=True)
    except Exception as e:
        print(f'[期权费率] IVP 快照预热失败(下轮重试): {e}', flush=True)
    next_full = time.monotonic()
    last_fast = 0.0
    while not _SCAN_STOP.is_set():
        try:
            now = time.monotonic()
            if not _scan_window_now():
                _SCAN_STOP.wait(_IDLE_INTERVAL)
                next_full = time.monotonic()
                continue
            # 页面上报了新前缀 -> 30s 节流的优先池快扫(不触发全量轮, 防频繁全扫拖垮进程)。
            # 节流窗口内不清 wake: 期间新到达的前缀等窗口一过立即补扫, 不会丢。
            if _SCAN_WAKE.is_set() and now - last_fast >= 30.0:
                _SCAN_WAKE.clear()
                try:
                    _load_iv_series_once_if_needed()
                except Exception:
                    pass
                _scan_priority_fast()
                last_fast = time.monotonic()
            # 全量轮按 120s 独立计时, 不因插队而提前
            if now >= next_full:
                try:
                    ok = _scan_once()
                except Exception as e:
                    ok = False
                    print(f'[期权费率] 扫描异常: {e}', flush=True)
                if ok:
                    _SCAN_STATE['fail_streak'] = 0
                else:
                    _SCAN_STATE['fail_streak'] += 1
                    if _SCAN_STATE['fail_streak'] >= _FAIL_FAILOVER:
                        _failover_account()
                next_full = time.monotonic() + _SCAN_INTERVAL
            _SCAN_STOP.wait(2.0)
        except Exception as e:
            print(f'[期权费率] 扫描线程异常(继续): {e}', flush=True)
            _SCAN_STOP.wait(60)
    print('[期权费率] 后台扫描线程退出', flush=True)


def _cache_snapshot():
    """页面用的缓存只读快照（浅拷贝即可，行 dict 一经写入不再变更）。"""
    with _RATE_LOCK:
        return {'ts': _RATE_CACHE['ts'], 'rows': list(_RATE_CACHE['rows']),
                'stats': dict(_RATE_CACHE['stats']), 'acct': _RATE_CACHE['acct'],
                'etf_ok': _RATE_CACHE['etf_ok'], 'etf_note': _RATE_CACHE['etf_note'],
                'window': _RATE_CACHE['window']}


# ===================== 页面 =====================
_STYLE = """<style>
:root{--bg:#06080f;--surface:#0b1120;--border:#222d42;--text:#e8eef7;--muted:#8595ac;--accent:#2dd4ff;--up:#ff4d4f;--down:#19c37d;--gold:#f7b500}
html,body{margin:0;font-family:'Microsoft YaHei','PingFang SC',sans-serif;background:var(--bg);color:var(--text);font-size:14px}
.opt-page{min-height:100vh;padding:12px 14px 40px}
.page-title{color:var(--gold);font-size:22px;font-weight:800;margin-bottom:4px}
.page-sub{color:var(--muted);font-size:13px;margin-bottom:14px}
.opt-table{width:100%;border-collapse:collapse;background:var(--surface);border:1px solid var(--border);border-radius:8px;overflow:hidden}
.opt-table th,.opt-table td{padding:8px 10px;border-bottom:1px solid #1a2435;text-align:center;white-space:nowrap;font-size:13px}
.opt-table th{background:#0f172a;color:var(--accent);font-size:13px;position:sticky;top:0;z-index:10}
.opt-table tr:hover{background:#16223a}
.opt-table .left{text-align:left}
.table-wrap{overflow-x:auto;width:100%;border-radius:8px}
.main-opt-table{min-width:2200px}
.up{color:var(--up)} .down{color:var(--down)}
.btn{display:inline-block;padding:4px 10px;background:linear-gradient(90deg,var(--accent),#a855f7);color:#05101c;border-radius:4px;font-size:12px;font-weight:700;text-decoration:none;cursor:pointer;border:none}
.btn:hover{opacity:.9}
.note{color:var(--muted);font-size:12px;margin-top:8px}
.empty{padding:30px;color:var(--muted);text-align:center;background:var(--surface);border:1px dashed var(--border);border-radius:8px}
.filter-form{display:flex;flex-wrap:wrap;gap:10px;background:var(--surface);padding:12px;border:1px solid var(--border);border-radius:8px;margin-bottom:14px;align-items:flex-end}
.filter-form label{display:flex;flex-direction:column;gap:4px;font-size:12px;color:var(--muted)}
.filter-form input{padding:5px 8px;background:#0d1424;border:1px solid var(--border);color:var(--text);border-radius:4px;width:110px}
.etf-note{padding:8px 12px;background:#141c2e;border:1px solid var(--border);border-left:3px solid var(--gold);border-radius:6px;color:var(--muted);font-size:12px;margin-bottom:10px}
.collapse-head{display:flex;align-items:center;gap:8px;cursor:pointer;user-select:none;color:var(--gold);font-size:15px;font-weight:700;margin:18px 0 6px;padding:6px 0;border-bottom:1px solid var(--border)}
.collapse-head:hover{color:#ffd54a}
.collapse-head .tri{display:inline-block;transition:transform .18s;font-size:11px;color:var(--muted)}
.collapse-head.open .tri{transform:rotate(90deg)}
.collapse-head .badge{font-size:12px;color:var(--muted);font-weight:400;margin-left:4px}
.collapse-body{display:none;margin-bottom:8px}
.collapse-body.open{display:block}
</style>"""

_SCRIPT = """
<script>
function optBase(){var s='/',a='api',g='gw';
  var isGw=location.pathname.split(s).slice(1,3).join(s)===a+s+g;
  return isGw?s+a+s+g+s+'optrate':s+'optrate';}
function applyRate(){
  var l=document.getElementById('rLow'),h=document.getElementById('rHigh'),m=document.getElementById('rMin');
  var q=[];
  if(l&&l.value!=='') q.push('low='+encodeURIComponent(l.value));
  if(h&&h.value!=='') q.push('high='+encodeURIComponent(h.value));
  if(m&&m.value!=='') q.push('mindays='+encodeURIComponent(m.value));
  // 🔴 跳走再跳回会丢失 URL 上的过滤条件 —— 应用前先把当前条件存档, 以便返回时自动恢复
  try{
    if(q.length) localStorage.setItem('optrate_filter', JSON.stringify({low:l.value, high:h.value, mindays:m.value}));
    else localStorage.removeItem('optrate_filter');
  }catch(e){}
  location.href=optBase()+(q.length?('?'+q.join('&')):'');
}
function resetRate(){
  // 恢复默认 = 清除存档的过滤条件(否则落地无参会被自动恢复成上次条件)
  try{ localStorage.removeItem('optrate_filter'); }catch(e){}
  location.href=optBase();
}
function gotoOptChain(u){
  var s='/',a='api',g='gw';
  var isGw=location.pathname.split(s).slice(1,3).join(s)===a+s+g;
  var base=isGw?s+a+s+g+s+'optchain':s+'optchain';
  location.href=base+'/chain?underlying='+encodeURIComponent(u);
}
// 数据由后台扫描线程维护: 仅扫描窗口内每 60s 轻刷新一次(读缓存, 服务端毫秒级);
// 闭市窗口数据不变, 不刷新(对齐全站"闭市休息"原则)。
(function(){ var WIN=__WINDOW__; if(WIN){ setInterval(function(){ location.reload(); }, 60000); } })();
// 全市场费率总览折叠: 默认收起(主焦点是下方过滤分区); 状态持久化, 避免 60s 刷新回弹
function toggleAll(){
  var h=document.getElementById('allHead'), b=document.getElementById('allBody');
  if(!h||!b) return;
  var op=!h.classList.contains('open');
  h.classList.toggle('open', op); b.classList.toggle('open', op);
  try{ localStorage.setItem('optrate_all_open', op?'1':'0'); }catch(e){}
}
(function(){
  try{
    if(localStorage.getItem('optrate_all_open')==='1'){
      var h=document.getElementById('allHead'), b=document.getElementById('allBody');
      if(h&&b){ h.classList.add('open'); b.classList.add('open'); }
    }
  }catch(e){}
})();
// 🔴 落地无过滤参数时, 从 localStorage 恢复上次应用的筛选条件(跳走再跳回不再重置)
//   用 location.replace 替换当前历史项, 避免产生多余返回记录, 也不会触发死循环
//   (带参落地时 sp.has 命中, 该 IIFE 不再执行)。
(function(){
  try{
    var sp=new URLSearchParams(location.search);
    if(sp.has('low')||sp.has('high')||sp.has('mindays')) return;
    var raw=localStorage.getItem('optrate_filter');
    if(!raw) return;
    var f=JSON.parse(raw); if(!f) return;
    var q=[];
    if(f.low!==undefined&&f.low!=='') q.push('low='+encodeURIComponent(f.low));
    if(f.high!==undefined&&f.high!=='') q.push('high='+encodeURIComponent(f.high));
    if(f.mindays!==undefined&&f.mindays!=='') q.push('mindays='+encodeURIComponent(f.mindays));
    if(q.length) location.replace(optBase()+'?'+q.join('&'));
  }catch(e){}
})();
</script>
"""


def option_rate_page():
    """期权费率页：读后台扫描缓存 -> 按用户阈值过滤排序 -> 两分区展示。

    🔴 缓存存的是【未过滤的全量行】，阈值过滤在这一步做 —— 改阈值零等待，
    不用等下一轮扫描（2026-10-26 用户确认的后台定时方案）。
    """
    prm = rate_params(request.args if request else None)
    snap = _cache_snapshot()

    # 首屏兜底: 后台首轮扫描尚未完成（进程刚启动/冷槽连接中）
    if not snap['ts']:
        return ('<!DOCTYPE html><html lang="zh"><head><meta charset="UTF-8">'
                '<meta http-equiv="refresh" content="10">'
                '<title>期权费率</title>' + _STYLE +
                '</head><body><div class="opt-page">'
                '<div class="page-title">期权费率</div>'
                '<div class="page-sub">费率 = 平值期权价 / 标的价格 × 365 / 到期天数</div>'
                '<div class="empty">后台扫描启动中（全品种首次采集约需 1~2 分钟），'
                '页面每 10 秒自动刷新，无需手动操作。</div>'
                '</div></body></html>')

    rows = snap['rows']
    # 🔴 阈值过滤【只在请求时做】：低区另加到期天数门槛（需求原文只对 <5% 段要求天数），
    #   高区不限天数 —— 临近到期费率爆表（恰恰最值得看）不能被天数门槛滤掉。
    low_rows = [r for r in rows if r['rate'] < prm['low']
                and r['days'] is not None and r['days'] > prm['mindays']]
    high_rows = [r for r in rows if r['rate'] > prm['high']]
    # 排序：低区升序（最便宜在前）/ 高区降序（最贵在前）—— 需求人确认的方向
    low_rows.sort(key=lambda r: r['rate'])
    high_rows.sort(key=lambda r: r['rate'], reverse=True)
    stats = snap['stats']
    data_ts = datetime.fromtimestamp(snap['ts']).strftime('%m-%d %H:%M') if snap['ts'] else ''

    def _rows_html(rows):
        out = []
        for r in rows:
            safe_u = html.escape(r['underlying']).replace("'", "\\'")
            chg = r.get('chg')
            if chg is None:
                chg_html = '<span style="color:var(--muted)">—</span>'
            else:
                cls = 'up' if chg >= 0 else 'down'
                chg_html = f'<span class="{cls}">{_fmt(chg)}</span>'
            out.append(
                f'<tr>'
                f'<td class="left">{html.escape(r["ex_name"])}</td>'
                f'<td class="left">{html.escape(r["prod_name"])}</td>'
                f'<td class="left">{html.escape(r["underlying"])}</td>'
                f'<td class="left">{html.escape(r["side_label"])}<br>'
                f'<span style="color:var(--muted);font-size:11px">{html.escape(r["sym"])}</span></td>'
                f'<td>{_fmt(r["S"])}</td><td>{_fmt(r["K"])}</td>'
                f'<td>{_fmt(r["price"])}</td><td>{chg_html}</td>'
                f'<td><b>{_fmt(r["rate"], 2)}%</b></td>'
                f'<td>{_fmt(r["days"], 0) if r["days"] is not None else "—"}</td>'
                f'<td>{html.escape(str(r["exercise"] or ""))}</td>'
                f'<td>{_pct(r.get("impv"))}</td>'
                f'<td>{_pct(r.get("hv"))}</td>'
                f'<td>{_fmt(r.get("bs_value"))}</td>'
                f'<td>{_fmt(r.get("intrinsic"))}</td>'
                f'<td>{_fmt(r.get("time_value"))}</td>'
                f'<td>{_fmt(r.get("moneyness"))}</td>'
                f'<td><a class="btn" href="#" onclick="gotoOptChain(\'{safe_u}\');return false;">T型报价</a></td>'
                f'</tr>'
            )
        return ''.join(out)

    head = ('<tr><th class="left">交易所</th><th class="left">品种</th><th class="left">标的</th>'
            '<th class="left">合约</th><th>标的价格</th><th>行权价</th><th>期权价</th><th>涨跌</th>'
            '<th>期权费率</th><th>剩余天数</th><th>行权日</th>'
            '<th>隐含波动率</th><th>历史波动率</th><th>理论价</th><th>内在价值</th><th>时间价值</th><th>虚实值</th>'
            '<th>操作</th></tr>')

    def _table(title, tip, rows, no_title=False):
        if rows:
            inner = _rows_html(rows)
            body = ('<div class="table-wrap"><table class="opt-table main-opt-table">'
                    f'<thead>{head}</thead><tbody>{inner}</tbody></table></div>')
        elif not rows and stats.get('rows', 0) == 0:
            # 全市场都没算出任何费率 = 行情未就绪，不是"阈值外"
            body = ('<div class="empty">后台扫描暂未算出任何费率（行情未就绪或扫描账户异常），'
                    '数据时间 ' + (data_ts or '—') + '，若持续为空请联系管理员检查扫描账号</div>')
        else:
            body = (f'<div class="empty">全市场共算出 {stats.get("rows", 0)} 条费率，'
                    f'均未落入该区（阈值外属正常 —— 极端费率本就稀少）</div>')
        if no_title:
            return body
        return (f'<h3 style="color:var(--gold);margin:16px 0 6px;font-size:15px">{title}</h3>'
                f'<p class="note" style="margin:0 0 8px">{tip}</p>{body}')

    form = (
        '<form class="filter-form" method="get" onsubmit="return false">'
        f'<label>低费率上限(%)<input type="number" step="0.1" name="low" value="{prm["low"]}" id="rLow"></label>'
        f'<label>高费率下限(%)<input type="number" step="1" name="high" value="{prm["high"]}" id="rHigh"></label>'
        f'<label>低分区最小到期天数<input type="number" step="1" name="mindays" value="{prm["mindays"]}" id="rMin"></label>'
        '<button class="btn" onclick="applyRate()">应用</button>'
        '<button class="btn" onclick="resetRate()">恢复默认</button>'
        '<span class="note" style="margin:0">数据由后台定时扫描，改阈值立即生效</span>'
        '</form>'
    )
    etf_bar = ''
    if snap['etf_ok'] is False and snap['etf_note']:
        etf_bar = f'<div class="etf-note">{html.escape(snap["etf_note"])}</div>'
    if snap['etf_ok'] is True:
        etf_status = '<span style="color:var(--down)">ETF期权✓已纳入</span>'
    elif snap['etf_ok'] is False:
        etf_status = '<span style="color:var(--muted)">ETF期权未纳入</span>'
    else:
        etf_status = '<span style="color:var(--gold)">ETF期权探测中</span>'
    summary = (f'<div class="note" style="margin:0 0 10px">扫描账号 {html.escape(snap["acct"] or "—")} ｜ '
               f'数据时间 {data_ts}（{"扫描中" if snap["window"] else "闭市保温"}，'
               f'{"每 60 秒自动刷新" if snap["window"] else "开市自动恢复"}）｜ {etf_status}<br>'
               f'全市场期权品种 {stats.get("products", 0)} 个 ｜ 本轮纳入 {stats.get("scanned", 0)} 个 ｜ '
               f'有实时行情 {stats.get("with_quote", 0)} 个 ｜ 平值组合 {stats.get("entries", 0)} 组 ｜ '
               f'算出费率 {stats.get("rows", 0)} 条（低区命中 {len(low_rows)}，高区命中 {len(high_rows)}，'
               f'历史波动率覆盖 {stats.get("hv_rows", 0)} 条）</div>')
    # 全市场费率总览：把全部费率行按费率降序平铺，解决"两区常空"痛点
    # （极端高低费率本就稀少，旧版仅展示阈值内外分区，多数时间两区都空）。
    # 2026-11-02: 该区可折叠（默认收起）—— 主焦点是下方"符合条件过滤"的分区，
    #   总览只是备查，收起后过滤列表直达视野、页面更聚焦。折叠状态 localStorage 持久化，
    #   避免扫描窗口每 60s 自动刷新回弹。
    all_rows = sorted(rows, key=lambda r: r['rate'], reverse=True)
    overview = (
        '<div class="collapse-head" id="allHead" onclick="toggleAll()">'
        '<span class="tri">&#9654;</span>'
        '<span>全市场费率总览</span>'
        f'<span class="badge">全部 {len(all_rows)} 条，按费率降序 · 点击展开/收起</span>'
        '</div>'
        '<div class="collapse-body" id="allBody">'
        + _table('', '', all_rows, no_title=True)
        + '</div>'
    )
    body = (
        form
        + etf_bar
        + summary
        + overview
        + _table(f'一、低费率区（费率 &lt; {_fmt(prm["low"], 1)}%，升序）',
                 f'期权相对标的极便宜（隐含波动率低）。仅显示到期天数 &gt; {_fmt(prm["mindays"], 0)} 天的合约，'
                 f'按费率<b>升序</b>排列，越便宜越靠前。', low_rows)
        + _table(f'二、高费率区（费率 &gt; {_fmt(prm["high"], 1)}%，降序）',
                 f'期权相对标的极贵（隐含波动率爆表）。<b>不限到期天数</b>（临近到期爆表最值得看），'
                 f'按费率<b>降序</b>排列，越贵越靠前。', high_rows)
    )
    script = _SCRIPT.replace('__WINDOW__', '1' if snap['window'] else '0')
    return ('<!DOCTYPE html><html lang="zh"><head><meta charset="UTF-8">'
            '<title>期权费率</title>'
            + _STYLE + script
            + '</head><body>'
              '<div class="opt-page">'
              '<div class="page-title">期权费率</div>'
              '<div class="page-sub">费率 = 平值期权价 / 标的价格 × 365 / 到期天数；'
              '全市场扫描（期货期权 + 股指期权 + ETF 期权），各品种取最近月份主力链平值组合。'
              '新增竞品字段：隐含/历史波动率、BS 理论价、内在/时间价值、虚实值（纯本地计算，零网络）。</div>'
            + body + '</div></body></html>')


def api_rate_params():
    """GET /optrate/api/params —— 回显当前生效的三个阈值与缓存状态（前端自检/调试用）。"""
    snap = _cache_snapshot()
    return jsonify({'ok': True, **rate_params(request.args),
                    'cached_rows': len(snap['rows']),
                    'data_ts': snap['ts'], 'acct': snap['acct'],
                    'etf_ok': snap['etf_ok'], 'window': snap['window']})


def register_routes(app, slots=None, default_key=None, get_slot=None, slot_factory=None):
    """挂载 /optrate 全部路由，并启动后台扫描线程。由 main.py 在服务启动时调用。"""
    global _SLOTS, _DEFAULT_KEY, _GET_SLOT, _SLOT_FACTORY, _SCAN_STARTED
    _SLOTS = slots
    _DEFAULT_KEY = default_key
    _GET_SLOT = get_slot
    _SLOT_FACTORY = slot_factory

    app.add_url_rule('/optrate', view_func=option_rate_page, methods=['GET'], strict_slashes=False)
    app.add_url_rule('/optrate/', view_func=option_rate_page, methods=['GET'], strict_slashes=False)
    app.add_url_rule('/optrate/api/params', view_func=api_rate_params, methods=['GET'],
                     strict_slashes=False)
    if not _SCAN_STARTED:
        _SCAN_STARTED = True
        threading.Thread(target=_scanner_worker, name='optrate-scanner', daemon=True).start()
    print("[期权费率模块] 路由已注册: /optrate, /optrate/api/params (后台扫描线程已启动)", flush=True)
