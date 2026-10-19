# -*- coding: utf-8 -*-
"""期货监控「计算根数 / 取值根数」设置(2026-10-13 用户拍板)。

两个设置作用在两个不同环节, 不可混为一谈:

  计算根数(calc_bars) —— 【算指标】环节: 从K线仓库取多少根 bar 去算指标。
      下限 45 根 = MACD(12,26,9) 的种子门槛(slow26 + signal9 = 35 根才出值,
      45 根是已验证的安全线)。低于此值算出的 DIF/DEA 是种子垃圾 = PVC 假金叉事故根因。
      → 低于阈值【数字标黄提示, 不阻止保存、不阻止运行】(用户 2026-10-13 裁定)。

  取值根数(take_bars) —— 【记录信号】环节: 算完之后, 最近 N 根内出现过状态就记录。
      语义 = "最近 N 根有交叉就记录"(对应检测器原有的 recent_bars 参数)。
      每周期一个值, 不按规则类型细分(用户裁定: 方便用户使用)。

存储: t_kline_setting (k/v, 期货监控线独占, 不与股票线共用)。

派生周期换算(2026-10-19 派生制, 用户拍板双向换算提示):
    15m/30m/60m 由【5m】本地重采样(每根目标柱最多含 3/6/12 根源柱),
    周/月/季由【日线】重采样(5/21/63)。故"源周期的实际可用根数"决定派生周期的可用根数:
        5m 3600 根 -> 15m 1200 / 30m 600 / 60m 300
        日线 2000 根 -> 周 400 / 月 95 / 季 31
    月/季要过 45 根门槛, 需日线 >= 945 / 2835 根(季在 2000 根上限下天然不够, 属预期)。
    填派生周期 -> 提示源周期需要多少根; 填源周期 -> 提示派生周期实际可得根数。
"""
import json
import threading

from services import futures_db

# ---------------------------------------------------------------- 常量
PERIODS = ("1m", "5m", "15m", "30m", "60m", "day", "week", "month", "quarter")
# 原子周期 = 需要向天勤真实订阅的周期(2026-10-19 派生制: 只剩 1m/5m/day)
ATOMIC_PERIODS = ("1m", "5m", "day")
# 派生周期 = 由原子周期本地重采样而来(分钟线 15m/30m/60m 由 5m; 周/月/季 由 day)
DERIVED_PERIODS = ("15m", "30m", "60m", "week", "month", "quarter")

PERIOD_LABEL = {
    "1m": "1分钟", "5m": "5分钟", "15m": "15分钟", "30m": "30分钟",
    "60m": "60分钟", "day": "日线", "week": "周线", "month": "月线", "quarter": "季线",
}

MIN_CALC_BARS = 45          # MACD 种子门槛(硬底线, 低于此值不出信号)
MIN_TAKE_BARS = 1           # 取值窗口至少 1 根
MAX_CALC_BARS = 10000       # 天勤序列长度上限
MAX_TAKE_BARS = 500

# 标准默认值(用户 2026-10-13: "默认按照标准来")
#   计算根数: 原子周期 300(与现行 WIN=300 同口径, 切换不回退) / 日线 500 / 派生周期 300
#   取值根数: 3(与现行 DEFAULT_RULES 的 recent_bars=3 同口径)
DEFAULT_CALC_BARS = {
    "1m": 300, "5m": 300, "15m": 300, "30m": 300, "60m": 300,
    "day": 500, "week": 300, "month": 300, "quarter": 300,
}
DEFAULT_TAKE_BARS = {p: 3 for p in PERIODS}

# 派生周期换算系数: N 根派生周期约需多少根源周期(上界, 每根目标柱最多含 factor 根源柱)
#🔴 2026-10-19 派生制扩展到分钟线: 15m/30m/60m 由 5m 派生(实测与天勤直取逐根一致,
#   含跨休市合并桶), 故分钟线也要按源深度钳制 —— 60m 设 800 根需要 5m 有 9600 根。
_DERIVED_MIN_FACTOR = {"15m": 3, "30m": 6, "60m": 12}      # 源 = 5m
_DERIVED_DAY_FACTOR = {"week": 5, "month": 21, "quarter": 63}   # 源 = day
# 源周期 -> 固定取数根数(与 scan_store.SRC_FETCH_COUNT 保持一致; 这里只用于算"最多能派生多少根")
_SRC_DEPTH = {"1m": 600, "5m": 3600, "day": 2000}

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS t_kline_setting (
    setting_key   VARCHAR(64) NOT NULL COMMENT 'k=v, 如 calc_bars.60m',
    setting_value TEXT        NOT NULL,
    update_time   DATETIME    DEFAULT NOW() ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (setting_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='期货监控K线仓库设置(计算根数/取值根数)';
"""

_lock = threading.Lock()
_cache = {}          # {'calc_bars': {period: int}, 'take_bars': {period: int}}
_cache_loaded = False


def _get_conn():
    return futures_db.get_connection()


def ensure_table():
    """幂等建表(锁等待设短, 避免元数据锁永久阻塞 —— 与本项目其它表同款防护)。"""
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION lock_wait_timeout=5")
            cur.execute(_CREATE_TABLE_SQL)
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------- 读写
def _load(force=False):
    """读全表到内存缓存(设置项极少, 每次判定路径都读会浪费连接)。"""
    global _cache, _cache_loaded
    with _lock:
        if _cache_loaded and not force:
            return _cache
    vals = {}
    try:
        ensure_table()
        conn = _get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT setting_key, setting_value FROM t_kline_setting")
                for k, v in cur.fetchall():
                    vals[k] = v
        finally:
            conn.close()
    except Exception as e:
        print(f"[kline_settings] 读取失败, 使用默认值: {e}")
    parsed = {"calc_bars": {}, "take_bars": {}}
    for p in PERIODS:
        for kind in parsed:
            try:
                parsed[kind][p] = int(vals.get(f"{kind}.{p}", ""))
            except (TypeError, ValueError):
                parsed[kind][p] = (DEFAULT_CALC_BARS if kind == "calc_bars"
                                   else DEFAULT_TAKE_BARS)[p]
    with _lock:
        _cache = parsed
        _cache_loaded = True
    return parsed


def _save_one(key, value):
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO t_kline_setting (setting_key, setting_value) VALUES (%s,%s) "
                "ON DUPLICATE KEY UPDATE setting_value=VALUES(setting_value)",
                (key, str(value)))
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------- 对外 API
def get_calc_bars(period):
    """该周期的计算根数(取多少根 bar 算指标)。"""
    return int(_load()["calc_bars"].get(period) or DEFAULT_CALC_BARS.get(period, 300))


def get_take_bars(period):
    """该周期的取值根数(最近 N 根内有状态就记录)。"""
    return int(_load()["take_bars"].get(period) or DEFAULT_TAKE_BARS.get(period, 3))


def _derive_factor(period):
    """该派生周期的换算系数(根源柱数/根目标柱), 非派生周期返回 None。"""
    return _DERIVED_MIN_FACTOR.get(period) or _DERIVED_DAY_FACTOR.get(period)


def _source_of(period):
    """派生周期的源原子周期; 原子周期返回自身。"""
    return "5m" if period in _DERIVED_MIN_FACTOR else ("day" if period in _DERIVED_DAY_FACTOR else period)


def get_effective_calc_bars(period):
    """该周期实际可用的计算根数 —— 受【源周期仓库深度】钳制(派生周期场景)。

    派生周期由源周期本地重采样得到, 所以 60m 的真实可用根数 = 5m 深度 / 12,
    周/月/季 = day 深度 / (5|21|63)。小于用户填的值时以真实值为准(设置面板标黄提示)。

    🔴 口径纪律(2026-10-19 修正, 别退回旧写法):
       上界用的是【源周期的仓库深度 _SRC_DEPTH】, **不是**源周期自己那个"计算根数"设置 ——
       两者是不同的东西: "5m 算指标用 300 根"是判定窗口, 而仓库里躺着 3600 根 5m 够派生。
       早期误用 get_effective_calc_bars(src) 二次压制, 导致 60m = 300/12 = 25 根 < 45 门槛,
       60m 周期会完全不出信号(功能倒退)。修正后 60m = 3600/12 = 300 根, 正常出信号。
    """
    n = get_calc_bars(period)
    factor = _derive_factor(period)
    if factor and period not in ATOMIC_PERIODS:
        n = min(n, _SRC_DEPTH.get(_source_of(period), n) // factor)
    return max(0, n)


def set_bars(calc_bars=None, take_bars=None):
    """保存设置(只写入传入的项)。返回实际保存后的全量设置 + 校验结果。"""
    ensure_table()
    written = []
    for kind, src in (("calc_bars", calc_bars), ("take_bars", take_bars)):
        if not src:
            continue
        for p in PERIODS:
            if p not in src:
                continue
            try:
                v = int(src[p])
            except (TypeError, ValueError):
                continue
            _save_one(f"{kind}.{p}", v)
            written.append(f"{kind}.{p}")
    if written:
        _load(force=True)
    return describe()


# ---------------------------------------------------------------- 校验/元数据
def validate_calc_bars(period, n):
    """计算根数校验。低于 45 根只标黄, 不阻止(用户 2026-10-13 裁定: 只警告不限制)。"""
    warnings = []
    if n < MIN_CALC_BARS:
        warnings.append(
            f"低于 MACD(12,26,9) 种子门槛 {MIN_CALC_BARS} 根: 指标处于种子期, "
            f"可能产生假金叉/假死叉(PVC 事故教训), 该周期实际不出信号")
    if n > MAX_CALC_BARS:
        warnings.append(f"超过天勤序列上限 {MAX_CALC_BARS} 根, 将被截断")
    return {
        "level": "warn" if warnings else "ok",
        "warnings": warnings,
        "usable": n >= MIN_CALC_BARS,
    }


def validate_take_bars(period, n, calc_bars=None):
    """取值根数校验: 必须 >=1; 且计算根数要留得下"种子期 + 取值窗口"。"""
    warnings = []
    if n < MIN_TAKE_BARS:
        warnings.append(f"取值根数至少 {MIN_TAKE_BARS} 根")
    cb = calc_bars if calc_bars is not None else get_calc_bars(period)
    # 取值窗口不能伸进种子期: 至少要有 45 根种子 + N 根取值
    if cb < MIN_CALC_BARS + n - 1:
        warnings.append(
            f"计算根数 {cb} 偏小: 建议 >= {MIN_CALC_BARS + n - 1} "
            f"(种子期 {MIN_CALC_BARS} + 取值窗口 {n})")
    return {
        "level": "warn" if warnings else "ok",
        "warnings": warnings,
        "usable": n >= MIN_TAKE_BARS,
    }


def _derived_preview(period, calc_cache=None):
    """派生周期换算预览: 该周期实际能得到多少根。"""
    factor = _derive_factor(period)
    if not factor:
        return None
    src = _source_of(period)
    # 显示的源根数 = 该源周期的仓库深度(与get_effective_calc_bars 的钳制口径一致),
    # 不能用源周期自己的 calc_bars —— 否则 5m 设 300 会显示成"60m 约 25 根", 与实际不符。
    src_n = _SRC_DEPTH.get(src, 0)
    avail = src_n // factor
    need = MIN_CALC_BARS
    return {
        "factor": factor,
        "source": src,
        "source_label": PERIOD_LABEL.get(src, src),
        "source_bars": src_n,
        "available": avail,
        "need": need,
        "enough": avail >= need,
        "hint": (f"{PERIOD_LABEL.get(src, src)}源 {src_n} 根 → {PERIOD_LABEL[period]} 约 {avail} 根"
                 + ("" if avail >= need else f", 少于门槛 {need} 根, 该周期不出信号")),
    }


def describe():
    """全量设置 + 校验 + 换算预览(前端设置面板直接渲染这份数据)。"""
    cfg = _load(force=True)
    items = []
    for p in PERIODS:
        cb = int(cfg["calc_bars"].get(p) or DEFAULT_CALC_BARS[p])
        tb = int(cfg["take_bars"].get(p) or DEFAULT_TAKE_BARS[p])
        eff = _effective_with(cfg, p)
        item = {
            "period": p,
            "label": PERIOD_LABEL[p],
            "derived": bool(_derive_factor(p)),
            "source": _source_of(p),
            "calc_bars": cb,
            "take_bars": tb,
            "eff_calc_bars": eff,
            "calc_check": validate_calc_bars(p, cb),
            "take_check": validate_take_bars(p, tb, cb),
            "preview": _derived_preview(p, cfg),
        }
        items.append(item)
    return {
        "ok": True,
        "min_calc_bars": MIN_CALC_BARS,
        "items": items,
        "hints": {
            "calc": "计算根数: 从K线仓库取多少根 bar 去算指标。低于 45 根时 MACD 处于种子期, "
                    "可能产生假信号(数字标黄, 仍可保存)。",
            "take": "取值根数: 算完之后, 最近 N 根内出现状态就记录该信号。值越大越容易记录到"
                    "稍早的交叉, 但也可能收录已过去的信号。",
            "derived": "15m/30m/60m 由 5m 派生(60m=5m的12倍, 30m=6倍, 15m=3倍), "
                       "周/月/季由日线派生(周=日线/5, 月=日线/21, 季=日线/63); "
                       "实际可用根数受【源周期】深度限制。",
        },
    }


def _effective_with(cfg, period):
    n = int(cfg["calc_bars"].get(period) or DEFAULT_CALC_BARS[period])
    factor = _derive_factor(period)
    if factor and period not in ATOMIC_PERIODS:
        # 上界取【源周期仓库深度】, 不被源周期自己的 calc_bars 二次压制(同 get_effective_calc_bars)
        n = min(n, _SRC_DEPTH.get(_source_of(period), n) // factor)
    return max(0, n)