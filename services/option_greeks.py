"""期权希腊值与隐含波动率计算（纯 Python Black-Scholes Closed-Form）。

说明：
- 这些函数均为纯数学计算，输入标的价格 S、行权价 K、无风险利率 r、
  年化波动率 v、年化到期时间 t、期权方向 option_class，输出希腊字母/隐含波动率。
- 不需要实时行情连接即可在本地验证计算正确性；实时行情只是用来提供 S / 期权价。
- 为什么不用 tqsdk.tafunc：tafunc 每个合约需多次调用且内部走 pandas Series 包装，
  对一个期权链(约 56 行权价 × 双边)调用 600+ 次会把单次请求拖到 500ms+。
  改用纯数学 BS 后，单次请求降到亚毫秒级，满足毫秒级响应需求。
"""

import datetime
import math

# 默认无风险利率（年化）。实盘可改为 SHIBOR/国债收益率。
RISK_FREE_RATE = 0.025
# 当无法取得实时隐含波动率时，BS 希腊值使用的默认年化波动率。
DEFAULT_VOL = 0.25

# ===== [2026-11-12] 30 天固定期限平值隐波的统一生产口径 =====
# 竞品 IVP「平值隐波(1个月滚动窗口)」要求分子(现值)与分母(历史每日序列)
# 是【同一个指标】。历史回填(backfill_hiv --mode 30d)与实时扫描
# (option_rate._compute_const30_iv) 必须共用这一组常量 + const30_iv()，
# 否则期限/过滤规则各写一份就会产生系统性偏差(实测 CZCE.PX 偏差 16 个点)。
CONST30_TARGET_DAYS = 30.0        # 目标剩余自然日(竞品「1个月滚动窗口」)
CONST30_MODE = 'linear'           # 隐波按剩余天数线性插值(与竞品数值更接近)
CONST30_MIN_DTE = 7.0             # 剩余自然日 <7 的档一律剔除: t→0 时 IV 反解失真
CONST30_MAX_STEP = 0.08           # 相邻观测单日跳变上限(8 个隐波点), 超出视为数据异常


# ===== 纯 Python Black-Scholes 实现（替代 tafunc/pandas，避免逐合约调用开销）=====
# 说明：原实现每个合约调用 5~6 次 tafunc（pandas Series 包装），56 个行权价 × 双边
# 约 600+ 次调用，单次请求耗时 500ms+。改用纯数学实现后，单次请求降到亚毫秒级。
import math

def _norm_cdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def _norm_pdf(x):
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)

def _bs_core(S, K, r, v, t, option_class):
    """返回 (price, delta, gamma, theta, vega, rho)，纯数学 Closed-Form。参数非法返回 None。"""
    if S is None or K is None or v is None or t is None or t <= 0 or v <= 0 or S <= 0 or K <= 0:
        return None
    S = float(S); K = float(K); r = float(r); v = float(v); t = float(t)
    is_call = str(option_class).upper().startswith("C")
    sqrt_t = math.sqrt(t)
    if sqrt_t == 0:
        price = max(S - K, 0.0) if is_call else max(K - S, 0.0)
        delta = (1.0 if (is_call and S > K) or (not is_call and S < K) else 0.0)
        return {"price": price, "delta": delta, "gamma": 0.0, "theta": 0.0, "vega": 0.0, "rho": 0.0}
    d1 = (math.log(S / K) + (r + 0.5 * v * v) * t) / (v * sqrt_t)
    d2 = d1 - v * sqrt_t
    Nd1 = _norm_cdf(d1); Nd2 = _norm_cdf(d2)
    pdf = _norm_pdf(d1)
    discount = math.exp(-r * t)
    if is_call:
        price = S * Nd1 - K * discount * Nd2
        delta = Nd1
        theta = -(S * pdf * v) / (2.0 * sqrt_t) - r * K * discount * Nd2
        rho = K * t * discount * Nd2
    else:
        price = K * discount * _norm_cdf(-d2) - S * _norm_cdf(-d1)
        delta = -_norm_cdf(-d1)
        theta = -(S * pdf * v) / (2.0 * sqrt_t) + r * K * discount * _norm_cdf(-d2)
        rho = -K * t * discount * _norm_cdf(-d2)
    gamma = pdf / (S * v * sqrt_t)
    vega = S * pdf * sqrt_t
    return {"price": price, "delta": delta, "gamma": gamma, "theta": theta, "vega": vega, "rho": rho}


def annualized_t(exercise_date, now=None):
    """把行权日转成"年化剩余时间"（单位：年）。已过期/非法返回 0.0。

    关键修复：必须用秒级差 (exercise_date - now).total_seconds()，不能用 .days。
    .days 会截断小数，把"不足 1 天"算成 0（如 8/25 到期、当前 8/24 → 0 天），
    导致到期日前一天的期权 t=0，BS 希腊值/理论价/IV 全空。改为年秒数换算。
    """
    if exercise_date is None:
        return 0.0
    if now is None:
        now = datetime.datetime.now()
    if isinstance(exercise_date, str):
        for fmt in ("%Y-%m-%d", "%Y-%m-%d %H:%M:%S"):
            try:
                exercise_date = datetime.datetime.strptime(exercise_date, fmt)
                break
            except ValueError:
                continue
        else:
            return 0.0
    secs = (exercise_date - now).total_seconds()
    if secs <= 0:
        return 0.0
    return secs / (365.0 * 24.0 * 3600.0)


# ===================== 交易日口径的年化剩余时间（2026-11-02） =====================
# 对齐 openvlab 等网站"平值隐波/隐波百分位"的 T 口径：剩余交易日 / 250。
# 实测 SA612（标的974/行权970/9天）：同一价格按秒级日历口径反解 IV=27.7%，
# 按交易日口径=24.9%（网站 24.48%）——近月期权 T 敏感，日历口径系统性高估 IV 约 3 个点。
# IV 反解统一走 annualized_t_trading；annualized_t(秒级日历)保留给费率%(365/日历日)等口径。
_TRADING_DAYS_PER_YEAR = 250.0

# 中国期货市场休市日（国务院 2026 年放假安排，2025-11-04 发布；交易所随休市。
# 调休补班的周六(2/14、2/28、5/9、9/20、10/10)交易所照休——按周末排除即可，无需单列）。
# 表外年份自动退化为"工作日计数"(仅扣周末)；春节/国庆长假如需精确请年度更新本表。
_HOLIDAY_RANGES = [
    (2026, 1, 1, 2026, 1, 3),     # 元旦
    (2026, 2, 15, 2026, 2, 23),   # 春节（9 天连休）
    (2026, 4, 4, 2026, 4, 6),     # 清明
    (2026, 5, 1, 2026, 5, 5),     # 劳动节
    (2026, 6, 19, 2026, 6, 21),   # 端午
    (2026, 9, 25, 2026, 9, 27),   # 中秋
    (2026, 10, 1, 2026, 10, 7),   # 国庆
]


def _expand_holidays():
    s = set()
    for y1, m1, d1, y2, m2, d2 in _HOLIDAY_RANGES:
        d = datetime.date(y1, m1, d1)
        end = datetime.date(y2, m2, d2)
        while d <= end:
            s.add(d)
            d += datetime.timedelta(days=1)
    return frozenset(s)


_CN_FUT_HOLIDAYS = _expand_holidays()


def annualized_t_trading(exercise_date, now=None):
    """交易日口径的年化剩余时间：(剩余交易日 / 250)。已过期/非法返回 0.0。

    交易日 = 周一~周五 且不在休市日表内；日盘 15:00 收盘前含当日、收盘后从次日起算；
    行权日当天计入（当日盘中仍有该期权的交易时段）。
    对齐网站口径的校准样例：2026-11-02(一)18:00 看 2026-11-11 到期 -> 7 个交易日 -> T=0.028。
    """
    if exercise_date is None:
        return 0.0
    if now is None:
        now = datetime.datetime.now()
    if isinstance(exercise_date, str):
        for fmt in ("%Y-%m-%d", "%Y-%m-%d %H:%M:%S"):
            try:
                exercise_date = datetime.datetime.strptime(exercise_date, fmt)
                break
            except ValueError:
                continue
        else:
            return 0.0
    if isinstance(exercise_date, datetime.datetime):
        end_d = exercise_date.date()
    else:
        end_d = exercise_date
    if end_d < now.date():
        return 0.0
    d = now.date()
    if now.time() >= datetime.time(15, 0):
        d += datetime.timedelta(days=1)
    n = 0
    one = datetime.timedelta(days=1)
    while d <= end_d:
        if d.weekday() < 5 and d not in _CN_FUT_HOLIDAYS:
            n += 1
        d += one
    return n / _TRADING_DAYS_PER_YEAR


def compute_greeks(S, K, r, v, t, option_class, d1=None):
    """计算单个 (S,K) 点的 BS 希腊值。任一必要量为 None 或 t<=0 时返回 None。"""
    if S is None or K is None or v is None or t is None or t <= 0:
        return None
    try:
        core = _bs_core(S, K, r, v, t, option_class)
        if core is None:
            return None
        return {
            "delta": core["delta"], "gamma": core["gamma"], "theta": core["theta"],
            "vega": core["vega"], "rho": core["rho"],
        }
    except Exception:
        return None


def compute_impv(S, opt_price, K, r, t, option_class, init_v=0.3):
    """由期权市场价反解隐含波动率（纯 Python 二分，无需 tafunc/pandas）。
    需要 S 与期权价均可得；返回年化波动率或 None。"""
    if S is None or opt_price is None or t is None or t <= 0 or S <= 0 or opt_price < 0 or K is None:
        return None
    try:
        cls = "CALL" if str(option_class).upper().startswith("C") else "PUT"
        lo, hi = 1e-4, 5.0
        best = hi
        for _ in range(60):
            mid = 0.5 * (lo + hi)
            p = _bs_core(S, K, r, mid, t, cls)
            if p is None:
                return None
            if p["price"] > float(opt_price):
                hi = mid
            else:
                lo = mid
            best = mid
            if abs(p["price"] - float(opt_price)) < 1e-5:
                break
        return best
    except Exception:
        return None


def const_maturity_iv(points, target_days=30.0, mode="linear", min_dte=None):
    """[2026-11-10] 固定期限平值隐波: 把同一天多个到期月的 ATM IV 插值到固定剩余天数。

    points: [(dte_days, iv), ...]，dte_days=该合约距行权日的剩余自然日(>0)，iv 为小数。
    mode: 'linear'    -> 隐波本身按剩余天数线性插值（与竞品数值更接近，默认）
          'variance'  -> VIX 式总方差 sigma^2*T 线性插值后按目标期限开方
    min_dte: [2026-11-12] 可选, 剔除剩余自然日 < min_dte 的临到期档。期权 t→0 时
             「期权价微动 / BS 反解」会把 IV 放大到 60%~90% 的失真值；若该档与远月档
             一起进插值, 权重可达 50%, 整条 30d 序列被污染(实测 CZCE.PX 影子表
             23 次单日跳变>8点、峰值 43.5 点)。默认 None = 旧行为逐字不变；
             生产 30d 口径一律走 const30_iv()。过滤后无有效档返回 None(不写伪值)。
    只有 1 个到期月 / 无法夹住目标期限时退化为"最接近目标期限"的那一个（绝不外推）。

    用途: 竞品「平值隐波(1个月滚动窗口)」是约 30 天固定期限，而"最临到期前月"的
    剩余天数会在 30→0 天之间周期性变化，临到期几天的近月 IV 被压低且与历史不同期限，
    导致 IVP 在换月相位上系统性偏差。实时扫描与历史回填必须共用本函数才有可比性。
    """
    pts = []
    for item in points or []:
        try:
            d, v = float(item[0]), float(item[1])
        except (TypeError, ValueError, IndexError):
            continue
        if d > 0 and v > 0 and math.isfinite(d) and math.isfinite(v):
            if min_dte is not None and d < float(min_dte):
                continue                       # 临到期失真档, 不参与插值
            pts.append((d, v))
    if not pts:
        return None
    pts.sort(key=lambda x: x[0])
    if len(pts) == 1:
        return pts[0][1]
    # 同一期限多条(异常数据)取均值, 保持期限唯一
    merged = []
    for d, v in pts:
        if merged and abs(merged[-1][0] - d) < 1e-9:
            merged[-1] = (d, (merged[-1][1] + v) / 2.0)
        else:
            merged.append((d, v))
    pts = merged
    below = [p for p in pts if p[0] <= target_days]
    above = [p for p in pts if p[0] > target_days]
    if not below:
        return pts[0][1]
    if not above:
        return pts[-1][1]
    d1, v1 = below[-1]
    d2, v2 = above[0]
    if d2 <= d1:
        return v1
    w = (target_days - d1) / (d2 - d1)
    if str(mode).lower().startswith("var"):
        var1, var2 = v1 * v1 * d1 / 365.0, v2 * v2 * d2 / 365.0
        var_t = var1 + w * (var2 - var1)
        return math.sqrt(max(var_t, 0.0) / (target_days / 365.0))
    return v1 + w * (v2 - v1)


def const30_iv(points):
    """[2026-11-12] 30 天固定期限平值隐波的【唯一生产口径】。

    历史回填与实时现值都只准调本函数: 统一 target_days / mode / min_dte，
    并剔除临到期失真档；无有效档返回 None, 由调用方跳过当日(绝不写伪值)。
    ⚠️ 不要在本函数之外另写一组 (30.0, 'linear') 参数 —— 分子分母必须同一把尺子。
    """
    return const_maturity_iv(points, CONST30_TARGET_DAYS, CONST30_MODE,
                             min_dte=CONST30_MIN_DTE)


def const30_series_quality(series, max_step=None):
    """[2026-11-12] 30d 日序列质量校验: [(day, iv), ...](按日升序) -> (clean, bad)。

    识别【孤立尖峰】: 某日相对前一日跳变 > max_step(默认 8 个隐波点)，且次日又
    跳回(或已是末日) —— 典型形态是临到期失真/坏 tick 冲高一天再回落。真实台阶
    (跳上去后不回落)不会被误删。诊断样本: 玻璃 1 次、铁矿 0 次、CZCE.PX 23 次
    且峰值 43.5 点, 该阈值只筛数据异常。末日尖峰危害最大(正是分位数的尾部)，
    必须剔除。清洗仅用于影子表回填, 线上 legacy 主表不受影响。
    bad 元素为 (day, value, reason), 供脚本打印证据。
    """
    lim = float(max_step if max_step is not None else CONST30_MAX_STEP)
    vals, bad = [], []
    for item in series or []:
        try:
            day, v = item[0], float(item[1])
        except (TypeError, ValueError, IndexError):
            bad.append((item, None, 'nan'))
            continue
        if not math.isfinite(v) or v <= 0:
            bad.append((day, v, 'nonpos'))
            continue
        vals.append((day, v))
    clean = []
    n = len(vals)
    for i, (day, v) in enumerate(vals):
        dp = abs(v - vals[i - 1][1]) if i > 0 else 0.0
        dn = abs(vals[i + 1][1] - v) if i + 1 < n else 0.0
        spike = (i > 0 and dp > lim and (i + 1 >= n or dn > lim))
        if spike:
            bad.append((day, v, 'spike:%+.4f' % (v - vals[i - 1][1])))
        else:
            clean.append((day, v))
    return clean, bad


def compute_chain_greeks(S, strikes, r=RISK_FREE_RATE, v=DEFAULT_VOL, t=None,
                         exercise_date=None, opt_prices=None):
    """批量计算期权链每个行权价的希腊值 + 隐含波动率。

    参数：
      S           标的最新价（None 则全部返回 None，UI 显示 "—"）
      strikes     列表，元素为 dict: {"strike", "option_class", "symbol"(可选)}
      r, v        无风险利率 / 默认波动率
      t           年化剩余时间（优先）；否则由 exercise_date 推算
      exercise_date 行权日字符串（用于推算 t）
      opt_prices  可选，dict: symbol -> 期权最新价，用于计算隐含波动率
    返回：dict: strike -> {"delta","gamma","theta","vega","rho","impv"}
    """
    if t is None:
        t = annualized_t_trading(exercise_date)   # 2026-11-02: 交易日口径(与 IV 反解一致)
    result = {}
    for st in strikes:
        k = st.get("strike")
        cls = st.get("option_class")
        g = compute_greeks(S, k, r, v, t, cls) if S is not None else None
        impv = None
        sym = st.get("symbol")
        if opt_prices and sym and opt_prices.get(sym) is not None:
            impv = compute_impv(S, opt_prices.get(sym), k, r, t, cls)
        entry = g if g is not None else {kk: None for kk in ("delta", "gamma", "theta", "vega", "rho")}
        entry["impv"] = impv
        result[k] = entry
    return result


def _cls(option_class):
    return "CALL" if str(option_class).upper().startswith("C") else "PUT"


def compute_bs_value(S, K, r, v, t, option_class):
    """Black-Scholes 理论价。任一必要量为 None 或 t<=0 时返回 None。"""
    if S is None or K is None or v is None or t is None or t <= 0:
        return None
    try:
        core = _bs_core(S, K, r, v, t, option_class)
        return core["price"] if core else None
    except Exception:
        return None


def compute_intrinsic_value(S, K, option_class):
    """内在价值: CALL=max(S-K,0), PUT=max(K-S,0)。"""
    if S is None or K is None:
        return None
    S = float(S); K = float(K)
    return max(S - K, 0.0) if str(option_class).upper().startswith("C") else max(K - S, 0.0)


def compute_time_value(opt_price, intrinsic):
    """时间价值 = max(期权价 - 内在价值, 0)。"""
    if opt_price is None or intrinsic is None:
        return None
    return max(float(opt_price) - float(intrinsic), 0.0)


def compute_leverage(S, opt_price):
    """杠杆率 = 标的价格 / 期权价格。"""
    if S is None or opt_price is None or opt_price == 0:
        return None
    try:
        return float(S) / float(opt_price)
    except Exception:
        return None


def compute_real_leverage(leverage, delta):
    """真实杠杆率 = 杠杆率 × Delta。"""
    if leverage is None or delta is None:
        return None
    try:
        return float(leverage) * float(delta)
    except Exception:
        return None


def compute_premium_rate(S, opt_price, K, option_class):
    """溢价率（对齐文华 WH6 / 期货终端“溢价率”列口径：权利金占标的价格的百分比）。

    溢价率 = 期权价格 / 标的现价 × 100%   （认购/认沽通用，方向无关）

    说明（根因）：旧实现用“折溢价率/打和溢价率”口径
    (CALL:(K+opt)/S-1, PUT:1-(K-opt)/S)，对实值期权会趋近于 0
    （标的已处于打和点附近），与 WH6 显示的“权利金/标的”不一致。
    实测 bu2609 P5000：旧公式≈0.01%，WH6≈7.01% = opt/S，故统一改为 opt/S。
    K 入参保留以兼容调用方，计算已不再依赖 K。
    """
    if S is None or opt_price is None or S == 0:
        return None
    try:
        S = float(S); opt_price = float(opt_price)
        return opt_price / S * 100.0
    except Exception:
        return None


def compute_trend_degree(last, open_price, high, low):
    """文华趋势度 = (最新价 - 开盘价) / (最高价 - 最低价)。
    范围 [-1, 1]：越接近 ±1 趋势越强，接近 0 越弱。缺失任一价格返回 None。
    """
    if last is None or open_price is None or high is None or low is None:
        return None
    try:
        last = float(last); open_price = float(open_price)
        high = float(high); low = float(low)
        rng = high - low
        if rng == 0:
            return 0.0
        return (last - open_price) / rng
    except Exception:
        return None


def compute_historical_volatility(closes, window=20):
    """由收盘价序列计算年化历史波动率（对数收益率标准差）。
    closes: 时间序列，从旧到新。window 默认 20 日。
    返回小数形式波动率（如 0.2588 表示 25.88%），数据不足返回 None。
    """
    if closes is None or len(closes) < window + 1:
        return None
    try:
        vals = [float(c) for c in closes[-(window + 1):]]
        if any(v <= 0 for v in vals):
            return None
        import math
        returns = [math.log(vals[i] / vals[i - 1]) for i in range(1, len(vals))]
        n = len(returns)
        if n < 2:
            return None
        mean = sum(returns) / n
        var = sum((r - mean) ** 2 for r in returns) / (n - 1)
        if var <= 0:
            return None
        return math.sqrt(var * 252.0)  # 252 个交易日年化
    except Exception:
        return None


def compute_volume_ratio(today_volume, past_volumes):
    """量比 = 今日成交量 / 过去N日平均成交量。返回倍数，无历史数据返回 None。
    文华口径：今日每分钟均量 / 前5日每分钟均量，因交易时长固定，等价于
    今日成交量 / 前5日平均日成交量。
    """
    if today_volume is None or not past_volumes:
        return None
    try:
        avg = sum(float(v) for v in past_volumes) / len(past_volumes)
        if avg == 0:
            return None
        return float(today_volume) / avg
    except Exception:
        return None


def compute_moneyness_value(S, K, option_class):
    """虚实值(带符号金额): CALL = S-K, PUT = K-S。正=实值, 负=虚值, 0=平值。"""
    if S is None or K is None:
        return None
    try:
        S = float(S); K = float(K)
        if str(option_class).upper().startswith("C"):
            return S - K
        return K - S
    except Exception:
        return None


def compute_vix_estimate(chain, live):
    """简化版 VIX 估算：取平值(最接近标价的行权价)处 CALL/PUT 的隐含波动率均值 ×100。
    天勤无官方 VIX 字段，此为估算值，仅作参考。无足够数据返回 None。"""
    if not chain or not live:
        return None
    meta = live.get("__underlying__", {})
    S = meta.get("last")
    if S is None:
        return None
    best, best_d = None, None
    for st in chain.get("strikes", []):
        k = st.get("strike")
        if k is None:
            continue
        d = abs(float(k) - float(S))
        if best_d is None or d < best_d:
            best_d, best = d, st
    if not best:
        return None
    ivs = []
    for side in ("call", "put"):
        entry = best.get(side)
        if entry and entry.get("symbol"):
            gd = live.get(entry["symbol"])
            if gd and gd.get("impv") is not None:
                ivs.append(float(gd["impv"]))
    if not ivs:
        return None
    return (sum(ivs) / len(ivs)) * 100.0
