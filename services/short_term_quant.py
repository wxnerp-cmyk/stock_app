# -*- coding: utf-8 -*-
"""
短线量化模块

实现两张表:
1. 短线行情识别量化条件（大周期/小周期/MACD/量价/支撑阻力/ATR）
2. 短线入场点量化选择（突破/回调/动量/开盘区间）

数据:
- 日线（86400）判断大周期方向 MA20
- 30 分钟（1800）判断小周期趋势、MACD 金叉
- 5 分钟（300）判断量价、支撑阻力、ATR、动量、开盘区间
"""
import time
import html
import math
import json
import base64
import threading
import traceback
from datetime import datetime
from typing import Dict, List, Optional, Any

import pandas as pd
import numpy as np
from flask import request, jsonify, make_response
from services import futures_db

try:
    from services.opt_special_pages import _OPT_SPECIAL_STYLE, _MINI_SCRIPT
except Exception:
    _OPT_SPECIAL_STYLE = ''
    _MINI_SCRIPT = ''

_SLOTS = None
_DEFAULT_KEY = None
_GET_SLOT = None  # 请求感知的账号解析器（来自 main.py 的 _resolve_slot）


def _get_slot():
    """解析当前请求应选用的账户 Slot（优先网关注入的选中账号，回落默认）。"""
    if _GET_SLOT is not None:
        try:
            s = _GET_SLOT()
            if s is not None:
                return s
        except Exception:
            pass
    if _SLOTS and _DEFAULT_KEY:
        return _SLOTS.get(_DEFAULT_KEY)
    return None


# ==================== 工具函数 ====================

def _safe_float(v, default=None):
    try:
        if v is None:
            return default
        v = float(v)
        if math.isnan(v) or math.isinf(v):
            return default
        return v
    except Exception:
        return default


def _safe_int(v, default=0):
    try:
        if v is None:
            return default
        v = int(float(v))
        if math.isnan(v) or math.isinf(v):
            return default
        return v
    except Exception:
        return default


def _quote_change(q):
    """涨跌额/涨跌幅: 基准=昨结算 pre_settlement(国内期货惯例, 与期货监控同口径)。

    [2026-11-09 修复] 多重回落, 避免涨幅恒为 None:
    ① 昨结算/昨收齐全 -> 自算(最准); ② 主连 quote 常缺昨结算 -> 复用系统已按昨结算
    算好的 pct_change/change_pct(market_data._calc_pct_change, 期货监控同源) + change;
    ③ 仍取不到 -> 返回 (None, None), 由 _compute_row 用日K最后两根收盘兜底。
    """
    last = _safe_float(q.get("last_price"))
    if last is None or last <= 0:
        return None, None
    pre = _safe_float(q.get("pre_settlement")) or _safe_float(q.get("pre_close"))
    if pre and pre > 0:
        chg = last - pre
        return round(chg, 2), round(chg / pre * 100, 2)
    pct = _safe_float(q.get("pct_change"))
    if pct is None:
        pct = _safe_float(q.get("change_pct"))
    if pct is not None:
        chg = _safe_float(q.get("change"))
        if chg is None:
            chg = last * pct / 100.0          # 仅用于展示点数, 反推
        return round(chg, 2), round(pct, 2)
    return None, None


def _norm_contract_code(code):
    """郑商所 3 位年月码(CJ701=2027-01) -> 4 位(CJ2701), 与期货监控 fkNormContractCode 同口径。
    仅归一化展示文本; 订阅/复制仍用官方 3 位原码。"""
    import re
    s = str(code or "")
    if re.match(r"^[A-Za-z]+\d{4}$", s):
        return s
    m = re.match(r"^([A-Za-z]+)(\d)(\d{2})$", s)
    if not m:
        return s
    y0 = datetime.now().year
    y = y0 // 10 * 10 + int(m.group(2))
    if y < y0 - 1:                       # 跨十年: 2031 年遇 x1 -> 2031
        y += 10
    return "%s%02d%s" % (m.group(1), y % 100, m.group(3))


_CONTRACT_MAP = {}          # 'EX.PC'(大写) -> 临期期权标的期货短码(4位年月)
_CONTRACT_MAP_TS = 0.0
_EXPIRY_MAP = {}            # 'EX.PC'(大写) -> t_futures_expiry 最近未到期真实合约码(4位年月)
_EXPIRY_MAP_TS = 0.0
_CONTRACT_MAP_TTL = 3600.0
# [2026-11-19] 'EX.PC'(大写) -> 主连 quote 自带的当前【主力合约】短码(4位年月)。
# 数据源: 天勤主连(KQ.m@EX.pc) quote.underlying_symbol, 随快照线程每轮刷新(主连换月自动跟进)。
# 例: SHFE.br -> br2701 / CZCE.SH -> SH2701。比"最近行权日期权标的"更贴近真主力。
_MAIN_UNDERLYING_MAP = {}


def _refresh_main_underlying(qmap):
    """从快照 quote 缓存里提取主连的 underlying_symbol -> 主力合约短码, 刷新全局映射。
    只处理 KQ.m@ 主连; 非主连或无字段跳过。随快照线程每轮调用, 零额外订阅/DB。"""
    if not qmap:
        return
    for sym, q in qmap.items():
        if not str(sym).startswith("KQ.m@"):
            continue
        us = (q or {}).get("underlying_symbol") or ""
        if not us or "." not in us:
            continue
        short = _norm_contract_code(us.split(".", 1)[1])   # SHFE.br2701 -> br2701; CZCE.SH701 -> SH2701
        if not short:
            continue
        key = str(sym).split("@", 1)[1].upper()            # KQ.m@SHFE.br -> SHFE.BR
        if key and "." in key:
            _MAIN_UNDERLYING_MAP[key] = short


def _sync_main_underlying_now():
    """请求路径同步刷新主连真主力映射(不依赖后台快照线程的时序)。

    后台 _snap_loop 也会刷 _MAIN_UNDERLYING_MAP, 但进程刚启动/行情未就绪时其
    qmap 为空, 映射填不上, 页面打开就会显示旧码(如 br2612)。这里在渲染列表时
    直接用当前 slot 的行情缓存再刷一次, 保证首屏即最新主力码。"""
    # 不挑账户: 快照线程 ensure_subscribed 的主连可能落在默认账户, 而页面访问用的是
    # 网关注入的另一个账户。遍历所有 slot, 谁的主连行情缓存里有 underlying_symbol 就用谁,
    # 保证只要进程内任一账户订阅了主连, 首屏即为最新主力码。
    try:
        slots = []
        cur = _get_slot()
        if cur is not None:
            slots.append(cur)
        if _SLOTS:
            for s in _SLOTS.values():
                if s is not None and s not in slots:
                    slots.append(s)
        for slot in slots:
            try:
                qmap = {}
                for q in slot.get_quotes():
                    if isinstance(q, dict) and q.get("symbol") and str(q["symbol"]).startswith("KQ.m@"):
                        qmap[q["symbol"]] = q
                _refresh_main_underlying(qmap)
            except Exception:
                continue
    except Exception:
        pass


def _option_short_map():
    """与期货监控合约列 sub 同源: t_option_expiry 临期期权标的短码, 郑商所统一补 4 位。
    一次 GROUP BY + 1h 内存缓存; 源失败时保留旧缓存, 下一小时重试。"""
    global _CONTRACT_MAP, _CONTRACT_MAP_TS
    if _CONTRACT_MAP_TS and time.time() - _CONTRACT_MAP_TS < _CONTRACT_MAP_TTL:
        return _CONTRACT_MAP
    try:
        raw = futures_db.get_option_expiry_days_map() or {}
    except Exception:
        return _CONTRACT_MAP
    out = {}
    for pre, info in raw.items():
        if isinstance(info, dict) and info.get("u"):
            out[str(pre).upper()] = _norm_contract_code(info["u"])
    _CONTRACT_MAP, _CONTRACT_MAP_TS = out, time.time()
    return out


def _expiry_near_month_map():
    """[2026-11-10] 无上市期权品种的合约码回落: t_futures_expiry 里"库中存在"的最近未到期真实合约。
    例: DCE.rr 粳米 / DCE.fb 纤板 在 t_option_expiry 无任何记录, 但期货合约 rr2608~rr2710 齐全;
    以前回落到品种字母(rr/fb), 现按该表取最近到期月 -> rr2611/fb2611。
    用真实合约而非前端按日期猜月份, 避免显示不存在的月份码; 郑商所 contract_month 已是 4 位年月。
    一次全表(未到期约 800 行)+ 1h 缓存, 页面路径零 DB。"""
    global _EXPIRY_MAP, _EXPIRY_MAP_TS
    if _EXPIRY_MAP_TS and time.time() - _EXPIRY_MAP_TS < _CONTRACT_MAP_TTL:
        return _EXPIRY_MAP
    try:
        conn = futures_db.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT exchange, product_code, contract_month FROM t_futures_expiry "
                    "WHERE expire_date >= CURDATE() "
                    "ORDER BY exchange, product_code, expire_date")
                rows = cur.fetchall() or []
        finally:
            conn.close()
    except Exception:
        return _EXPIRY_MAP
    out = {}
    for ex, pc, cm in rows:
        if not pc or not cm:
            continue
        key = ("%s.%s" % (ex, pc)).upper()
        if key not in out:                       # 已按到期日升序: 首行即最近未到期合约
            out[key] = _norm_contract_code("%s%s" % (pc, cm))
    _EXPIRY_MAP, _EXPIRY_MAP_TS = out, time.time()
    return _EXPIRY_MAP


def _contract_short_map():
    """名字后的"对应码"(按优先级从高到低):
    1) 主连 quote 的 underlying_symbol = 当前真主力合约(2026-11-19 新增, 最准, 随换月自动跟进);
    2) 有上市期权 -> 临期期权标的期货合约码;
    3) 无上市期权 -> t_futures_expiry 最近未到期真实合约码。
    旧实现只用 2/3, 会在主力换月后停在临期月份(如 br 主力 br2701 却显示 br2612)。"""
    merged = dict(_expiry_near_month_map())
    merged.update(_option_short_map())
    merged.update(_MAIN_UNDERLYING_MAP)   # 主连真主力最高优先
    return merged


# 单笔可承受亏损占权益比例（风险预算），用于反推仓位
RISK_PER_TRADE = 0.01


def _risk_position_pct(entry: float, stop: float) -> int:
    """按止损距离与风险预算反推仓位百分比（取整到 5%，区间 5%~100%）。"""
    entry = _safe_float(entry)
    stop = _safe_float(stop)
    if not entry or entry <= 0 or not stop:
        return 50
    stop_pct = abs(entry - stop) / entry
    if stop_pct <= 0:
        return 100
    pct = RISK_PER_TRADE / stop_pct
    return max(5, min(100, int(round(pct * 100 / 5) * 5)))


def _fix_stop(direction: str, entry: float, raw_stop: float) -> float:
    """确保止损在入场价正确一侧：多头止损在 entry 下方，空头在上方。
    突破信号的 '突破位±1ATR' 在 entry 略低于/高于突破位时可能落到错误一侧，这里兜底修正。"""
    entry = _safe_float(entry)
    raw = _safe_float(raw_stop)
    pad = (abs(entry) * 0.002) if entry else 1.0
    if direction == "bull":
        if raw is None or raw >= entry:
            return entry - pad
        return raw
    else:
        if raw is None or raw <= entry:
            return entry + pad
        return raw


def _current_price_from_quote(quote):
    """从天勤 quote 对象取最新价，依次尝试 last_price、close、pre_close。"""
    if quote is None:
        return None
    for attr in ("last_price", "close"):
        try:
            v = getattr(quote, attr, None)
            v = _safe_float(v)
            if v:
                return v
        except Exception:
            pass
    try:
        v = getattr(quote, "pre_close", None)
        return _safe_float(v)
    except Exception:
        return None


# ==================== 技术指标 ====================

def _ema(s: pd.Series, n: int) -> pd.Series:
    """指数移动平均，兼容长度不足 n。"""
    return s.ewm(span=n, adjust=False, min_periods=1).mean()


def _macd(s: pd.Series, fast=12, slow=26, signal=9):
    """返回 DIF, DEA, MACD_HIST。"""
    dif = _ema(s, fast) - _ema(s, slow)
    dea = _ema(dif, signal)
    hist = (dif - dea) * 2.0
    return dif, dea, hist


def _atr(df: pd.DataFrame, n=14) -> pd.Series:
    """平均真实波幅。"""
    high = df["high"]
    low = df["low"]
    prev_close = df["close"].shift(1)
    tr1 = high - low
    tr2 = (high - prev_close).abs()
    tr3 = (low - prev_close).abs()
    tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    return tr.rolling(window=n, min_periods=1).mean()


def _ma(series: pd.Series, n: int) -> pd.Series:
    return series.rolling(window=n, min_periods=1).mean()


# ==================== 行情识别条件 ====================

def _condition_major_direction(df_daily: pd.DataFrame):
    """
    大周期方向：日线 MA20 向上/向下。
    需要至少 21 根日线。
    """
    if df_daily is None or df_daily.empty or len(df_daily) < 21:
        return "neutral", "日线数据不足（需>=21根）"
    ma20 = _ma(df_daily["close"], 20)
    if len(ma20) < 3:
        return "neutral", "MA20 尚未稳定"
    prev, cur = ma20.iloc[-2], ma20.iloc[-1]
    if cur > prev:
        return "bull", f"日线MA20向上 ({cur:.2f} > {prev:.2f})"
    if cur < prev:
        return "bear", f"日线MA20向下 ({cur:.2f} < {prev:.2f})"
    return "neutral", "日线MA20走平"


def _condition_minor_trend(df_30m: pd.DataFrame):
    """
    小周期趋势：30 分钟 MA5>MA10>MA20 多头 / MA5<MA10<MA20 空头。
    """
    if df_30m is None or df_30m.empty or len(df_30m) < 20:
        return "neutral", "30分钟数据不足（需>=20根）"
    close = df_30m["close"]
    ma5 = _ma(close, 5).iloc[-1]
    ma10 = _ma(close, 10).iloc[-1]
    ma20 = _ma(close, 20).iloc[-1]
    if ma5 > ma10 > ma20:
        return "bull", f"MA5({ma5:.2f})>MA10({ma10:.2f})>MA20({ma20:.2f})"
    if ma5 < ma10 < ma20:
        return "bear", f"MA5({ma5:.2f})<MA10({ma10:.2f})<MA20({ma20:.2f})"
    return "neutral", f"均线排列杂乱（MA5={ma5:.2f}, MA10={ma10:.2f}, MA20={ma20:.2f})"


def _condition_macd_cross(df_30m: pd.DataFrame):
    """
    30 分钟 MACD 金叉/死叉。
    金叉：DIF 上穿 DEA；死叉：DIF 下穿 DEA。
    """
    if df_30m is None or df_30m.empty or len(df_30m) < 35:
        return "neutral", "30分钟数据不足（MACD需>=35根）"
    dif, dea, _ = _macd(df_30m["close"])
    if len(dif) < 3:
        return "neutral", "MACD 尚未稳定"
    prev_dif, cur_dif = dif.iloc[-2], dif.iloc[-1]
    prev_dea, cur_dea = dea.iloc[-2], dea.iloc[-1]
    if prev_dif <= prev_dea and cur_dif > cur_dea:
        return "bull", f"DIF({cur_dif:.3f})上穿DEA({cur_dea:.3f})"
    if prev_dif >= prev_dea and cur_dif < cur_dea:
        return "bear", f"DIF({cur_dif:.3f})下穿DEA({cur_dea:.3f})"
    return "neutral", f"DIF({cur_dif:.3f})与DEA({cur_dea:.3f})未交叉"


def _condition_volume_price(df_30m: pd.DataFrame):
    """
    量价配合：
    多头：上涨趋势中，上涨 K 线平均成交量 > 回调 K 线平均成交量 * 1.2
    空头：下跌趋势中，下跌 K 线平均成交量 > 反弹 K 线平均成交量 * 1.2
    取最近 12 根 30 分钟 K 线。
    """
    if df_30m is None or df_30m.empty or len(df_30m) < 12:
        return "neutral", "30分钟数据不足（需>=12根）"
    recent = df_30m.tail(12).copy()
    recent["delta"] = recent["close"].diff()
    up_vol = recent.loc[recent["delta"] > 0, "volume"].mean()
    down_vol = recent.loc[recent["delta"] < 0, "volume"].mean()
    up_vol = _safe_float(up_vol, 0) or 0
    down_vol = _safe_float(down_vol, 0) or 0
    price_trend = recent["close"].iloc[-1] - recent["close"].iloc[0]

    if price_trend > 0:
        if up_vol > down_vol * 1.2 and up_vol > 0:
            return "bull", f"上涨放量({up_vol:.0f})>回调缩量({down_vol:.0f})"
        return "neutral", f"上涨趋势但量能未配合（涨量={up_vol:.0f}, 跌量={down_vol:.0f})"
    else:
        if down_vol > up_vol * 1.2 and down_vol > 0:
            return "bear", f"下跌放量({down_vol:.0f})>反弹缩量({up_vol:.0f})"
        return "neutral", f"下跌趋势但量能未配合（跌量={down_vol:.0f}, 涨量={up_vol:.0f})"


def _condition_support_resistance(df_5m: pd.DataFrame, current_price: float, direction_hint: str):
    """
    5 分钟支撑/阻力：价格回踩关键支撑位（多头）/反弹关键阻力位（空头）。
    用最近 20 根 5 分钟 K 线的高低点形成区间。
    """
    if df_5m is None or df_5m.empty or len(df_5m) < 20 or current_price is None:
        return "neutral", "5分钟数据不足或无最新价"
    recent = df_5m.tail(20)
    high = recent["high"].max()
    low = recent["low"].min()
    rng = high - low
    if rng <= 0:
        return "neutral", "5分钟高低点区间无效"
    if direction_hint == "bull":
        # 回踩支撑位：价格接近近期低点
        dist = (current_price - low) / rng
        if dist < 0.15:
            return "bull", f"价格{current_price:.2f}接近支撑位{low:.2f}（区间{dist:.1%}）"
        return "neutral", f"未明显回踩支撑（距支撑位{(current_price-low)/rng:.1%}）"
    elif direction_hint == "bear":
        dist = (high - current_price) / rng
        if dist < 0.15:
            return "bear", f"价格{current_price:.2f}接近阻力位{high:.2f}（区间{dist:.1%}）"
        return "neutral", f"未明显反弹阻力（距阻力位{(high-current_price)/rng:.1%}）"
    return "neutral", "方向不明，不判断支撑阻力"


def _condition_atr_filter(df_5m: pd.DataFrame, df_daily: pd.DataFrame):
    """
    ATR 过滤：5 分钟 ATR(14) > 日线 ATR(14) * 0.3。
    """
    if df_5m is None or df_daily is None or len(df_5m) < 14 or len(df_daily) < 14:
        return "neutral", "数据不足（需>=14根）"
    atr5 = _atr(df_5m, 14).iloc[-1]
    atr_d = _atr(df_daily, 14).iloc[-1]
    if atr_d <= 0:
        return "neutral", "日线ATR无效"
    ratio = atr5 / atr_d
    # ATR 只表征波动强度，不指示方向；改为 neutral，避免系统性给多头灌票
    if ratio > 0.3:
        return "neutral", f"波动充足（5分ATR/日线ATR={ratio:.2f}>0.30），可参与"
    return "neutral", f"5分钟ATR/日线ATR={ratio:.2f}（<=0.30，波动不足，观望）"


# ==================== 入场信号 ====================

def _signal_breakout(symbol: str, df_30m: pd.DataFrame, current_price: float, direction: str, atr5: float):
    """
    突破入场：30 分钟级别突破前高/前低，回踩确认。
    仓位 100%，止损 突破位 ± 1 ATR。
    """
    if df_30m is None or len(df_30m) < 5 or current_price is None:
        return None
    recent = df_30m.tail(20)
    prev_high = recent["high"].max()
    prev_low = recent["low"].min()
    atr_val = atr5 if atr5 and atr5 > 0 else (prev_high - prev_low) * 0.02

    sig = None
    if direction == "bull" and current_price > prev_high * 0.998:
        # 回踩确认：突破后回撤不超过 0.5%
        stop = _fix_stop("bull", current_price, prev_high - atr_val)
        sig = {
            "type": "突破入场",
            "direction": "bull",
            "triggered": True,
            "position_ratio": f"{_risk_position_pct(current_price, stop)}%",
            "entry_price": current_price,
            "stop_loss": round(stop, 2),
            "stop_desc": f"突破位{prev_high:.2f}下方1个ATR({atr_val:.2f})",
            "reason": f"30分钟突破前高{prev_high:.2f}，回踩确认",
        }
    elif direction == "bear" and current_price < prev_low * 1.002:
        stop = _fix_stop("bear", current_price, prev_low + atr_val)
        sig = {
            "type": "突破入场",
            "direction": "bear",
            "triggered": True,
            "position_ratio": f"{_risk_position_pct(current_price, stop)}%",
            "entry_price": current_price,
            "stop_loss": round(stop, 2),
            "stop_desc": f"突破位{prev_low:.2f}上方1个ATR({atr_val:.2f})",
            "reason": f"30分钟突破前低{prev_low:.2f}，回踩确认",
        }
    return sig


def _signal_pullback(symbol: str, df_30m: pd.DataFrame, current_price: float, direction: str):
    """
    回调入场：趋势中回调至 MA10 或 38.2% 回撤，止跌信号。
    仓位 70%，止损 回调低点/高点。
    """
    if df_30m is None or len(df_30m) < 12 or current_price is None:
        return None
    recent = df_30m.tail(20)
    close = recent["close"]
    ma10 = _ma(close, 10).iloc[-1]
    high = recent["high"].max()
    low = recent["low"].min()
    rng = high - low

    # 38.2% 回撤位
    fib382 = high - rng * 0.382 if direction == "bull" else low + rng * 0.382

    sig = None
    if direction == "bull":
        # 价格接近 MA10 或 38.2% 位；止跌：当前收阳或下影线
        near_ma10 = abs(current_price - ma10) / current_price < 0.005
        near_fib = abs(current_price - fib382) / current_price < 0.005
        last_k = recent.iloc[-1]
        bullish_stop = (last_k["close"] > last_k["open"]) or (last_k["low"] < ma10 and last_k["close"] > last_k["open"])
        if (near_ma10 or near_fib) and bullish_stop:
            stop = _fix_stop("bull", current_price, recent["low"].min())
            sig = {
                "type": "回调入场",
                "direction": "bull",
                "triggered": True,
                "position_ratio": f"{_risk_position_pct(current_price, stop)}%",
                "entry_price": current_price,
                "stop_loss": round(stop, 2),
                "stop_desc": f"回调低点{stop:.2f}",
                "reason": f"多头趋势回调至MA10({ma10:.2f})/38.2%({fib382:.2f})并现止跌阳线",
            }
    else:
        near_ma10 = abs(current_price - ma10) / current_price < 0.005
        near_fib = abs(current_price - fib382) / current_price < 0.005
        last_k = recent.iloc[-1]
        bearish_stop = (last_k["close"] < last_k["open"]) or (last_k["high"] > ma10 and last_k["close"] < last_k["open"])
        if (near_ma10 or near_fib) and bearish_stop:
            stop = _fix_stop("bear", current_price, recent["high"].max())
            sig = {
                "type": "回调入场",
                "direction": "bear",
                "triggered": True,
                "position_ratio": f"{_risk_position_pct(current_price, stop)}%",
                "entry_price": current_price,
                "stop_loss": round(stop, 2),
                "stop_desc": f"回调高点{stop:.2f}",
                "reason": f"空头趋势回调至MA10({ma10:.2f})/38.2%({fib382:.2f})并现止跌阴线",
            }
    return sig


def _signal_momentum(symbol: str, df_5m: pd.DataFrame, current_price: float, direction: str):
    """
    动量入场：5 分钟 MACD 金叉/死叉 + 放量。
    仓位 50%，止损 前低/前高。
    """
    if df_5m is None or len(df_5m) < 20 or current_price is None:
        return None
    close = df_5m["close"]
    volume = df_5m["volume"]
    dif, dea, hist = _macd(close)
    if len(dif) < 3:
        return None
    prev_dif, cur_dif = dif.iloc[-2], dif.iloc[-1]
    prev_dea, cur_dea = dea.iloc[-2], dea.iloc[-1]

    # 放量：最近一根成交量 > 前 5 根均量 * 1.2
    vol_ma5 = volume.rolling(5, min_periods=1).mean().iloc[-2]
    last_vol = volume.iloc[-1]
    expanded = last_vol > vol_ma5 * 1.2 if vol_ma5 and vol_ma5 > 0 else False

    sig = None
    if direction == "bull" and prev_dif <= prev_dea and cur_dif > cur_dea and expanded:
        stop = _fix_stop("bull", current_price, df_5m.tail(10)["low"].min())
        sig = {
            "type": "动量入场",
            "direction": "bull",
            "triggered": True,
            "position_ratio": f"{_risk_position_pct(current_price, stop)}%",
            "entry_price": current_price,
            "stop_loss": round(stop, 2),
            "stop_desc": f"前低{stop:.2f}",
            "reason": "5分钟MACD金叉+放量",
        }
    elif direction == "bear" and prev_dif >= prev_dea and cur_dif < cur_dea and expanded:
        stop = _fix_stop("bear", current_price, df_5m.tail(10)["high"].max())
        sig = {
            "type": "动量入场",
            "direction": "bear",
            "triggered": True,
            "position_ratio": f"{_risk_position_pct(current_price, stop)}%",
            "entry_price": current_price,
            "stop_loss": round(stop, 2),
            "stop_desc": f"前高{stop:.2f}",
            "reason": "5分钟MACD死叉+放量",
        }
    return sig


def _session_start_pos(df_5m: pd.DataFrame) -> int:
    """
    定位当前交易时段起点：5 分钟 K 线正常间隔 300s，
    找最后一个大间隔（>1800s，隔夜/午休/周末）之后的第一根作为时段起点。
    """
    if df_5m is None or len(df_5m) < 8 or not isinstance(df_5m.index, pd.DatetimeIndex):
        return 0
    diffs = df_5m.index.to_series().diff().dt.total_seconds().values
    big = [i for i, d in enumerate(diffs) if d is not None and d > 1800]
    if not big:
        return 0
    return big[-1] + 1  # diff[i] 属于 i-1 与 i 之间，故起点为 i


def _signal_opening_range(symbol: str, df_5m: pd.DataFrame, current_price: float, direction: str):
    """
    开盘区间突破：开盘后 30 分钟（6 根 5 分钟 K 线）形成的高低点区间，随后突破。
    仓位 60%，止损 区间另一侧。
    """
    if df_5m is None or len(df_5m) < 8 or current_price is None:
        return None
    # 取当前交易时段开盘后前 6 根 K 线（30 分钟），锚定时段起点而非窗口头部
    start = _session_start_pos(df_5m)
    opening = df_5m.iloc[start:start + 6]
    if len(opening) < 2:
        return None
    range_high = opening["high"].max()
    range_low = opening["low"].min()
    if range_high <= range_low:
        return None

    sig = None
    if direction == "bull" and current_price > range_high:
        stop = _fix_stop("bull", current_price, range_low)
        sig = {
            "type": "开盘区间突破",
            "direction": "bull",
            "triggered": True,
            "position_ratio": f"{_risk_position_pct(current_price, stop)}%",
            "entry_price": current_price,
            "stop_loss": round(stop, 2),
            "stop_desc": f"开盘区间低点{range_low:.2f}",
            "reason": f"开盘30分钟后突破区间高{range_high:.2f}",
        }
    elif direction == "bear" and current_price < range_low:
        stop = _fix_stop("bear", current_price, range_high)
        sig = {
            "type": "开盘区间突破",
            "direction": "bear",
            "triggered": True,
            "position_ratio": f"{_risk_position_pct(current_price, stop)}%",
            "entry_price": current_price,
            "stop_loss": round(stop, 2),
            "stop_desc": f"开盘区间高点{range_high:.2f}",
            "reason": f"开盘30分钟后突破区间低{range_low:.2f}",
        }
    return sig


# ==================== 主评估入口 ====================

def evaluate_short_term(symbol: str, slot, max_wait: float = 8.0):
    """
    对单个合约执行短线行情识别与入场信号生成。
    返回 dict，包含条件识别、综合方向、入场信号。
    """
    start = time.time()
    result = {
        "ok": True,
        "symbol": symbol,
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "current_price": None,
        "overall": "neutral",
        "overall_label": "无明确方向",
        "score": {"bull": 0, "bear": 0, "neutral": 0},
        "conditions": [],
        "signals": [],
        "elapsed_ms": 0,
        "note": "",
    }

    # [2026-11-04] 命中缓存直接返回(零计算零网络), 避免每次点击 10s 现算并饿死快照线程
    _now = time.time()
    with _DETAIL_CACHE_LOCK:
        _hit = _DETAIL_CACHE.get(symbol)
    if _hit and _now - _hit[0] < _DETAIL_CACHE_TTL:
        return _hit[1]

    if slot is None or slot.status != "online" or slot.client is None:
        result["ok"] = False
        result["error"] = "默认账户行情未就绪"
        return result

    try:
        # 订阅 + 最新价(主连已在监控池订阅, get_quote 读内存极快, 不再阻塞)
        try:
            slot.ensure_subscribed([symbol])
        except Exception:
            pass
        quote = slot.client.get_quote(symbol)
        current_price = _current_price_from_quote(quote)
        result["current_price"] = current_price

        # K 线数据源: 优先本地 K 线仓库(与列表快照同源, 零网络订阅, 不占 GIL);
        # 仓库数据不足(非监控品种/未入库)再回退实时 get_kline。三组周期均本地读 ->
        # 详情页首算从 ~10s 降到亚秒级, 且不再饿死后台列表快照线程。
        from services import scan_store as _ss
        def _load_or_live(per, dur, cnt, win, min_need):
            df = None
            try:
                df = _ss.load_window(symbol, per, win=win)
            except Exception:
                df = None
            if df is None or df.empty or len(df) < min_need:
                try:
                    df = slot.get_kline(symbol, dur, cnt)
                except Exception:
                    df = None
            return df
        # win: 30m 由 5m 源派生(DERIVE_FACTOR=6), 需多读源周期(300 根 5m -> ~50 根 30m, 满足 MACD>=35)
        df_daily = _load_or_live("day", 86400, 30, 30, 21)
        df_30m = _load_or_live("30m", 1800, 40, 300, 35)
        df_5m = _load_or_live("5m", 300, 30, 30, 20)

        # 如果日线数据不足，尝试用主力连续合约
        if (df_daily is None or df_daily.empty or len(df_daily) < 21) and symbol.startswith("KQ.m@"):
            # 已经是连续合约，无能为力
            pass

        # 1) 行情识别
        major_dir, major_detail = _condition_major_direction(df_daily)
        minor_dir, minor_detail = _condition_minor_trend(df_30m)
        macd_dir, macd_detail = _condition_macd_cross(df_30m)
        vol_dir, vol_detail = _condition_volume_price(df_30m)
        sr_dir, sr_detail = _condition_support_resistance(df_5m, current_price, "bull")
        # 如果大周期偏空，重新用空头视角判断支撑阻力
        if major_dir == "bear" or minor_dir == "bear":
            sr_dir, sr_detail = _condition_support_resistance(df_5m, current_price, "bear")
        atr_dir, atr_detail = _condition_atr_filter(df_5m, df_daily)

        conds = [
            {"name": "大周期方向", "timeframe": "日线", "direction": major_dir, "detail": major_detail},
            {"name": "小周期趋势", "timeframe": "30分钟", "direction": minor_dir, "detail": minor_detail},
            {"name": "MACD金叉", "timeframe": "30分钟", "direction": macd_dir, "detail": macd_detail},
            {"name": "量价配合", "timeframe": "5-30分钟", "direction": vol_dir, "detail": vol_detail},
            {"name": "支撑/阻力", "timeframe": "5-15分钟", "direction": sr_dir, "detail": sr_detail},
            {"name": "ATR过滤", "timeframe": "5分钟", "direction": atr_dir, "detail": atr_detail},
        ]
        result["conditions"] = conds

        # 综合方向：按条件投票
        for c in conds:
            result["score"][c["direction"]] += 1

        bullish = result["score"]["bull"]
        bearish = result["score"]["bear"]
        if bullish >= 4 and bearish <= 1:
            result["overall"] = "bull"
            result["overall_label"] = "偏多（条件共振）"
        elif bearish >= 4 and bullish <= 1:
            result["overall"] = "bear"
            result["overall_label"] = "偏空（条件共振）"
        elif bullish > bearish:
            result["overall"] = "bull"
            result["overall_label"] = "略偏多"
        elif bearish > bullish:
            result["overall"] = "bear"
            result["overall_label"] = "略偏空"
        else:
            result["overall"] = "neutral"
            result["overall_label"] = "方向不明"

        # 2) 入场信号生成（仅在非 neutral 时尝试）
        if result["overall"] != "neutral" and current_price is not None:
            atr5 = _safe_float(_atr(df_5m, 14).iloc[-1]) if df_5m is not None and len(df_5m) >= 14 else None
            direction = result["overall"]
            sigs = [
                _signal_breakout(symbol, df_30m, current_price, direction, atr5),
                _signal_pullback(symbol, df_30m, current_price, direction),
                _signal_momentum(symbol, df_5m, current_price, direction),
                _signal_opening_range(symbol, df_5m, current_price, direction),
            ]
            result["signals"] = [s for s in sigs if s is not None]

        result["elapsed_ms"] = round((time.time() - start) * 1000, 1)
    except Exception as e:
        result["ok"] = False
        result["error"] = f"评估异常: {e}"
        result["trace"] = traceback.format_exc()
        result["elapsed_ms"] = round((time.time() - start) * 1000, 1)

    # [2026-11-04] 仅缓存成功结果(失败不缓存, 下次点击可重试恢复)
    if result.get("ok"):
        with _DETAIL_CACHE_LOCK:
            _DETAIL_CACHE[symbol] = (time.time(), result)

    return result


# ==================== 列表快照(后台慢算, 页面只读内存) ====================
# 需求(2026-11-03): 短线量化列表页改造 —— 行式列表, 只判主连日K, 列:
#   合约名称(名字后带对应合约码)/更新时间/最新价格+增长比/MA20/MA60/BOLL上中下轨方向(一列)/成交量·持仓量(当日,5,10,55日)/技术形态
# 性能铁律: 90 品种全量指标绝不在请求路径现算。后台守护线程逐品种慢算进内存快照,
#   页面只读 _LIST_SNAP 毫秒级渲染; 15 分钟无人访问自动休眠; 停盘时段降频。
# 数据源: 日K=scan_store.load_window(sym,"day")(期货监控 K线仓库, 模板并集品种必在库);
#   最新价/当日量/当日仓=slot.get_quotes() 缓存(轮询线程已写, 零阻塞); 形态=MACD/KDJ 金叉死叉 +
#   顶底背离 + BOLL 触及上/下轨(2026-11-20 新增后两项, 均只判末根日K)。

_SNAP_LOCK = threading.RLock()
_LIST_SNAP = {}          # symbol -> row dict
_LIST_SNAP_TS = 0.0      # 上一整轮完成时刻
_LIST_VIEW_TS = 0.0      # 最近一次列表页被访问(空闲闸门)
_POOL_CACHE = (0.0, None)   # (ts, (groups, src_label))
_SNAP_THREAD_STARTED = False

SNAP_PACE = 0.35         # 每品种之间 sleep(s), 控 CPU 与 GIL 占用
SNAP_TTL_IN = 120.0      # 交易时段: 整轮之间额外间隔(日K列表无需 60s 级新鲜度, 降盘中负载)
SNAP_TTL_OUT = 600.0     # 停盘时段: 降频 10 倍
SNAP_IDLE_AFTER = 900    # 列表页 N 秒无人访问 -> 线程休眠(不空转)
SNAP_IDLE_POLL = 5       # 休眠期轮询间隔(s): 用户打开页面后尽快唤醒开算

# ---- 盘中增量优化: 日K签名比对(收盘上界内日K序列不变 -> 指标列盘中无需重算) ----
# _ROW_SIG: symbol -> 该行指标所依据的日K最后一根 bar_time(收盘上界内)。
# 盘中每轮批量取一次全池签名(一条 SQL), 与内存比对: 未变 -> 仅刷新 quote 实时字段;
# 变了(收盘后新日线入库/新进池) -> 全量重算。结果不入库, 只存内存。
_ROW_SIG = {}
_PREWARMED = False       # 进程启动后首轮无视空闲闸门, 直接预热一次(用户首开即全量)
_PAT_CROSS_WIN = 0       # MACD 金叉/死叉计入"技术形态"的窗口(距今日/最后一根日K 的根数):
                        # 0=仅今日(最后一根)——单根日K 上 DIF 只能朝一个方向穿越 DEA, 当日最多一个
                        # 金叉/死叉徽章, 彻底消除"金叉+死叉同框 / 两个死叉"重复(用户 2026-11-10 裁定:
                        # 与期货监控叉型查询"只判定今日"口径对齐; 监控用 recent_bars=近N根 + live_only=只认
                        # 末根信号)。如需含昨日一根改 1、前两日改 2; 旧值 5 会捞多日前的多次交叉 -> 重复。
_PAT_DIV_WIN = 10        # [仅异常兜底] 顶/底背离计入窗口。实际运行以「监控 day 取值根数」为准,
                        # 见 _compute_row: 优先读 kline_settings.get_take_bars('day')(用户可调, 代码默认3,
                        # 当前库内配置=1), 与期货监控 judge_closed 的 idx>=n-take 落库口径真正同步
                        # (2026-11-17 用户裁定: 背离第二枢轴 x2 距今须 < take 才算, 旧硬编码10会把9根前
                        # 的旧背离一直挂着显示)。本常量仅在 kline_settings 读取异常时才兜底。

# [2026-11-04] 详情页结果缓存: 详情页 evaluate_short_term 每次点击会实时现算
# (3 周期 K 线 + 6 条件, 原约 10s), 且该同步计算占满 GIL 会饿死列表快照线程 -> 列表也卡。
# 成功结果按 symbol 缓存 120s, 命中零计算零网络; K 线数据源改本地仓库(与列表快照同源),
# 首算也从 ~10s 降到亚秒级, 彻底解除对快照线程的饿死。
_DETAIL_CACHE = {}            # symbol -> (ts, result)
_DETAIL_CACHE_LOCK = threading.Lock()
_DETAIL_CACHE_TTL = 120.0     # 秒(与列表快照交易时段 TTL 同量级)


def _pool_groups(allow_refresh=True):
    """列表品种池(60s 缓存): 期货监控模板勾选品种并集 -> 全市场回落。
    返回 [(exchange, exchange_name, [{code,name,symbol}])], src_label。
    [2026-11-17 P0] allow_refresh=False(页面渲染路径): 缓存有值就直接返回(即使刚过 60s),
    绝不在请求线程同步查库; 刷新只交给后台快照线程。彻底消除页面路径的 DB 往返。"""
    global _POOL_CACHE
    now = time.time()
    if _POOL_CACHE[1] is not None:
        if now - _POOL_CACHE[0] < 60 or not allow_refresh:
            return _POOL_CACHE[1]
    groups = list_futures_products()
    src_label = "全市场"
    try:
        from services import scan_template_db as _std
        prods = _std.monitor_products() or []
    except Exception:
        prods = []
    if prods:
        want = {str(x).strip().upper() for x in prods if x}
        want_pc = {w.split(".", 1)[-1] for w in want}
        out, n = [], 0
        for ex, name, items in groups:
            picked = [it for it in items
                      if it["code"].upper() in want_pc or ("%s.%s" % (ex, it["code"])).upper() in want]
            if picked:
                out.append((ex, name, picked))
                n += len(picked)
        if n:
            groups, src_label = out, "模板并集(%d)" % n
    _POOL_CACHE = (now, (groups, src_label))
    return _POOL_CACHE[1]


def _dir_of(cur, prev):
    """方向: 'up'/'dn'/'flat'/''。"""
    if cur is None or prev is None:
        return ""
    if cur > prev:
        return "up"
    if cur < prev:
        return "dn"
    return "flat"


def _fmt_vol(v):
    """成交量/持仓量数值紧凑格式: 亿/万两位, 空值显示 —。"""
    v = _safe_float(v)
    if v is None:
        return "—"
    av = abs(v)
    if av >= 1e8:
        return "%.2f亿" % (v / 1e8)
    if av >= 1e4:
        return "%.1f万" % (v / 1e4)
    return "%.0f" % v


def _batch_day_sig(symbols):
    """一条 SQL 批量取全池日K签名: symbol -> 收盘上界内最后一根 bar_time。
    用于盘中比对"日K序列是否变化"——收盘上界内序列不变, 指标列无需重算。"""
    out = {}
    if not symbols:
        return out
    try:
        from services import kline_store as _kst
        from services import scan_store as _ss
        cutoff = _ss._closed_cutoff("day")
        conn = _kst._get_conn()
        try:
            cur = conn.cursor()
            CH = 200
            for i in range(0, len(symbols), CH):
                chunk = list(symbols[i:i + CH])
                ph = ",".join(["%s"] * len(chunk))
                cur.execute(
                    "SELECT symbol, MAX(bar_time) FROM t_kline_bar "
                    "WHERE period='day' AND bar_time <= %%s AND symbol IN (%s) "
                    "GROUP BY symbol" % ph,
                    (cutoff, *chunk))
                for s, bt in cur.fetchall():
                    out[s] = bt
            cur.close()
        finally:
            conn.close()
    except Exception:
        return {}
    return out


def _apply_quote(row, q):
    """增量刷新: 仅用实时 quote 更新实时字段(其余指标列沿用快照)。

    [2026-11-09] 涨幅算不出来时【保留旧值】(日K兜底值), 不要用 None 覆盖掉——
    否则盘中增量快路径每跑一轮就把涨幅抹成空, 页面又只剩价格。
    """
    row = dict(row)
    row["price"] = _safe_float(q.get("last_price"))
    row["vol_now"] = _safe_float(q.get("volume"))
    row["oi_now"] = _safe_float(q.get("open_interest"))
    row["update"] = q.get("update_time") or row.get("update") or ""
    _chg, _pct = _quote_change(q)
    if _pct is not None:
        row["chg"], row["chg_pct"] = _chg, _pct
    return row


def _oi_list(sym, win=55):
    """读仓库日K持仓量序列(t_kline_bar.oi)。
    get_bars 的 SELECT 不带 oi 列(期货监控核心读路径, 不动), 这里按同一收盘上界
    (_closed_cutoff('day'))独立直查, 只取最近 win 根, 单条主键前缀扫描极轻。"""
    try:
        from services import kline_store as _kst
        from services import scan_store as _ss
        conn = _kst._get_conn()
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT bar_time, oi FROM t_kline_bar "
                "WHERE symbol=%s AND period='day' AND oi IS NOT NULL AND bar_time <= %s "
                "ORDER BY bar_time DESC LIMIT %s",
                (sym, _ss._closed_cutoff("day"), int(win)))
            rows = list(reversed(cur.fetchall()))
            cur.close()
        finally:
            conn.close()
        return [float(r[1]) for r in rows if r[1] is not None]
    except Exception:
        return []


def _compute_row(sym, name, ex, qmap):
    """单品种一行: 日K指标(仓库) + 实时快照(quote 缓存) + 技术形态(ta_patterns 同口径)。"""
    row = {
        "symbol": sym, "name": name, "exchange": ex,
        "price": None, "chg": None, "chg_pct": None, "update": "",
        "ma20": None, "ma20_dir": "", "ma60": None, "ma60_dir": "",
        "bup": None, "bup_dir": "", "bmid_dir": "", "blw": None, "blw_dir": "",
        "vol_now": None, "oi_now": None,
        "vol5": None, "vol10": None, "vol55": None,
        "oi5": None, "oi10": None, "oi55": None,
        "pats": [], "ma": [], "note": "",
    }
    q = qmap.get(sym)
    if q:
        row["price"] = _safe_float(q.get("last_price"))
        row["vol_now"] = _safe_float(q.get("volume"))
        row["oi_now"] = _safe_float(q.get("open_interest"))
        row["update"] = q.get("update_time") or ""
        row["chg"], row["chg_pct"] = _quote_change(q)
    df = None
    try:
        from services import scan_store
        df = scan_store.load_window(sym, "day")
    except Exception:
        df = None
    if df is None or df.empty:
        row["note"] = "仓库无日K"
        return row
    try:
        close = df["close"].astype(float)
        vol = df["volume"].astype(float)
        # [2026-11-10 均线位置/多空] 预计算全集均线(任意用户配置均可命中, 无需重算);
        # 🔴 [2026-11-24 最终裁定] 均线位置列=MA相对收盘价位置(above); 穿越列=「均线穿K线柱+MA趋势方向」:
        #   📌 用户/文华口径: "均线穿过K线柱, MA向下走=下穿↓, 向上走=上穿↑"(不是短穿长的金叉死叉,
        #      也不是价格穿均线)。判定: 当日 MA 值落在当日 K 线最高/最低价区间内 = 均线穿过了K线柱;
        #      方向取 MA 自身方向(今MA vs 昨MA): 向下 -> cross=dn(下穿), 向上 -> cross=up(上穿)。
        #   📌 实证: br 11-23 大阴线(高15560/低14625), MA5=15331、MA10=15472 都落在区间内且MA向下
        #      => 5↓10↓, 与文华图及用户观察一致; MA20=15875>15560 不在区间内 => 不显示。
        #   位置列用 above(MA>收盘); 穿越列用新字段 mc_x(穿柱+方向), 不再用旧的 cross(MA穿价格)。
        #   ⚠️ up(收盘>=MA)/above/cross 三字段语义与计算全部保持不变, 不污染多空列(用up)与旧快照兼容。
        mas = {p: _ma(close, p) for p in _MA_PERIODS_ALL}
        n = len(close)
        std = close.rolling(20, min_periods=2).std()
        bup = mas[20] + 2 * std
        blw = mas[20] - 2 * std
        c_last = float(close.iloc[-1])
        c_prev = float(close.iloc[-2]) if n >= 2 else float("nan")
        hi_last = float(df["high"].iloc[-1])
        lo_last = float(df["low"].iloc[-1])
        ma_state = []
        for p in _MA_PERIODS_ALL:
            if n >= p:
                v = float(mas[p].iloc[-1])
                up = c_last >= v
                above = v > c_last
                cross = ""
                if n >= p + 1:
                    vp = float(mas[p].iloc[-2])
                    if all(math.isfinite(x) for x in (vp, v, c_prev, c_last)):
                        if vp <= c_prev and v > c_last:
                            cross = "up"     # [旧字段保留] MA 从价格下方穿到上方
                        elif vp >= c_prev and v < c_last:
                            cross = "dn"     # [旧字段保留] MA 从价格上方穿到下方
                # [2026-11-24] 穿越列判定: MA 穿过当日K线柱 + MA 自身趋势方向
                mc_x = ""
                if math.isfinite(v) and lo_last <= v <= hi_last:   # MA 值落在今日 K 线高低区间内 = 穿柱
                    if n >= p + 1:
                        vp2 = float(mas[p].iloc[-2])
                        if math.isfinite(vp2):
                            if v < vp2:
                                mc_x = "dn"    # MA 向下走 -> 下穿
                            elif v > vp2:
                                mc_x = "up"    # MA 向上走 -> 上穿
                ma_state.append({"p": p, "v": round(v, 2), "up": bool(up),
                                 "above": bool(above), "cross": cross, "mc_x": mc_x})
        row["ma"] = ma_state
        if n >= 20:
            row["ma20"] = float(mas[20].iloc[-1])
            row["ma20_dir"] = _dir_of(row["ma20"], float(mas[20].iloc[-2])) if n >= 2 else ""
        if n >= 61:
            row["ma60"] = float(mas[60].iloc[-1])
            row["ma60_dir"] = _dir_of(row["ma60"], float(mas[60].iloc[-2]))
        row["bup"] = float(bup.iloc[-1])
        row["bup_dir"] = _dir_of(row["bup"], float(bup.iloc[-2])) if n >= 2 else ""
        row["bmid_dir"] = row["ma20_dir"]          # BOLL 中轨 = MA20, 方向一致
        row["blw"] = float(blw.iloc[-1])
        row["blw_dir"] = _dir_of(row["blw"], float(blw.iloc[-2])) if n >= 2 else ""
        for win, key in ((5, "vol5"), (10, "vol10"), (55, "vol55")):
            if n >= win:
                row[key] = float(vol.tail(win).mean())
        oi = None
        oi_list = _oi_list(sym, 55)
        if oi_list:
            oi = oi_list
        elif "open_interest" in df.columns:
            oi = df["open_interest"].astype(float).tolist()
        if oi:
            for win, key in ((5, "oi5"), (10, "oi10"), (55, "oi55")):
                if len(oi) >= win:
                    row[key] = float(sum(oi[-win:]) / win)
            if row["oi_now"] is None:
                row["oi_now"] = float(oi[-1])
        if row["price"] is None:
            row["price"] = float(close.iloc[-1])
        # [2026-11-09 修复] 涨幅兜底: 无 quote / 主连缺昨结算(收盘后、订阅未就绪)时,
        # 用日K最后两根收盘算日涨幅, 保证"最新价旁边"恒有涨跌幅。基准为前一日收盘,
        # 与实时 quote 的昨结算口径略有差异, 仅在 quote 完全算不出时才启用。
        if row["chg_pct"] is None and n >= 2:
            _c0, _c1 = float(close.iloc[-2]), float(close.iloc[-1])
            if _c0 > 0:
                row["chg"] = round(_c1 - _c0, 2)
                row["chg_pct"] = round((_c1 - _c0) / _c0 * 100, 2)
        if row["vol_now"] is None:
            row["vol_now"] = float(vol.iloc[-1])
        if not row["update"]:
            try:
                row["update"] = df.index[-1].strftime("%m-%d")
            except Exception:
                row["update"] = str(df.index[-1])[:10]
        # 技术形态: MACD 金叉/死叉 + 顶/底背离(与期货监控/技术分析同一套 ta_patterns 口径)
        # [2026-11-10 用户裁定] 与期货监控叉型查询"只判定今日"对齐: MACD 金叉/死叉只看最后一根日K
        # (窗口 _PAT_CROSS_WIN=0, 当日最多一个交叉 -> 不会金叉死叉同框/重复)。
        # [2026-11-17 用户裁定] 顶/底背离判定与期货监控落库口径同步: 监控 judge_closed 用
        # take_bars(day) 取最近 N 根已收盘bar, 只留第二枢轴 idx>=n-take 的背离(lo<=idx<n);
        # 短量化同口径: x2 距今 < take 才算, take 跟随监控"取值根数"设置(默认3), 不再硬编码10。
        # 这样"今天没有的背离就不显示", 两边判定完全一致, 用户在监控改取值根数短量化自动跟随。
        # analyze() 返回的「事件清单」(K线图标注用) 本身不过滤, 窗口+去重都在列表页展示层做。
        #
        # 🔴 [2026-11-17 重大口径统一] MACD 金叉/死叉也改为【直接复用监控 judge_closed】:
        #   旧实现用裸 ta_patterns.analyze 的 macd_crosses, 只看末根就报 —— 漏掉了监控在
        #   _detect_macd_cross 里的两道用户既定过滤: ①距零线单侧比较(金叉 DIF>-0.5 / 死叉
        #   DIF<=0.5, 过滤零轴下弱势金叉) ②trend_mode=match 趋势方向过滤。导致高价合约
        #   (如沪锡 DIF=-12011)金叉在短量化显示、监控却按规则过滤 → 两边对不上(全池10品种)。
        #   直接调 judge_closed 取信号类型, 零轴/趋势/窗口/指标算法全部与监控同源, 彻底杜绝漂移。
        #   该函数在 _snap_loop 有日K签名保护(只在日K变化时跑一次), 无每轮性能负担。
        from services import ta_patterns
        try:
            from services import kline_settings as _ks
            _div_win = max(1, int(_ks.get_take_bars("day")))
        except Exception:
            _div_win = _PAT_DIV_WIN
        pats = []
        # MACD 交叉: 复用监控完整判定(含零轴+趋势过滤), 100% 同口径
        try:
            from services import scan_store as _ss
            _mj = _ss.judge_closed(sym, "day", slot=None, rules=None,
                                   cutoff=_ss._closed_cutoff("day"))
            for s in (_mj.get("signals") or []) if _mj else []:
                if s.get("type") == "macd_golden":
                    pats.append("MACD金叉")
                elif s.get("type") == "macd_death":
                    pats.append("MACD死叉")
        except Exception:
            pass  # 判定异常 -> 形态留空, 不影响整行其它指标
        # [2026-11-20 用户裁定] 技术形态新增 KDJ 金叉/死叉 + BOLL 触及上/下轨:
        #  - KDJ: 纯 K/D 交叉(与监控 KDJ_PURE_CROSS 同口径, 金叉只看上穿/死叉只看下穿),
        #    直接复用 indicators.kdj(默认 9,3,3 + 全局 KDJ_SMOOTH), 取最后一根日K的交叉。
        #    不依赖用户监控模板是否勾选 KDJ 规则(技术形态列是描述性展示, 与配置解耦)。
        #  - BOLL: 收盘价触及行内上/下轨(与监控 _detect_boll "触及即报"同口径), 同样只看末根。
        #    上轨 -> "BOLL上轨"(超买回落, 监控 side=short=绿); 下轨 -> "BOLL下轨"(超跌反弹, 监控 side=long=红)。
        #    用行内 bup/blw(与 BOLL 方向列同一组值), 保证徽章与可视上/下轨一致。
        try:
            from services import indicators as _ind
            if "high" in df.columns and "low" in df.columns and n >= 2:
                _kv, _dv, _jv = _ind.kdj(list(df["high"].astype(float)),
                                         list(df["low"].astype(float)),
                                         list(close))
                if len(_kv) >= 2 and len(_dv) >= 2:
                    _k0, _d0 = float(_kv[-2]), float(_dv[-2])
                    _k1, _d1 = float(_kv[-1]), float(_dv[-1])
                    if _k0 <= _d0 and _k1 > _d1:
                        pats.append("KDJ金叉")
                    elif _k0 >= _d0 and _k1 < _d1:
                        pats.append("KDJ死叉")
        except Exception:
            pass
        try:
            _cl = float(close.iloc[-1])
            # 僵尸平盘过滤(与监控 detect_signals 同口径): 无成交 / std=0 导致上轨=下轨=收盘价,
            # 否则一字线会同时假触发"上下轨"。带宽为 0 直接不判。
            _v_last = float(vol.iloc[-1]) if len(vol) else 0.0
            _band = ((row["bup"] - row["blw"])
                     if (row["bup"] is not None and row["blw"] is not None) else 0.0)
            if _v_last > 0 and _band > 0 and math.isfinite(_cl):
                if _cl >= row["bup"]:
                    pats.append("BOLL上轨")
                elif _cl <= row["blw"]:
                    pats.append("BOLL下轨")
        except Exception:
            pass
        # 背离: 继续用 analyze(已与监控 take_bars 口径对齐)
        dif, dea, _h = _macd(close)
        analysis = ta_patterns.analyze(
            df, {"macdDif": list(dif), "macdDea": list(dea)}, order=3, lookback=150)
        for d in analysis.get("divergences", []):
            if n - 1 - d.get("x2", -1) < _div_win:
                pats.append("顶背离" if d["type"] == "top" else "底背离")
        row["pats"] = _dedup_pats(pats)
    except Exception as e:
        row["note"] = "计算异常:%s" % str(e)[:60]
    return row


def _snap_loop():
    """后台守护线程: 整轮逐品种慢算 -> _LIST_SNAP。空闲/停盘自动降频或休眠。

    盘中增量: 每轮先用 _batch_day_sig 比对日K签名——收盘上界内日K序列不变,
    指标列(MA/BOLL/均量仓/形态)盘中算出来恒等, 跳过全部 DB+CPU 重算, 仅用
    quote 刷新 4 个实时字段。签名变了(收盘后新日线入库/品种新进池)才全量重算。"""
    global _LIST_SNAP_TS, _PREWARMED
    while True:
        try:
            _contract_short_map()          # 预热"对应码"映射(1h 缓存), 页面首屏即命中
            if _PREWARMED and time.time() - _LIST_VIEW_TS > SNAP_IDLE_AFTER:
                time.sleep(SNAP_IDLE_POLL)
                continue
            groups, _src = _pool_groups()
            slot = _get_slot()
            if slot is not None and groups:
                try:
                    slot.ensure_subscribed(
                        [it["symbol"] for _, _, items in groups for it in items])
                except Exception:
                    pass
            qmap = {}
            if slot is not None:
                try:
                    for q in slot.get_quotes():
                        if isinstance(q, dict) and q.get("symbol"):
                            qmap[q["symbol"]] = q
                except Exception:
                    qmap = {}
            _refresh_main_underlying(qmap)   # [2026-11-19] 刷新"对应码"用的主连真主力映射
            syms = [it["symbol"] for _, _, items in groups for it in items]
            sigs = _batch_day_sig(syms)
            t_pass = time.time()
            done = full = 0
            for _ex, _nm, items in groups:
                for it in items:
                    sym = it["symbol"]
                    sig = sigs.get(sym)
                    old = _LIST_SNAP.get(sym)
                    q = qmap.get(sym)
                    try:
                        if (sig is not None and _ROW_SIG.get(sym) == sig
                                and old is not None):
                            # 增量快路径: 日K没变, 只刷新实时字段(纯内存, ~0ms)
                            if q is not None:
                                with _SNAP_LOCK:
                                    _LIST_SNAP[sym] = _apply_quote(old, q)
                        else:
                            row = _compute_row(sym, it["name"], _ex, qmap)
                            if row is not None:
                                with _SNAP_LOCK:
                                    _LIST_SNAP[sym] = row
                                _ROW_SIG[sym] = sig
                            full += 1
                            time.sleep(SNAP_PACE)
                    except Exception:
                        traceback.print_exc()
                    done += 1
                    if done % 30 == 0:
                        print("[短线量化] 快照进度 %d 品种(全算 %d), 已耗时 %.1fs"
                              % (done, full, time.time() - t_pass), flush=True)
            _LIST_SNAP_TS = time.time()
            _PREWARMED = True
            print("[短线量化] 快照整轮完成 %d 品种(全算 %d / 增量 %d), 耗时 %.1fs"
                  % (done, full, done - full, time.time() - t_pass), flush=True)
        except Exception:
            traceback.print_exc()
            time.sleep(30)
        try:
            from services.option_rate import _scan_window_now
            ttl = SNAP_TTL_IN if _scan_window_now() else SNAP_TTL_OUT
        except Exception:
            ttl = SNAP_TTL_IN
        time.sleep(ttl)


def _ensure_snap_thread():
    global _SNAP_THREAD_STARTED
    if _SNAP_THREAD_STARTED:
        return
    _SNAP_THREAD_STARTED = True
    t = threading.Thread(target=_snap_loop, name="sq-snap", daemon=True)
    t.start()
    print("[短线量化] 列表快照线程已启动(慢算后台, 页面只读内存)", flush=True)


# ==================== 均线位置 / 多空判定 + 按账号设置 ====================
# [2026-11-10 用户需求] 短线量化列表新增「均线位置(上穿/下穿)」与「多空判定」两列:
#  - 上穿 = 收盘价 >= 该均线(站上, 红); 下穿 = 收盘价 < 该均线(绿)。
#  - 多空 = 勾选均线【全部站上】-> 多头(红); 【全部跌破】-> 空头(绿); 否则震荡。
#  - 均线参数集(_MA_PERIODS_ALL)与"参与多空判定的子集"均按账号持久化(后端 t_shortquant_conf),
#    默认 5/10/20/60 全选。服务端预计算全集, 任意用户配置均可命中, 无需重算。
_MA_PERIODS_ALL = [5, 10, 20, 30, 60, 120, 250]   # 预计算全集(常见 TA 周期)
_MA_DEFAULT_DISPLAY = [5, 10, 20, 60]             # 默认展示标签的均线
_MA_DEFAULT_BIAS = [5, 10, 20, 60]                # 默认参与多空判定的均线(全选)


def _sq_conf_default():
    return {"display": list(_MA_DEFAULT_DISPLAY), "bias": list(_MA_DEFAULT_BIAS)}


def _sq_conf_owner():
    """当前登录用户(uname, 同 futures_kline._current_owner 口径); 无令牌(本地直连)回落 'local'。"""
    try:
        token = request.headers.get('X-Gw-Token', '')
        if token and '.' in token:
            _b = token.split('.', 1)[0]
            payload = json.loads(base64.urlsafe_b64decode(_b))
            uname = str(payload.get('uname') or '').strip()
            if uname:
                return uname
    except Exception:
        pass
    return "local"


def _sq_conf_table_ok(conn):
    try:
        with conn.cursor() as cur:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS t_shortquant_conf ("
                "owner VARCHAR(64) NOT NULL PRIMARY KEY, "
                "conf_json TEXT NOT NULL, "
                "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP)"
            )
        return True
    except Exception:
        return False


def _load_sq_conf(owner):
    """读取按账号均线/多空配置; 不存在/异常回落默认(仅保留服务端已计算的合法周期)。"""
    conf = _sq_conf_default()
    try:
        conn = futures_db.get_connection()
        try:
            if not _sq_conf_table_ok(conn):
                return conf
            with conn.cursor() as cur:
                cur.execute("SELECT conf_json FROM t_shortquant_conf WHERE owner=%s", (owner,))
                row = cur.fetchone()
                if row and row[0]:
                    saved = json.loads(row[0]) or {}
                    disp = [int(x) for x in (saved.get("display") or []) if int(x) in _MA_PERIODS_ALL]
                    bias = [int(x) for x in (saved.get("bias") or []) if int(x) in _MA_PERIODS_ALL]
                    if disp:
                        conf["display"] = disp
                    if bias:
                        conf["bias"] = bias
        finally:
            conn.close()
    except Exception:
        pass
    return conf


def _save_sq_conf(owner, conf):
    try:
        disp = [int(x) for x in (conf.get("display") or []) if int(x) in _MA_PERIODS_ALL]
        bias = [int(x) for x in (conf.get("bias") or []) if int(x) in _MA_PERIODS_ALL]
        if not disp:
            disp = list(_MA_DEFAULT_DISPLAY)
        if not bias:
            bias = list(disp)
        payload = json.dumps({"display": disp, "bias": bias}, ensure_ascii=False)
        conn = futures_db.get_connection()
        try:
            if not _sq_conf_table_ok(conn):
                return False
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO t_shortquant_conf(owner, conf_json) VALUES(%s,%s) "
                    "ON DUPLICATE KEY UPDATE conf_json=%s",
                    (owner, payload, payload))
            conn.commit()
        finally:
            conn.close()
        return True
    except Exception as e:
        print("[短线量化-配置] 保存失败: %s" % e)
        return False


# ============ [2026-11-16] 期货品种多空标注(短线量化标注 -> 监控页星号同步) ============
# 需求: 用户在短线量化页给某品种标"看多/看空"(两方向可并存取消), 监控页同品种出现同向
#   信号(看多+金叉/看空+死叉)时, 在品种名前加醒目星号。跨两个模块(shortquant 写, futures_kline 读),
#   故落库到独立表 t_sq_viewmark(PK 含 side 支持双向并存), 两套页面各自按 owner 读;
#   前端另用 localStorage 即时同步。
_VIEW_MARK_TABLE = "t_sq_viewmark"

# [2026-11-17 P0] 标注读取去 DB: 页面每次渲染本会建连 + CREATE TABLE IF NOT EXISTS
# + information_schema 主键探测 + SELECT(冷态 TLS 握手/全量重算抢 GIL 时放大到秒级)。
# ①建表/结构迁移进程内只做一次; ②标注结果按 owner 加短 TTL 缓存; ③保存后主动失效。
_VIEW_MARK_TABLE_READY = False       # 建表+主键迁移是否已在本进程完成(一次)
_VM_CACHE = {}                       # owner -> (ts, marks_dict)
_VM_CACHE_TTL = 3.0                  # 标注缓存秒数(标注是低频写, 3s 足够; 写后立即失效)


def _viewmark_table_ok(conn):
    # [2026-11-16] 主键含 side: 同一品种可同时标看多+看空(两条记录), 互不覆盖。
    # [2026-11-17 P0] 建表/主键探测进程内一次性, 后续调用直接返回(消除每请求 DDL 探测)。
    global _VIEW_MARK_TABLE_READY
    if _VIEW_MARK_TABLE_READY:
        return True
    try:
        with conn.cursor() as cur:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS %s ("  # noqa: S608 - 表名常量
                "owner VARCHAR(64) NOT NULL, "
                "prod_key VARCHAR(32) NOT NULL, "     # 品种键: SHFE.cu (与 fkSubPrefix 同口径)
                "side VARCHAR(8) NOT NULL, "          # long=看多 / short=看空
                "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, "
                "PRIMARY KEY(owner, prod_key, side)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4" % _VIEW_MARK_TABLE
            )
            # 旧表兼容(dev 曾建 PK(owner,prod_key) 版本): 主键列数<3 则重建为含 side 的新结构。
            # 旧数据 side 值本身有效, 直接保留即可, 不会丢标注。
            try:
                cur.execute(
                    "SELECT COUNT(*) FROM information_schema.STATISTICS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND INDEX_NAME='PRIMARY'",
                    (_VIEW_MARK_TABLE,))
                _pk_cols = int((cur.fetchone() or [0])[0] or 0)
                if 0 < _pk_cols < 3:
                    cur.execute("ALTER TABLE %s DROP PRIMARY KEY, "
                                "ADD PRIMARY KEY(owner,prod_key,side)" % _VIEW_MARK_TABLE)
            except Exception as _mig_e:
                print("[短线量化-标注] 主键迁移跳过: %s" % _mig_e)
        _VIEW_MARK_TABLE_READY = True
        return True
    except Exception as e:
        print("[短线量化-标注] 建表失败: %s" % e)
        return False


def _load_viewmarks(owner):
    """读当前账号全部标注: {prod_key: ['long'|'short', ...]} (可同时含两个方向)。异常回落空。
    [2026-11-17 P0] 短 TTL 缓存: 页面渲染路径命中即返回, 零 DB 往返。"""
    global _VM_CACHE
    now = time.time()
    hit = _VM_CACHE.get(owner)
    if hit and now - hit[0] < _VM_CACHE_TTL:
        return hit[1]
    out = {}
    try:
        conn = futures_db.get_connection()
        try:
            if not _viewmark_table_ok(conn):
                return out
            with conn.cursor() as cur:
                cur.execute("SELECT prod_key, side FROM %s WHERE owner=%%s" % _VIEW_MARK_TABLE, (owner,))
                for pk, sd in cur.fetchall() or []:
                    if sd in ("long", "short"):
                        out.setdefault(str(pk), [])
                        if sd not in out[str(pk)]:
                            out[str(pk)].append(sd)
        finally:
            conn.close()
    except Exception as e:
        print("[短线量化-标注] 读取失败: %s" % e)
    _VM_CACHE[owner] = (now, out)
    return out


def _vm_cache_invalidate(owner):
    """标注写操作后失效缓存, 保证前端下次读取立即拿到最新值。"""
    _VM_CACHE.pop(owner, None)


def _save_viewmark(owner, prod_key, side, on=None):
    """按方向增删标注(同一品种两方向并存)。on=True 标注该方向 / False 取消该方向。
    prod_key 形如 SHFE.cu。兼容旧调用: side='' 取消该品种全部; on=None 视为标注(True)。
    返回 (ok, marks)。
    """
    prod_key = str(prod_key or "").strip()
    side = str(side or "").strip()
    if not prod_key:
        return False, _load_viewmarks(owner)
    if side not in ("long", "short", ""):
        return False, _load_viewmarks(owner)
    try:
        conn = futures_db.get_connection()
        try:
            if not _viewmark_table_ok(conn):
                return False, _load_viewmarks(owner)
            with conn.cursor() as cur:
                if side == "":
                    # 兼容旧调用: 取消该品种全部方向
                    cur.execute("DELETE FROM %s WHERE owner=%%s AND prod_key=%%s" % _VIEW_MARK_TABLE,
                                (owner, prod_key))
                elif on is False:
                    cur.execute("DELETE FROM %s WHERE owner=%%s AND prod_key=%%s AND side=%%s" % _VIEW_MARK_TABLE,
                                (owner, prod_key, side))
                else:
                    cur.execute(
                        "INSERT IGNORE INTO %s(owner,prod_key,side) VALUES(%%s,%%s,%%s)" % _VIEW_MARK_TABLE,
                        (owner, prod_key, side))
            conn.commit()
            _vm_cache_invalidate(owner)   # [2026-11-17 P0] 写后失效, 下方重读即最新值
        finally:
            conn.close()
        return True, _load_viewmarks(owner)
    except Exception as e:
        print("[短线量化-标注] 保存失败: %s" % e)
        return False, _load_viewmarks(owner)


def api_short_quant_viewmark():
    """多空标注 API: GET 读全部 {ok,marks}; POST {prod_key,side,on}(on=true标注/false取消)。按 owner 隔离。"""
    owner = _sq_conf_owner()
    if request.method == "POST":
        data = request.get_json(force=True, silent=True) or {}
        _on = data.get("on")
        if _on is None:  # 兼容旧客户端: 有 side=标注, side空=取消
            _on = bool(data.get("side"))
        ok, marks = _save_viewmark(owner, data.get("prod_key") or data.get("prod"),
                                   data.get("side"), _on)
        return jsonify({"ok": ok, "marks": marks, "owner": owner})
    return jsonify({"ok": True, "marks": _load_viewmarks(owner), "owner": owner})


def _cell_ma_pos(r, display):
    """均线【位置】列 [2026-11-23 用户裁定 拆两列]: 只显示 MA 相对收盘价的上下位置。

      5↑ = MA 在收盘价上方 / 5↓ = MA 在收盘价下方; 默认 4 个周期恒显示 4 个标签。
      穿越已独立成 macross 列, 本列不再显示任何"穿"字。未算到的周期显示灰色纯数字。
    """
    ma = {m["p"]: m for m in (r.get("ma") or [])}
    if not ma:
        return '<span class="s">—</span>'
    out = []
    for p in display:
        m = ma.get(p)
        if not m:
            out.append('<span class="ma-tag flat">%d</span>' % p)
            continue
        # 兼容旧快照: 无 above 时按 up 取反
        above = bool(m.get("above", not m.get("up", False)))
        cls = "up" if above else "dn"
        arrow = "↑" if above else "↓"
        out.append('<span class="ma-tag %s" title="MA%d在收盘价%s"><span class="ma-n">%d</span>%s</span>'
                   % (cls, p, "上方" if above else "下方", p, arrow))
    return "".join(out)


def _cell_ma_cross(r, display):
    """均线【穿越】列 [2026-11-24 最终裁定]: 均线穿 K 线柱 + MA 趋势方向。

      判定(数据层 mc_x): 当日 MA 值落在当日 K 线最高/最低价区间内 = 均线穿过了K线柱;
      方向取 MA 自身方向: MA 向下走 -> 下穿(5↓绿), 向上走 -> 上穿(5↑红)。
      这不是"短均线穿长均线(金叉死叉)", 也不是"价格穿均线", 而是用户/文华观察的
      "均线穿过K线柱, 向下趋势=下穿"。无穿柱的周期不显示, 全无显示 —。
      旧快照无 mc_x 时回落用 cross(旧口径)兼容。
    """
    ma = {m["p"]: m for m in (r.get("ma") or [])}
    if not ma:
        return '<span class="s">—</span>'
    out = []
    for p in display:
        m = ma.get(p)
        if not m:
            continue
        mx = m.get("mc_x")
        if mx is None:   # 旧快照兼容: 无 mc_x 回落旧 cross
            mx = m.get("cross") or ""
        if mx in ("up", "dn"):
            xcls = "up" if mx == "up" else "dn"
            xar = "↑" if mx == "up" else "↓"
            out.append('<span class="ma-xtag %s" title="MA%d穿过K线柱，方向%s">%d%s</span>'
                       % (xcls, p, "向上" if mx == "up" else "向下", p, xar))
    return "".join(out) or '<span class="s">—</span>'


def _cell_bias(r, bias):
    """多空判定: 勾选均线全部站上->多头↑; 全部跌破->空头↓; 否则震荡—(横杠不写字)。

    [2026-11-20 用户裁定] 多空列只用符号: 多头红↑ / 空头绿↓ / 震荡灰横杠。
    前端 sqRenderMa() 的 bias 单元格同步同款口径(配置加载后会重渲染覆盖本处)。
    """
    ma = {m["p"]: m for m in (r.get("ma") or [])}
    ups = [ma[p]["up"] for p in bias if p in ma]
    if not ups:
        return '<span class="s">—</span>'
    if all(ups):
        return '<span class="bias bull">↑</span>'
    if not any(ups):
        return '<span class="bias bear">↓</span>'
    return '<span class="s">—</span>'


# ==================== HTML / CSS ====================
# 复用期权模块深色主题（_OPT_SPECIAL_STYLE 提供 :root 变量与 .opt-page/.opt-table/.btn/.opt-tabbar 等），
# 这里只补充短线量化页面特有的类：卡片摘要、徽章、列表网格、底部回到列表导航。

_SQ_STYLE = '''
<style>
.card{background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:16px;margin-bottom:16px}
.card h2{margin:0 0 12px;font-size:15px;font-weight:700;color:var(--accent)}
.summary{display:flex;gap:12px;flex-wrap:wrap;margin-bottom:12px}
.summary .item{flex:1;min-width:130px;background:var(--surface2);border:1px solid var(--border);border-radius:8px;padding:12px}
.summary .label{font-size:12px;color:var(--muted);margin-bottom:4px}
.summary .value{font-size:18px;font-weight:700}
.bull{color:var(--up)} .bear{color:var(--down)} .neutral{color:var(--muted)}
.badge{display:inline-block;padding:2px 8px;border-radius:12px;font-size:12px;font-weight:600;background:var(--surface2);color:var(--muted)}
.badge.bull{background:rgba(255,77,79,.15);color:var(--up)}
.badge.bear{background:rgba(25,195,125,.15);color:var(--down)}
.note{font-size:12px;color:var(--muted);margin-top:6px}
.empty{padding:30px;text-align:center;color:var(--muted);background:var(--surface);border:1px dashed var(--border);border-radius:8px}
.signal-yes{color:var(--accent);font-weight:700}
.signal-no{color:var(--muted)}
/* 期货列表(行式表格, 参考股票筛选版式) */
.sq-search{display:flex;gap:10px;margin-bottom:14px;align-items:center;flex-wrap:wrap}
.sq-search input{flex:1;min-width:200px;padding:8px 12px;background:#0d1424;border:1px solid var(--border);color:var(--text);border-radius:6px;font-size:14px}
.sq-meta{font-size:12px;color:var(--muted)}
.sq-ex-tabs{display:flex;gap:6px;margin-bottom:14px;flex-wrap:wrap}
.sq-ex-tabs button{padding:5px 12px;background:var(--surface);border:1px solid var(--border);color:var(--muted);border-radius:14px;cursor:pointer;font-size:13px}
.sq-ex-tabs button.active{background:var(--accent);color:#05101c;border-color:var(--accent);font-weight:700}
.sq-table{width:100%;border-collapse:collapse;background:var(--surface);border:1px solid var(--border);border-radius:8px;overflow:hidden;font-size:13px}
.sq-table th{background:var(--surface2);color:var(--muted);font-weight:600;padding:8px 10px;text-align:center;white-space:nowrap;position:sticky;top:0}
.sq-table td{padding:7px 10px;border-top:1px solid var(--border);text-align:center;white-space:nowrap}
.sq-table th.left,.sq-table td.left{text-align:left}
.sq-table tbody tr{cursor:pointer;transition:.12s}
.sq-table tbody tr:hover{background:rgba(64,158,255,.08)}
.sq-table .nm{font-weight:700}
.sq-table .code{color:var(--muted);font-size:12px}
.sq-table .s{color:var(--muted);font-size:12px}
/* [2026-11-23] 仓/量上下分数: 持仓在上(分子), 成交量在下(分母), 中间横线。
   两行等宽居中; 横线用 .oi-num 下边框, 宽度只跟数值内容等宽(不撑满整列)。 */
.sq-table .oi-frac{display:inline-flex;flex-direction:column;align-items:center;line-height:1.15;vertical-align:middle}
.sq-table .oi-frac .oi-num{padding:0 5px 1px;border-bottom:1px solid var(--border);font-variant-numeric:tabular-nums}
.sq-table .oi-frac .oi-den{padding:1px 5px 0;color:var(--muted);font-size:12px;font-variant-numeric:tabular-nums}
/* 现价悬浮层: 原生 title 由浏览器绘制、无法上色, 改用 data-tip + ::after(涨红跌绿)。
   向左弹出(左侧还有 3 列空间): 既不遮右侧常显的涨幅%, 也不跨行压住上一行价格,
   且完全落在 .sq-table 内容区内, 不受表格 overflow:hidden 裁剪。 */
.sq-table .px{white-space:nowrap;cursor:help;position:relative;display:inline-block}
.sq-table .px:hover{z-index:5}
.sq-table .px[data-tip]:hover::after{
  content:attr(data-tip);position:absolute;right:100%;top:50%;transform:translateY(-50%);
  margin-right:8px;padding:4px 9px;border-radius:5px;
  background:var(--surface2);border:1px solid currentColor;
  font-size:11px;font-weight:700;line-height:1.35;white-space:nowrap;
  z-index:30;pointer-events:none;box-shadow:0 3px 10px rgba(0,0,0,.35);
}
.sq-table .px[data-dir="up"][data-tip]:hover::after{color:var(--up)}
.sq-table .px[data-dir="dn"][data-tip]:hover::after{color:var(--down)}
.sq-table .px[data-dir="flat"][data-tip]:hover::after{color:var(--muted)}
.sq-table .chg{font-size:11px;font-weight:600;white-space:nowrap}
/* [2026-11-20 用户裁定] BOLL 三箭头字号与监控页统一为 11px (原 15px)。 */
.sq-table .boll-dirs{display:inline-flex;gap:7px;font-size:11px;font-weight:700}
/* [2026-11-20] BOLL 三轨"上上下/上下下"(上轨↑+下轨↓+中轨非走平=布林张口)箭头突出显示。
   11-20 终版: 用户裁定同字号看不出来, 放大 50%(11px→16.5px) + text-stroke 1px 描边加粗,
   与监控页同款。line-height:1 防止撑高表格行。 */
.sq-table .boll-dirs .boll-hot{font-weight:900;font-size:16.5px;-webkit-text-stroke:1px currentColor;line-height:1}
.up{color:var(--up)} .dn{color:var(--down)} .flat{color:var(--muted)}
.pat{display:inline-block;padding:1px 7px;border-radius:10px;font-size:12px;margin:1px 2px;background:var(--surface2);color:var(--muted)}
.pat.bull{background:rgba(255,77,79,.15);color:var(--up)}
.pat.bear{background:rgba(25,195,125,.15);color:var(--down)}
.back-link{display:inline-block;margin-bottom:12px;color:var(--accent);text-decoration:none;font-size:13px}
.back-link:hover{text-decoration:underline}
.ma-tag{display:inline-block;position:relative;padding:1px 6px;border-radius:10px;font-size:12px;font-weight:700;margin:1px 2px;background:var(--surface2);color:var(--muted)}
.ma-tag.up{background:rgba(255,77,79,.15);color:var(--up)}
.ma-tag.dn{background:rgba(25,195,125,.15);color:var(--down)}
/* [2026-11-23] 均线拆两列: 位置列=实心标签(5↑/5↓恒显示), 穿越列=描边标签(5↑/5↓仅当日穿越)。
   穿越标签靠描边框与位置列区分, 列头已标明"穿越", 标签本身不再写"穿"字。 */
.ma-tag .ma-n{display:inline-block}
.ma-xtag{display:inline-block;margin:1px 2px;padding:1px 5px;border:1px solid currentColor;border-radius:7px;font-size:12px;font-weight:800;line-height:1.15;white-space:nowrap}
.ma-xtag.up{color:var(--up)}
.ma-xtag.dn{color:var(--down)}
.bias{display:inline-block;padding:2px 10px;border-radius:12px;font-size:13px;font-weight:700}
.bias.bull{background:rgba(255,77,79,.18);color:var(--up)}
.bias.bear{background:rgba(25,195,125,.18);color:var(--down)}
.bias.flat{background:var(--surface2);color:var(--muted)}
.sq-gear{padding:6px 12px;background:var(--surface);border:1px solid var(--border);color:var(--accent);border-radius:6px;cursor:pointer;font-size:13px}
.sq-gear:hover{background:var(--surface2)}
.sq-conf-panel{display:none;position:fixed;left:0;top:0;right:0;bottom:0;background:rgba(0,0,0,.5);z-index:120;align-items:center;justify-content:center}
.sq-conf-box{background:var(--surface);border:1px solid var(--border);border-radius:10px;padding:18px;width:460px;max-width:92vw;max-height:86vh;overflow:auto}
.sq-conf-title{font-size:15px;font-weight:700;color:var(--accent);margin-bottom:12px;display:flex;justify-content:space-between;align-items:center}
.sq-conf-x{background:none;border:none;color:var(--muted);font-size:20px;cursor:pointer;line-height:1}
.sq-conf-sec{margin-bottom:14px}
.sq-conf-h{font-size:13px;color:var(--muted);margin-bottom:8px}
.sq-conf-chk{display:flex;gap:10px;flex-wrap:wrap}
.sq-conf-chk label{display:flex;align-items:center;gap:5px;font-size:13px;background:var(--surface2);border:1px solid var(--border);border-radius:8px;padding:6px 10px;cursor:pointer}
.sq-conf-act{display:flex;align-items:center;gap:12px;margin-top:6px}
.sq-conf-msg{font-size:12px;color:var(--muted)}
/* [2026-11-16] 多空标注按钮: 未标=灰空心星, 看多=红实心, 看空=绿实心 */
.sq-markcell{white-space:nowrap}
.sq-mk{background:none;border:none;cursor:pointer;font-size:17px;line-height:1;padding:0 3px;color:#44506b;transition:.12s}
.sq-mk:hover{transform:scale(1.18)}
.sq-mk.long.on{color:var(--up);text-shadow:0 0 7px rgba(255,77,79,.55)}
.sq-mk.short.on{color:var(--down);text-shadow:0 0 7px rgba(25,195,125,.55)}
/* [2026-11-16] 单表下交易所行标签: 视觉区分来源, 不隔离成多张表 */
.sq-ex-tag{display:inline-block;padding:1px 6px;border-radius:8px;font-size:11px;margin-left:5px;background:var(--surface2);color:var(--accent);border:1px solid var(--border)}
/* [2026-11-16] 标注筛选/排序栏: 仅看多/仅看空/已标注 + 标注优先排序开关 */
.sq-mf-tabs{display:flex;gap:6px;margin-bottom:14px;flex-wrap:wrap;align-items:center}
.sq-mf-tabs .lb{font-size:12px;color:var(--muted);margin-right:2px}
.sq-mf-tabs button{padding:5px 12px;background:var(--surface);border:1px solid var(--border);color:var(--muted);border-radius:14px;cursor:pointer;font-size:13px}
.sq-mf-tabs button.active{background:var(--accent);color:#05101c;border-color:var(--accent);font-weight:700}
.sq-mf-tabs button.sort-on{background:rgba(64,158,255,.18);color:var(--accent);border-color:var(--accent);font-weight:700}
.sq-none{display:none;padding:24px;text-align:center;color:var(--muted);background:var(--surface);border:1px dashed var(--border);border-radius:8px}
/* [2026-11-20] 列显示设置: 表头末尾齿轮 + 勾选面板; 按 body.sq-hide-<key> 隐藏对应列 */
.sq-colset-btn{cursor:pointer;user-select:none;color:var(--muted);font-size:13px;padding:0 4px;border-radius:4px}
.sq-colset-btn:hover{color:var(--accent);background:rgba(64,158,255,.1)}
.sq-colvis-panel{display:none;position:fixed;z-index:130;background:var(--surface);border:1px solid var(--border);border-radius:10px;padding:12px 14px;box-shadow:0 8px 28px rgba(0,0,0,.45);min-width:210px}
.sq-colvis-panel .sq-cv-title{font-size:13px;font-weight:700;color:var(--accent);margin-bottom:10px;display:flex;justify-content:space-between;align-items:center}
.sq-colvis-panel .sq-cv-x{cursor:pointer;color:var(--muted);font-size:17px;line-height:1;padding:0 3px}
.sq-colvis-panel .sq-cv-x:hover{color:var(--text)}
.sq-colvis-panel label{display:flex;align-items:center;gap:7px;font-size:12px;color:var(--text);padding:4px 2px;cursor:pointer}
.sq-colvis-panel label:hover{color:var(--accent)}
.sq-colvis-panel input[type=checkbox]{cursor:pointer;accent-color:var(--accent)}
.sq-colvis-panel .sq-cv-tip{font-size:11px;color:var(--muted);margin-top:8px;border-top:1px solid var(--border);padding-top:7px}
.sq-table .sq-colset-col{width:26px;text-align:center}
/* 隐藏列规则: [data-col] 打在每个 th/td 上, body 带 class 即自动隐藏 */
body.sq-hide-idx .sq-table [data-col="idx"],body.sq-hide-mark .sq-table [data-col="mark"],
body.sq-hide-name .sq-table [data-col="name"],body.sq-hide-update .sq-table [data-col="update"],
body.sq-hide-price .sq-table [data-col="price"],body.sq-hide-boll .sq-table [data-col="boll"],
body.sq-hide-oi0 .sq-table [data-col="oi0"],body.sq-hide-oi5 .sq-table [data-col="oi5"],
body.sq-hide-oi10 .sq-table [data-col="oi10"],body.sq-hide-oi55 .sq-table [data-col="oi55"],
body.sq-hide-pats .sq-table [data-col="pats"],body.sq-hide-ma .sq-table [data-col="ma"],
body.sq-hide-macross .sq-table [data-col="macross"],body.sq-hide-bias .sq-table [data-col="bias"]{display:none!important}
</style>
'''

_SQ_LIST_SCRIPT = '''
<script>
var sqCurEx='';       // 当前选中交易所(空=全部)。搜索/tab/标注筛选叠加生效, 互不覆盖。
var sqMarkFilter='';  // 标注筛选: '' 全部 | long 仅看多 | short 仅看空 | any 已标注(含两方向)
var sqSortTop=false;  // 标注优先排序: 看多(2) > 看空(1) > 未标注(0)
function sqRowPk(r){ return r.getAttribute('data-pk')||''; }
function sqRowWeight(r){
  var pk=sqRowPk(r); if(!pk) return 0;
  if(sqMarkHas(pk,'long')) return 2;
  if(sqMarkHas(pk,'short')) return 1;
  return 0;
}
function sqMarkMatch(r){
  if(!sqMarkFilter) return true;
  var pk=sqRowPk(r); if(!pk) return false;
  if(sqMarkFilter==='any') return sqMarkHas(pk,'long')||sqMarkHas(pk,'short');
  return sqMarkHas(pk,sqMarkFilter);
}
// [2026-11-16] 单表结构: 所有交易所品种在同一个 tbody。排序是【整页范围】的, 看多能排到全页最上。
function sqApply(){
  var q=document.getElementById('sqSearch').value.trim().toLowerCase();
  var tbody=document.getElementById('sqBody'); if(!tbody) return;
  var rows=Array.prototype.slice.call(tbody.querySelectorAll('tr'));
  // 整页重排: 标注优先时 看多>看空>未标注; 同权重按服务端原始序号; 关闭排序则纯按原始序号复原。
  rows.sort(function(a,b){
    if(sqSortTop){ var d=sqRowWeight(b)-sqRowWeight(a); if(d) return d; }
    return (parseInt(a.getAttribute('data-idx'),10)||0)-(parseInt(b.getAttribute('data-idx'),10)||0);
  });
  for(var k=0;k<rows.length;k++){
    tbody.appendChild(rows[k]);
    var c=rows[k].cells[0]; if(c) c.textContent=(k+1);   // 序号列始终 1..N 连续
  }
  var shown=0;
  for(var j=0;j<rows.length;j++){
    var r=rows[j];
    var exOk=!sqCurEx||r.getAttribute('data-group')===sqCurEx;   // 交易所按行过滤(不再整块隐藏)
    var t=(r.getAttribute('data-search')||r.textContent||'').toLowerCase();
    var show=exOk&&(!q||t.indexOf(q)>=0)&&sqMarkMatch(r);
    r.style.display=show?'':'none'; if(show) shown++;
  }
  var noneEl=document.getElementById('sqNone');
  if(noneEl) noneEl.style.display=shown?'none':'block';
  var cnt=document.getElementById('sqTotalCnt');
  if(cnt) cnt.textContent='显示 '+shown+' / '+rows.length+' 个品种';
}
function sqTextFilter(){ sqApply(); }
function sqEx(ex){
  sqCurEx=ex;
  var tabs=document.querySelectorAll('#sqExTabs button');
  for(var k=0;k<tabs.length;k++){ tabs[k].className=(tabs[k].getAttribute('data-ex')===ex)?'active':''; }
  sqApply();
}
function sqMarkFilterSet(f){
  sqMarkFilter=f; try{ sessionStorage.setItem('sqMarkFilter',f); }catch(e){}
  var bs=document.querySelectorAll('#sqMfTabs button[data-mf]');
  for(var k=0;k<bs.length;k++){ bs[k].className=(bs[k].getAttribute('data-mf')===f)?'active':''; }
  sqApply();
}
function sqSortToggle(){
  sqSortTop=!sqSortTop; try{ sessionStorage.setItem('sqSortTop',sqSortTop?'1':'0'); }catch(e){}
  var b=document.getElementById('sqSortBtn');
  if(b){ b.className=sqSortTop?'sort-on':''; b.textContent=sqSortTop?'✓ 标注优先排序':'↕ 标注优先排序'; }
  sqApply();
}
function sqRowGo(sym){ location.href='?symbol='+encodeURIComponent(sym); }
// ============ [2026-11-16] 多空标注: 短线量化写, 监控页星号同步 ============
// marks: {prod_key(SHFE.cu): ['long','short']}; 同一品种两方向可并存。localStorage 与监控页同源即时同步。
var SQ_VIEW_MARK_KEY='sq_viewmark_map';
var sqMarks={};
function sqMarkNorm(m){
  var o={};
  for(var k in m){ if(!Object.prototype.hasOwnProperty.call(m,k)) continue;
    var v=m[k];
    if(Object.prototype.toString.call(v)==='[object Array]') o[k]=v.slice();
    else if(v==='long'||v==='short') o[k]=[v];   // 兼容旧单值格式
  }
  return o;
}
try{ sqMarks=sqMarkNorm(JSON.parse(localStorage.getItem(SQ_VIEW_MARK_KEY)||'{}')||{}); }catch(e){ sqMarks={}; }
function sqMarkSaveLocal(){ try{ localStorage.setItem(SQ_VIEW_MARK_KEY, JSON.stringify(sqMarks)); }catch(e){} }
function sqMarkBcast(){ try{ localStorage.setItem(SQ_VIEW_MARK_KEY+'_ts', String(Date.now())); }catch(e){} }
function sqMarkHas(pk, s){ var v=sqMarks[pk]; return Object.prototype.toString.call(v)==='[object Array]' && v.indexOf(s)>=0; }
function sqSetMark(pk, side, ev){
  if(ev){ ev.stopPropagation(); if(ev.preventDefault) ev.preventDefault(); }
  var arr=sqMarks[pk]||[]; if(Object.prototype.toString.call(arr)!=='[object Array]') arr=[];
  var i=arr.indexOf(side);
  var on=(i<0);                       // 当前无该方向 -> 标注; 已有 -> 取消(两方向互不影响)
  if(on) arr.push(side); else arr.splice(i,1);
  if(arr.length) sqMarks[pk]=arr; else delete sqMarks[pk];
  sqMarkPaint(pk); sqMarkSaveLocal(); sqMarkBcast();
  sqApply();   // [2026-11-16] 标注变了: 立即按筛选/排序重算视图(取消后不该留在"仅看多"里)
  var x=new XMLHttpRequest(); x.open('POST', sqApiBase()+'api/viewmark', true);
  x.setRequestHeader('Content-Type','application/json');
  x.onreadystatechange=function(){
    if(x.readyState===4){ try{ var j=JSON.parse(x.responseText); if(j&&j.marks){ sqMarks=sqMarkNorm(j.marks); sqMarkSaveLocal(); sqPaintAll(); sqApply(); } }catch(e){} }
  };
  x.send(JSON.stringify({prod_key:pk, side:side, on:on}));
}
function sqMarkPaint(pk){
  var btns=document.querySelectorAll('.sq-mk[data-pk="'+pk+'"]');
  for(var i=0;i<btns.length;i++){
    var b=btns[i]; var s=b.getAttribute('data-side');
    b.className='sq-mk '+s+(sqMarkHas(pk,s)?' on':'');
  }
}
function sqPaintAll(){
  var btns=document.querySelectorAll('.sq-mk[data-pk]');
  for(var i=0;i<btns.length;i++){
    var b=btns[i]; var pk=b.getAttribute('data-pk'); var s=b.getAttribute('data-side');
    b.className='sq-mk '+s+(sqMarkHas(pk,s)?' on':'');
  }
}
(function(){
  // 服务端注入的权威 marks 覆盖 localStorage(防跨账号串数据), 兼容旧单值格式。
  try{ var inj=document.getElementById('sqMarksInit'); if(inj){ sqMarks=sqMarkNorm(JSON.parse(inj.textContent||'{}')||{}); } }catch(e){}
  sqMarkSaveLocal();
  sqPaintAll();   // data-pk/data-side 由下方注入脚本补齐后重绘; 首绘靠按钮自身 class
})();
(function(){
  // [2026-11-16] 恢复标注筛选/排序偏好(会话内)并首绘一次。
  try{ sqMarkFilter=sessionStorage.getItem('sqMarkFilter')||''; }catch(e){}
  try{ sqSortTop=sessionStorage.getItem('sqSortTop')==='1'; }catch(e){}
  var mbs=document.querySelectorAll('#sqMfTabs button[data-mf]');
  for(var k=0;k<mbs.length;k++){ mbs[k].className=(mbs[k].getAttribute('data-mf')===sqMarkFilter)?'active':''; }
  var sb=document.getElementById('sqSortBtn');
  if(sb){ sb.className=sqSortTop?'sort-on':''; sb.textContent=sqSortTop?'✓ 标注优先排序':'↕ 标注优先排序'; }
  sqApply();
})();
(function(){
  // 60s 自动刷新(可关, 状态记 sessionStorage)
  var box=document.getElementById('sqAuto');
  if(box){
    var on=sessionStorage.getItem('sqAuto')!=='0';
    box.checked=on;
    box.addEventListener('change',function(){ sessionStorage.setItem('sqAuto',box.checked?'1':'0'); });
    if(box.checked){ setTimeout(function(){ location.reload(); },60000); }
  }
})();
// ============ 均线位置 / 多空 判定(2026-11-10) ============
// 服务端在每行 <tr data-ma='[...]'> 预计算全集均线位置(above=MA在收盘价上方, cross=当日穿越),
// 此处按用户配置渲染; bias 单元格仍用 up(收盘>=MA) 口径, 两者勿混用。
var sqMaAll=[5,10,20,30,60,120,250];
var sqConf={display:[5,10,20,60], bias:[5,10,20,60]};
function sqApiBase(){
  var p=location.pathname; var i=p.indexOf('/shortquant');
  return i>=0 ? p.substring(0,i)+'/shortquant/' : '/shortquant/';
}
function sqLoadConf(){
  try{
    var x=new XMLHttpRequest(); x.open('GET', sqApiBase()+'api/conf', true);
    x.onreadystatechange=function(){ if(x.readyState===4 && x.status===200){ try{ var j=JSON.parse(x.responseText); if(j.conf) sqConf=j.conf; }catch(e){} sqRenderMa(); } };
    x.send();
  }catch(e){ sqRenderMa(); }
}
function sqRenderMa(){
  var rows=document.querySelectorAll('#sqList tbody tr');
  for(var i=0;i<rows.length;i++){
    var tr=rows[i]; var raw=tr.getAttribute('data-ma'); if(!raw) continue;
    var ma; try{ ma=JSON.parse(raw); }catch(e){ ma=[]; }
    var map={}; for(var k=0;k<ma.length;k++){ map[ma[k].p]=ma[k]; }
    var posCell=tr.querySelector('[data-col="ma"]');
    if(posCell){ var h=''; for(var d=0; d<sqConf.display.length; d++){ var p=sqConf.display[d]; var m=map[p];
      if(!m){ h+='<span class="ma-tag flat">'+p+'</span>'; continue; }
      // [2026-11-23 拆两列] 位置列只显示 5↑/5↓ 恒显标签
      var above=(typeof m.above==='boolean')?m.above:!m.up;   // 兼容旧快照
      var cls=above?'up':'dn'; var ar=above?'↑':'↓';
      h+='<span class="ma-tag '+cls+'" title="MA'+p+'在收盘价'+(above?'上方':'下方')+'"><span class="ma-n">'+p+'</span>'+ar+'</span>';
      }
      posCell.innerHTML=h||'<span class="s">—</span>'; }
    // [2026-11-24 最终裁定] 穿越列: 均线穿K线柱+MA趋势方向(mc_x), 不带"穿"字
    var xCell=tr.querySelector('[data-col="macross"]');
    if(xCell){ var xh=''; for(var d2=0; d2<sqConf.display.length; d2++){ var p2=sqConf.display[d2]; var m2=map[p2];
      if(!m2) continue;
      var mx=(typeof m2.mc_x==='string')?m2.mc_x:(m2.cross||'');  // 旧快照回落 cross
      if(mx==='up'||mx==='dn'){
        xh+='<span class="ma-xtag '+(mx==='up'?'up':'dn')+'" title="MA'+p2+'穿过K线柱，方向'+(mx==='up'?'向上':'向下')+'">'+p2+(mx==='up'?'↑':'↓')+'</span>'; }
      }
      xCell.innerHTML=xh||'<span class="s">—</span>'; }
    var biasCell=tr.querySelector('[data-col="bias"]');
    if(biasCell){ var ups=[],has=false;
      for(var b=0;b<sqConf.bias.length;b++){ var mm=map[sqConf.bias[b]]; if(mm){ ups.push(mm.up); has=true; } }
      // [2026-11-20 用户裁定] 多空只用符号: 多头红↑ / 空头绿↓ / 震荡灰横杠(不写字)
      var txt='<span class="s">—</span>';
      if(has){ if(ups.indexOf(false)<0) txt='<span class="bias bull">↑</span>'; else if(ups.indexOf(true)<0) txt='<span class="bias bear">↓</span>'; }
      biasCell.innerHTML=txt; }
  }
}
function sqBuildConf(){
  var dEl=document.getElementById('sqConfDisplay'), bEl=document.getElementById('sqConfBias');
  if(!dEl||!bEl) return;
  dEl.innerHTML=''; bEl.innerHTML='';
  for(var i=0;i<sqMaAll.length;i++){ var p=sqMaAll[i];
    var ld=document.createElement('label'); ld.innerHTML='<input type="checkbox" value="'+p+'" '+(sqConf.display.indexOf(p)>=0?'checked':'')+'> MA'+p; dEl.appendChild(ld);
    var lb=document.createElement('label'); lb.innerHTML='<input type="checkbox" value="'+p+'" '+(sqConf.bias.indexOf(p)>=0?'checked':'')+'> MA'+p; bEl.appendChild(lb);
  }
}
function sqOpenConf(){ sqBuildConf(); document.getElementById('sqConfPanel').style.display='flex'; }
function sqCloseConf(){ document.getElementById('sqConfPanel').style.display='none'; }
function sqSaveConf(){
  var dEl=document.getElementById('sqConfDisplay'), bEl=document.getElementById('sqConfBias');
  var disp=[],bias=[];
  var dc=dEl.querySelectorAll('input:checked'); for(var i=0;i<dc.length;i++) disp.push(parseInt(dc[i].value,10));
  var bc=bEl.querySelectorAll('input:checked'); for(var j=0;j<bc.length;j++) bias.push(parseInt(bc[j].value,10));
  if(!disp.length){ document.getElementById('sqConfMsg').textContent='请至少勾选一个显示均线'; return; }
  if(!bias.length){ bias=disp.slice(); }
  var payload=JSON.stringify({display:disp,bias:bias});
  var x=new XMLHttpRequest(); x.open('POST', sqApiBase()+'api/conf', true); x.setRequestHeader('Content-Type','application/json');
  x.onreadystatechange=function(){ if(x.readyState===4){ try{ var j=JSON.parse(x.responseText); if(j.conf) sqConf=j.conf; }catch(e){} sqRenderMa(); document.getElementById('sqConfMsg').textContent='已保存'; setTimeout(sqCloseConf,400); } };
  x.send(payload);
}
sqLoadConf();
// ========== [2026-11-20] 列表列显示设置(按账号持久化, 即时生效) ==========
var SQ_COLS=[{k:'idx',t:'序号'},{k:'mark',t:'标注'},{k:'name',t:'合约名称/交易所'},{k:'update',t:'更新时间'},
  {k:'price',t:'最新价格'},{k:'boll',t:'BOLL(上/中/下)'},{k:'oi0',t:'当日仓/量'},
  {k:'oi5',t:'5日均仓/量'},{k:'oi10',t:'10日均仓/量'},{k:'oi55',t:'55日均仓/量'},
  {k:'pats',t:'技术形态'},{k:'ma',t:'均线位置(上/下)'},{k:'macross',t:'均线穿越(穿柱)'},{k:'bias',t:'多空'}];
var SQ_COL_VISIBLE=[];
// [2026-11-23] 新增 macross 列: 老账号已存配置里没有此 key, 首次加载补上(默认可见),
// 用 localStorage 标记只补一次 —— 用户后续主动取消该列时不会被再次覆盖。
var SQ_NEW_COLS=['macross'];
function sqMigrateNewCols(cols){
  var mark='sqColMigrated';
  var done; try{ done=localStorage.getItem(mark)||''; }catch(e){ done=''; }
  var added=false;
  SQ_NEW_COLS.forEach(function(k){ if(done.indexOf(k)<0 && cols.indexOf(k)<0){ cols.push(k); added=true; } });
  if(added){
    SQ_NEW_COLS.forEach(function(k){ if(done.indexOf(k)<0) done+=(done?',':'')+k; });
    try{ localStorage.setItem(mark,done); }catch(e){}
  }
  return cols;
}
function sqApplyColVis(){
  var allOn=SQ_COL_VISIBLE.length===0;
  SQ_COLS.forEach(function(c){
    var on=allOn||SQ_COL_VISIBLE.indexOf(c.k)>=0;
    if(on) document.body.classList.remove('sq-hide-'+c.k);
    else document.body.classList.add('sq-hide-'+c.k);
  });
}
function sqEnsureColvisPanel(){
  if(document.getElementById('sqColvisPanel')) return;
  var d=document.createElement('div'); d.id='sqColvisPanel'; d.className='sq-colvis-panel';
  d.innerHTML='<div class="sq-cv-title"><span>列显示设置</span><span class="sq-cv-x" onclick="sqCloseColVis()">×</span></div>'
    +'<div id="sqCvList"></div><div class="sq-cv-tip">勾选即时生效并自动保存（按账号）</div>';
  document.body.appendChild(d);
}
function sqBuildColvisPanel(){
  sqEnsureColvisPanel();
  var box=document.getElementById('sqCvList'); box.innerHTML='';
  SQ_COLS.forEach(function(c){
    var lab=document.createElement('label');
    var on=(SQ_COL_VISIBLE.length===0)||(SQ_COL_VISIBLE.indexOf(c.k)>=0);
    lab.innerHTML='<input type="checkbox" value="'+c.k+'"'+(on?' checked':'')+'>'+c.t;
    var cb=lab.querySelector('input');
    cb.addEventListener('change', function(){ sqToggleCol(c.k, cb.checked); });
    box.appendChild(lab);
  });
}
function sqToggleCol(k, on){
  var set={}; var allOn=SQ_COL_VISIBLE.length===0;
  if(allOn){ SQ_COLS.forEach(function(c){ set[c.k]=true; }); }
  else { (SQ_COL_VISIBLE||[]).forEach(function(x){ set[x]=true; }); }
  if(on) set[k]=true; else delete set[k];
  var next=SQ_COLS.filter(function(c){ return set[c.k]; }).map(function(c){ return c.k; });
  if(!next.length){ set[k]=true; next=[k]; var cb=document.querySelector('#sqCvList input[value="'+k+'"]'); if(cb) cb.checked=true; }
  SQ_COL_VISIBLE=next;
  sqApplyColVis();
  fetch(sqApiBase()+'api/colvisible',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({cols:next})}).catch(function(){});
}
function sqOpenColVis(ev){
  if(ev){ ev.stopPropagation(); }
  sqBuildColvisPanel();
  var btn=ev&&ev.currentTarget;
  var panel=document.getElementById('sqColvisPanel'); panel.style.display='block';
  if(btn){ var r=btn.getBoundingClientRect();
    var left=Math.min(r.left, window.innerWidth-230); if(left<8) left=8;
    var top=r.bottom+6; if(top+panel.offsetHeight>window.innerHeight-8) top=Math.max(8,r.top-panel.offsetHeight-6);
    panel.style.left=left+'px'; panel.style.top=top+'px';
  }else{ panel.style.left='40%'; panel.style.top='30%'; }
}
function sqCloseColVis(){ var p=document.getElementById('sqColvisPanel'); if(p) p.style.display='none'; }
function sqLoadColVis(){
  fetch(sqApiBase()+'api/colvisible').then(function(r){return r.json();}).then(function(d){
    if(d&&d.ok&&Array.isArray(d.cols)){ SQ_COL_VISIBLE=sqMigrateNewCols(d.cols.slice()); }
    sqApplyColVis();
  }).catch(function(){ sqApplyColVis(); });
}
sqLoadColVis();
document.addEventListener('click', function(e){
  var p=document.getElementById('sqColvisPanel');
  if(p && p.style.display==='block' && !p.contains(e.target) && !(e.target.classList&&e.target.classList.contains('sq-colset-btn'))) p.style.display='none';
});
</script>
'''


def _fmt(v, nd=2):
    if v is None:
        return "—"
    try:
        return f"{v:.{nd}f}"
    except Exception:
        return str(v)


# ==================== 期货列表 ====================

_CFFEX_FUT = {
    "IC": "中证500", "IF": "沪深300", "IH": "上证50", "IM": "中证1000",
    "T": "10年国债", "TF": "5年国债", "TL": "30年国债", "TS": "2年国债",
}


def _clean_prod_name(exchange, pc, raw):
    """品种中文名：优先内置 PROD_NAME，其次中金所期货映射，最后去掉 product_name 尾随月份数字。"""
    key = f"{exchange}.{pc}"
    if key in futures_db.PROD_NAME:
        return futures_db.PROD_NAME[key]
    if exchange == "CFFEX" and pc in _CFFEX_FUT:
        return _CFFEX_FUT[pc]
    import re
    cleaned = re.sub(r"\d+$", "", raw or "")
    return cleaned or pc


def list_futures_products():
    """从 t_futures_expiry 取 distinct 品种，按交易所分组，生成连续主力合约符号 KQ.m@<exchange>.<product_code>。"""
    try:
        conn = futures_db.get_connection()
    except Exception as e:
        print(f"[短线量化-列表] 连接失败: {e}")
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
        g = grouped.setdefault(exchange, {"name": ex_name or exchange, "items": {}})
        if pc not in g["items"]:
            g["items"][pc] = _clean_prod_name(exchange, pc, pname)

    out = []
    for ex in order:
        if ex in grouped:
            items = sorted(grouped[ex]["items"].items(), key=lambda kv: kv[1])
            out.append((ex, grouped[ex]["name"], [
                {"code": pc, "name": nm, "symbol": f"KQ.m@{ex}.{pc}"} for pc, nm in items
            ]))
    for ex in grouped:
        if ex not in order:
            items = sorted(grouped[ex]["items"].items(), key=lambda kv: kv[1])
            out.append((ex, grouped[ex]["name"], [
                {"code": pc, "name": nm, "symbol": f"KQ.m@{ex}.{pc}"} for pc, nm in items
            ]))
    return out


def shortquant_tabbar(active):
    """底部导航：期货列表（点击回到列表页）。"""
    cls = "active" if active == "list" else ""
    return f'<div class="opt-tabbar"><a class="{cls}" href="?">期货列表</a></div>'


def _cell_dir(value, d, nd=1):
    """数值+方向箭头单元格: <span class="up">3456.0 ↑</span>。"""
    if value is None:
        return "—"
    arrow = {"up": "↑", "dn": "↓", "flat": "→"}.get(d, "")
    cls = {"up": "up", "dn": "dn", "flat": "flat"}.get(d, "flat")
    return f'<span class="{cls}">{_fmt(value, nd)}{(" " + arrow) if arrow else ""}</span>'


_BOLL_ARROW = {"up": ("↑", "up", "上行"), "dn": ("↓", "dn", "下行"),
               "flat": ("→", "flat", "走平"), "": ("—", "flat", "无数据")}


def _cell_boll(r):
    """BOLL 上/中/下轨方向: 三箭头合并一列, 不显示数值(2026-11-09 用户裁定)。

    [2026-11-20] "上上下"(上↑中↑下↓) / "上下下"(上↑中↓下↓) = 上轨向上+下轨向下+
    中轨非走平(布林张口/多头排列) -> 三箭头加粗强调(boll-hot, 与监控页 fk-boll-hot 同需求)。
    """
    dirs = {}
    for key, tag in (("bup", "上轨"), ("bmid", "中轨"), ("blw", "下轨")):
        dirs[key] = r.get(key + "_dir") or ""
    hot = (dirs["bup"] == "up" and dirs["blw"] == "dn"
           and dirs["bmid"] in ("up", "dn"))
    out = []
    for key, tag in (("bup", "上轨"), ("bmid", "中轨"), ("blw", "下轨")):
        arrow, cls, desc = _BOLL_ARROW.get(dirs[key], ("—", "flat", ""))
        span_cls = cls + (" boll-hot" if hot else "")
        out.append('<span class="%s" title="BOLL%s%s">%s</span>' % (span_cls, tag, desc, arrow))
    return '<span class="boll-dirs">' + " ".join(out) + "</span>"


def _cell_price(r):
    """最新价 + 紧贴右侧的涨跌幅, 红涨绿跌(期货监控同款口径)。

    [2026-11-09] 用户裁定: 实际增减值不直接显示, 悬浮现价才显示, 且悬浮内容同样
    红涨绿跌。原生 title 是系统样式、无法上色, 故改用页面自己的 CSS 悬浮层:
    data-tip 存点数, data-dir 决定颜色(见 _SQ_STYLE 的 .px:hover::after)。
    列表常显内容只剩 价格 + 涨幅%; 涨跌幅算不出时显示灰色 —, 不留空白。
    """
    p = r.get("price")
    if p is None:
        return "—"
    pct, chg = r.get("chg_pct"), r.get("chg")
    cls, pct_txt = "flat", "—"
    if pct is not None:
        cls = "up" if pct > 0 else ("dn" if pct < 0 else "flat")
        pct_txt = ("+" if pct > 0 else "") + _fmt(pct, 2) + "%"
    tip = ("涨跌 %s%s" % ("+" if chg > 0 else "", _fmt(chg, 2))
           if chg is not None else "涨跌 —")
    # 悬浮层颜色跟点数本身走(与涨幅%解耦, 避免两个口径极端情况下不一致)
    tip_dir = "flat" if not chg else ("up" if chg > 0 else "dn")
    return ('<span class="px" data-dir="%s" data-tip="%s">%s</span> '
            '<span class="chg %s">%s</span>' % (
                tip_dir, html.escape(tip, quote=True), _fmt(p, 2), cls, pct_txt))


def _cell_oi_vol(o, v):
    """仓/量上下分数单元格 [2026-11-23 用户需求]: 持仓在上(分子)、成交量在下(分母),
    中间横线分隔, 像分数一样。两行都撑满单元格宽度, 横线取分子下边框整宽。"""
    if o is None and v is None:
        return "—"
    return (f'<span class="oi-frac"><span class="oi-num">{_fmt_vol(o)}</span>'
            f'<span class="oi-den">{_fmt_vol(v)}</span></span>')


def _dedup_pats(pats):
    """[2026-11-10 用户裁定] 技术形态徽章去重(展示层双保险之一): 同类形态多次触发只保留
    【最后一次】, 并保持事件发生顺序 —— 最右侧徽章恒为「当前状态」。

    主防线是窗口收窄(_PAT_CROSS_WIN=0, MACD 只判今日末根 -> 当日最多一个交叉); 本函数
    作为兜底幂等层: 渲染处调用保证【未重启时旧快照】也立即生效, 并对背离等仍走近期窗口的
    形态提供去重。ta_patterns.analyze() 的完整事件清单(K线图标注)逐字不变。
    """
    if not pats:
        return []
    last_pos = {}
    for i, p in enumerate(pats):
        last_pos[p] = i
    return [p for i, p in enumerate(pats) if last_pos[p] == i]


def _cell_pats(pats):
    """技术形态徽章(红=多头口径 / 绿=空头口径):
      红: MACD金叉、KDJ金叉、底背离、BOLL下轨(触下轨=超跌反弹, 监控 side=long)
      绿: MACD死叉、KDJ死叉、顶背离、BOLL上轨(触上轨=超买回落, 监控 side=short)
    渲染层再去重一次(旧快照/外部直接调用也能拿到去重结果)。"""
    pats = _dedup_pats(pats or [])
    if not pats:
        return '<span class="s">—</span>'
    out = []
    for p in pats:
        cls = "bull" if ("金叉" in p or "底背离" in p or "BOLL下轨" in p) else "bear"
        out.append(f'<span class="pat {cls}">{html.escape(p)}</span>')
    return "".join(out)


def _build_list_html():
    """期货品种行式列表页: 按交易所分组表格 + 搜索/交易所 tab + 60s 自动刷新。
    数据全部来自后台快照 _LIST_SNAP(请求路径零计算零 HTTP)。"""
    global _LIST_VIEW_TS
    _LIST_VIEW_TS = time.time()
    _ensure_snap_thread()

    groups, src_label = _pool_groups(allow_refresh=False)   # [2026-11-17 P0] 页面只读缓存, 不查库
    with _SNAP_LOCK:
        snap = dict(_LIST_SNAP)
    snap_ts = _LIST_SNAP_TS

    ex_tabs = '<button data-ex="" onclick="sqEx(\'\')" class="active">全部</button>'
    for ex, name, _ in groups:
        ex_tabs += f'<button data-ex="{html.escape(ex)}" onclick="sqEx(\'{ex}\')">{html.escape(name)}</button>'

    _sync_main_underlying_now()           # [2026-11-19] 请求路径同步刷主连真主力, 首屏即最新主力码
    cmap = _contract_short_map()          # 名字后的"对应码": 与期货监控合约列 sub 同源
    marks = _load_viewmarks(_sq_conf_owner())   # [2026-11-16] 当前账号多空标注 {SHFE.cu: ['long','short'] 可双向并存}
    # [2026-11-16] 单表结构: 所有交易所品种铺平到同一个 tbody, 交易所仅作行标签区分。
    # 这样标注优先排序是整页范围(看多能排到全页最上), 不再被分组 table 切割。
    all_rows = [(ex, name, it) for ex, name, items in groups for it in items]
    rows_html = ""
    total_rows = 0
    for ex, name, it in all_rows:
        total_rows += 1
        i = total_rows
        r = snap.get(it["symbol"])
        if r is None:
            r = {"symbol": it["symbol"], "name": it["name"], "update": "",
                 "price": None, "chg": None, "chg_pct": None,
                 "ma20": None, "ma20_dir": "", "ma60": None, "ma60_dir": "",
                 "bup": None, "bup_dir": "", "bmid_dir": "", "blw": None, "blw_dir": "",
                 "vol_now": None, "oi_now": None, "vol5": None, "vol10": None, "vol55": None,
                 "oi5": None, "oi10": None, "oi55": None, "pats": [], "ma": [], "note": "快照预热中…"}
        sym_attr = html.escape(it["symbol"], quote=True)
        # 名字后面用"对应的码": 临期合约短码(与期货监控同源), 郑商所统一 4 位年月;
        # 主连全码保留在 title 与 data-search(悬停可查/搜索可命中), 行点击仍走主连 symbol。
        code_disp = cmap.get(("%s.%s" % (ex, it["code"])).upper()) or it["code"]
        raw_name = r.get("name") or it["name"]
        name_disp = html.escape(raw_name)
        search_attr = html.escape("%s %s %s %s" % (raw_name, code_disp, it["symbol"], name), quote=True)
        ma_json = json.dumps(r.get("ma") or [], ensure_ascii=False)
        # [2026-11-16] 多空标注: prod_key=ex.code(SHFE.cu), 与监控页 fkSubPrefix 同口径(不 upper)
        prod_key = "%s.%s" % (ex, it["code"])
        pk_attr = html.escape(prod_key, quote=True)
        cur_marks = marks.get(prod_key) or []   # [2026-11-16] 方向数组, 可同时含 long+short
        long_on = ("long" in cur_marks) if isinstance(cur_marks, (list, tuple)) else (cur_marks == "long")
        short_on = ("short" in cur_marks) if isinstance(cur_marks, (list, tuple)) else (cur_marks == "short")
        mark_td = (
            f'<td class="sq-markcell" data-col="mark">'
            f'<button type="button" data-pk="{pk_attr}" data-side="long" class="sq-mk long{" on" if long_on else ""}" title="标注看多(红★), 监控金叉同步红★; 两方向可同时标, 再点取消" onclick="sqSetMark(\'{pk_attr}\',\'long\',event)">★</button>'
            f'<button type="button" data-pk="{pk_attr}" data-side="short" class="sq-mk short{" on" if short_on else ""}" title="标注看空(绿★), 监控死叉同步绿★; 两方向可同时标, 再点取消" onclick="sqSetMark(\'{pk_attr}\',\'short\',event)">★</button>'
            f'</td>'
        )
        # [2026-11-16] 交易所作为行标签(单表下仍可区分来源), data-group 供交易所 tab 按行过滤。
        ex_tag = f'<span class="sq-ex-tag" data-ex="{html.escape(ex, quote=True)}">{html.escape(name)}</span>'
        rows_html += (
            f'<tr title="点击查看短线量化详情" data-group="{html.escape(ex, quote=True)}" data-search="{search_attr}"'
            f' data-ma=\'{ma_json}\''
            f' data-pk="{pk_attr}" data-idx="{i}"'   # [2026-11-16] 标注筛选/排序用: 品种键 + 整页唯一原始序号
            f' onclick="sqRowGo(\'{sym_attr}\')">'
            f'<td data-col="idx">{i}</td>'
            + mark_td +
            f'<td data-col="name" class="left"><span class="nm">{name_disp}</span>'
            f' <span class="code" title="{sym_attr}">{html.escape(code_disp)}</span> {ex_tag}</td>'
            f'<td data-col="update">{html.escape(r.get("update") or "—")}</td>'
            f'<td data-col="price">{_cell_price(r)}</td>'
            f'<td data-col="boll">{_cell_boll(r)}</td>'
            f'<td data-col="oi0">{_cell_oi_vol(r.get("oi_now"), r.get("vol_now"))}</td>'
            f'<td data-col="oi5">{_cell_oi_vol(r.get("oi5"), r.get("vol5"))}</td>'
            f'<td data-col="oi10">{_cell_oi_vol(r.get("oi10"), r.get("vol10"))}</td>'
            f'<td data-col="oi55">{_cell_oi_vol(r.get("oi55"), r.get("vol55"))}</td>'
            f'<td data-col="pats">{_cell_pats(r.get("pats") or [])}{"<br>" if r.get("pats") and r.get("note") else ""}'
            f'<span class="s">{html.escape(r.get("note") or "")}</span></td>'
            f'<td class="sq-ma" data-col="ma">{_cell_ma_pos(r, _MA_DEFAULT_DISPLAY)}</td>'
            f'<td class="sq-ma" data-col="macross">{_cell_ma_cross(r, _MA_DEFAULT_DISPLAY)}</td>'
            f'<td class="sq-bias" data-col="bias">{_cell_bias(r, _MA_DEFAULT_BIAS)}</td>'
            f'<td class="sq-colset-col"></td>'
            f'</tr>'
        )

    # [2026-11-16] 单一表格: 唯一 tbody#sqBody, 排序/筛选由 JS 在整页范围重排。
    tables_html = (
        f'<span class="sq-meta" id="sqTotalCnt">显示 {total_rows} / {total_rows} 个品种</span>'
        '<table class="sq-table"><thead><tr>'
        '<th data-col="idx">序号</th><th data-col="mark" title="看多=红★/看空=绿★, 点击标注, 监控页同向信号同步显示星号">标注</th><th data-col="name" class="left">合约名称 / 交易所</th><th data-col="update">更新时间</th><th data-col="price">最新价格</th>'
        '<th data-col="boll">BOLL(上/中/下)</th>'
        '<th data-col="oi0">当日 仓/量</th><th data-col="oi5">5日均 仓/量</th><th data-col="oi10">10日均 仓/量</th><th data-col="oi55">55日均 仓/量</th>'
        '<th data-col="pats">技术形态</th><th data-col="ma" title="5↑=MA在收盘价上方，5↓=在下方；4个周期恒显示">均线位置(上/下)</th><th data-col="macross" title="均线穿过K线柱时显示：5↑=MA向上走(上穿)，5↓=MA向下走(下穿)；无穿柱不显示">均线穿越(穿柱)</th><th data-col="bias">多空</th>'
        '<th class="sq-colset-col" title="列显示设置"><span class="sq-colset-btn" onclick="sqOpenColVis(event)">⚙</span></th>'
        f'</tr></thead><tbody id="sqBody">{rows_html}</tbody></table>'
    )

    if snap_ts:
        snap_label = "快照 %s" % time.strftime("%H:%M:%S", time.localtime(snap_ts))
    else:
        total_pool = sum(len(items) for _, _, items in groups)
        snap_label = ("预热中 %d/%d(盘中进程繁忙, 首轮约数分钟)" % (len(snap), total_pool)) if snap else "预热中(首轮约数分钟)"
    doc = _OPT_SPECIAL_STYLE + _SQ_STYLE + _MINI_SCRIPT
    doc += '<!DOCTYPE html><html lang="zh"><head><meta charset="UTF-8"><title>短线量化 - 期货列表</title></head><body>'
    doc += '<div class="opt-page">'
    doc += '<div class="page-title">短线量化</div>'
    doc += '<div class="page-sub">主连日K口径 · 品种范围: %s · 点击行查看行情识别与入场信号详情</div>' % html.escape(src_label)
    doc += ('<div class="sq-search"><input id="sqSearch" placeholder="搜索品种名称或代码，如 沪铜 / cu" oninput="sqTextFilter()">'
            '<label class="sq-meta"><input type="checkbox" id="sqAuto"> 60秒自动刷新</label>'
            '<button type="button" class="sq-gear" onclick="sqOpenConf()">⚙ 均线/多空设置</button>'
            f'<span class="sq-meta">{html.escape(snap_label)}</span></div>')
    doc += f'<div class="sq-ex-tabs" id="sqExTabs">{ex_tabs}</div>'
    # [2026-11-16] 多空标注条件查询: 仅看多/仅看空/已标注 + 标注优先排序(与搜索/tab 叠加)
    doc += ('<div class="sq-mf-tabs" id="sqMfTabs">'
            '<span class="lb">标注筛选：</span>'
            '<button type="button" data-mf="" onclick="sqMarkFilterSet(\'\')">全部</button>'
            '<button type="button" data-mf="long" onclick="sqMarkFilterSet(\'long\')">仅看多</button>'
            '<button type="button" data-mf="short" onclick="sqMarkFilterSet(\'short\')">仅看空</button>'
            '<button type="button" data-mf="any" onclick="sqMarkFilterSet(\'any\')">已标注</button>'
            '<button type="button" id="sqSortBtn" onclick="sqSortToggle()">↕ 标注优先排序</button>'
            '</div>')
    doc += '''
    <div id="sqConfPanel" class="sq-conf-panel">
      <div class="sq-conf-box">
        <div class="sq-conf-title">均线 / 多空 设置<button type="button" class="sq-conf-x" onclick="sqCloseConf()">×</button></div>
        <div class="sq-conf-sec"><div class="sq-conf-h">显示均线（红=站上/上穿，绿=跌破/下穿）</div><div id="sqConfDisplay" class="sq-conf-chk"></div></div>
        <div class="sq-conf-sec"><div class="sq-conf-h">参与多空判定的均线（全部站上=多头，全部跌破=空头）</div><div id="sqConfBias" class="sq-conf-chk"></div></div>
        <div class="sq-conf-act"><button type="button" class="btn" onclick="sqSaveConf()">保存</button><span id="sqConfMsg" class="sq-conf-msg"></span></div>
      </div>
    </div>
    '''
    doc += f'<script type="application/json" id="sqMarksInit">{json.dumps(marks, ensure_ascii=False)}</script>'
    doc += '<div id="sqNone" class="sq-none">没有符合当前筛选条件的品种（可切换标注筛选 / 交易所 / 清空搜索）</div>'
    doc += f'<div id="sqList">{tables_html}</div>'
    if not total_rows:
        doc += '<div class="empty">品种池为空(模板未勾选品种且主连未就绪)，请稍后刷新</div>'
    doc += '</div>'
    doc += shortquant_tabbar("list")
    doc += _SQ_LIST_SCRIPT
    doc += '</body></html>'
    return doc


def _build_detail_html(symbol, result, error):
    """短线量化详情页：深色主题，复用期权模块视觉。"""
    back = '<a class="back-link" href="?">← 返回期货列表</a>'
    if error:
        body = f'<div class="card"><div class="empty">{html.escape(str(error))}</div></div>'
    elif result is None:
        body = '<div class="card"><div class="empty">输入合约代码后点击查询</div></div>'
    elif not result.get("ok"):
        body = f'<div class="card"><div class="empty">{html.escape(result.get("error", "未知错误"))}</div></div>'
    else:
        # 综合摘要
        overall = result.get("overall", "neutral")
        overall_label = result.get("overall_label", "无明确方向")
        score = result.get("score", {})
        price = result.get("current_price")
        conditions = result.get("conditions", [])
        signals = result.get("signals", [])
        elapsed = result.get("elapsed_ms", 0)

        summary_html = f'''
        <div class="card">
          <div class="summary">
            <div class="item"><div class="label">合约</div><div class="value">{html.escape(symbol)}</div></div>
            <div class="item"><div class="label">最新价</div><div class="value">{_fmt(price)}</div></div>
            <div class="item"><div class="label">综合方向</div><div class="value {overall}">{html.escape(overall_label)}</div></div>
            <div class="item"><div class="label">条件投票</div><div class="value">多{score.get('bull',0)} / 空{score.get('bear',0)} / 中{score.get('neutral',0)}</div></div>
            <div class="item"><div class="label">耗时</div><div class="value">{elapsed:.1f}ms</div></div>
          </div>
        </div>
        '''

        # 条件识别表
        cond_rows = []
        for c in conditions:
            d = c.get("direction", "neutral")
            badge = f'<span class="badge {d}">{"多头" if d=="bull" else ("空头" if d=="bear" else "中性")}</span>'
            cond_rows.append(
                f'<tr><td class="left">{html.escape(c.get("name",""))}</td>'
                f'<td>{html.escape(c.get("timeframe",""))}</td>'
                f'<td>{badge}</td>'
                f'<td class="left">{html.escape(c.get("detail",""))}</td></tr>'
            )
        conditions_html = f'''
        <div class="card">
          <h2>一、短线行情识别量化条件</h2>
          <table class="opt-table"><thead><tr><th class="left">条件维度</th><th>时间级别</th><th>方向</th><th class="left">说明</th></tr></thead><tbody>{''.join(cond_rows)}</tbody></table>
        </div>
        '''

        # 入场信号表：始终展示 4 行，触发给数据，未触发显示未触发及原因
        sig_rows = []
        all_types = ["突破入场", "回调入场", "动量入场", "开盘区间突破"]
        triggered_types = {s["type"] for s in signals}
        no_signal_reason = "综合方向不明或当前条件未满足" if overall == "neutral" else f"当前整体{overall_label}，暂无匹配该类型的入场条件"
        for t in all_types:
            if t in triggered_types:
                s = next(x for x in signals if x["type"] == t)
                d = s.get("direction", "bull")
                sig_rows.append(
                    f'<tr><td class="left">{html.escape(t)}</td>'
                    f'<td><span class="badge {d}">{"多" if d=="bull" else "空"}</span></td>'
                    f'<td class="signal-yes">已触发</td>'
                    f'<td>{html.escape(s.get("position_ratio",""))}</td>'
                    f'<td>{_fmt(s.get("entry_price"))}</td>'
                    f'<td>{_fmt(s.get("stop_loss"))}</td>'
                    f'<td class="left">{html.escape(s.get("reason",""))}<br><span class="note">止损：{html.escape(s.get("stop_desc",""))}</span></td></tr>'
                )
            else:
                sig_rows.append(
                    f'<tr><td class="left">{html.escape(t)}</td><td>—</td><td class="signal-no">未触发</td>'
                    f'<td>—</td><td>—</td><td>—</td><td class="left note">{html.escape(no_signal_reason)}</td></tr>'
                )
        signals_html = f'''
        <div class="card">
          <h2>二、短线入场点量化选择</h2>
          <table class="opt-table"><thead><tr><th class="left">入场类型</th><th>方向</th><th>状态</th><th>仓位</th><th>入场价</th><th>止损</th><th class="left">说明</th></tr></thead><tbody>{''.join(sig_rows)}</tbody></table>
        </div>
        '''

        body = summary_html + conditions_html + signals_html

    doc = _OPT_SPECIAL_STYLE + _SQ_STYLE + _MINI_SCRIPT
    doc += '<!DOCTYPE html><html lang="zh"><head><meta charset="UTF-8"><title>短线量化 - ' + html.escape(symbol) + '</title></head><body>'
    doc += '<div class="opt-page">'
    doc += '<div class="page-title">短线量化</div>'
    doc += '<div class="page-sub">基于日线 / 30分钟 / 5分钟 K 线的短线行情识别与入场信号</div>'
    doc += back
    doc += '<form method="get" action="?" style="display:flex;gap:8px;margin-bottom:14px">'
    doc += f'<input type="text" name="symbol" value="{html.escape(symbol)}" placeholder="输入合约代码，如 KQ.m@SHFE.cu" style="flex:1;padding:8px 12px;background:#0d1424;border:1px solid var(--border);color:var(--text);border-radius:6px">'
    doc += '<button type="submit" class="btn">查询</button>'
    doc += '</form>'
    doc += body
    doc += '</div>'
    doc += shortquant_tabbar("detail")
    doc += '</body></html>'
    return doc


# ==================== Flask 路由 ====================

def short_quant_page():
    """HTML 页面入口：无 symbol 显示期货列表，有 symbol 显示短线量化详情。"""
    symbol = request.args.get("symbol", "").strip()
    if not symbol:
        # [2026-11-16] 禁缓存: 标注脚本迭代后刷新即拿新版, 避免旧脚本缓存导致取消等异常。
        _resp = make_response(_build_list_html())
        _resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        _resp.headers["Pragma"] = "no-cache"
        _resp.headers["Expires"] = "0"
        return _resp

    slot = _get_slot()
    result = None
    error = ""
    if slot is None:
        error = "默认账户行情未就绪"
    else:
        try:
            result = evaluate_short_term(symbol, slot)
        except Exception as e:
            error = f"评估异常: {e}"

    return _build_detail_html(symbol, result, error)


def api_short_quant_signal():
    """JSON API 入口。"""
    symbol = request.args.get("symbol", "").strip()
    if not symbol:
        return jsonify({"ok": False, "error": "缺少 symbol 参数"}), 400

    slot = _get_slot()
    if slot is None:
        return jsonify({"ok": False, "error": "默认账户行情未就绪"}), 503

    result = evaluate_short_term(symbol, slot)
    if not result.get("ok"):
        return jsonify(result), 503
    return jsonify(result)


def api_short_quant_colvisible():
    """[2026-11-20] 短线量化列表列显示配置: GET 读取, POST 保存(按账号隔离)。"""
    try:
        from services import col_visible as _cv
        owner = _cv.current_owner()
        if request.method == "POST":
            data = request.get_json(force=True, silent=True) or {}
            keys = data.get("cols") if isinstance(data, dict) else None
            _cv.save_visible(owner, "shortquant", keys or [])
            return jsonify({"ok": True, "cols": _cv.load_visible(owner, "shortquant"), "owner": owner})
        return jsonify({"ok": True, "cols": _cv.load_visible(owner, "shortquant"), "owner": owner})
    except Exception as e:
        return jsonify({"ok": False, "cols": [], "error": str(e)}), 500


def api_short_quant_conf():
    """短线量化均线/多空配置: GET 读取(按账号), POST 保存。无令牌回落 'local'。"""
    owner = _sq_conf_owner()
    if request.method == "POST":
        try:
            data = request.get_json(force=True, silent=True) or {}
        except Exception:
            data = {}
        _save_sq_conf(owner, data or {})
        return jsonify({"ok": True, "conf": _load_sq_conf(owner), "owner": owner})
    return jsonify({"ok": True, "conf": _load_sq_conf(owner), "owner": owner})


def register_routes(app, slots, default_key, get_slot=None):
    """由 main.py 在启动时调用，注入 Slot 与默认账户。"""
    global _SLOTS, _DEFAULT_KEY, _GET_SLOT
    _SLOTS = slots
    _DEFAULT_KEY = default_key
    _GET_SLOT = get_slot

    app.add_url_rule("/shortquant", view_func=short_quant_page, methods=["GET"])
    app.add_url_rule("/shortquant/api/signal", view_func=api_short_quant_signal, methods=["GET"])
    app.add_url_rule("/shortquant/api/conf", view_func=api_short_quant_conf, methods=["GET", "POST"])
    app.add_url_rule("/shortquant/api/colvisible", view_func=api_short_quant_colvisible, methods=["GET", "POST"])
    app.add_url_rule("/shortquant/api/viewmark", view_func=api_short_quant_viewmark, methods=["GET", "POST"])
    _ensure_snap_thread()
    print("[短线量化] 路由已注册: /shortquant, /shortquant/api/signal, /shortquant/api/viewmark")
