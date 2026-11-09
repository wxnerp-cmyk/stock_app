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
import threading
import traceback
from datetime import datetime
from typing import Dict, List, Optional, Any

import pandas as pd
import numpy as np
from flask import request, jsonify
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
#   合约名称/更新时间/最新价格/MA20/MA60/BOLL上下轨方向/成交量·持仓量(当日,5,10,55日)/技术形态
# 性能铁律: 90 品种全量指标绝不在请求路径现算。后台守护线程逐品种慢算进内存快照,
#   页面只读 _LIST_SNAP 毫秒级渲染; 15 分钟无人访问自动休眠; 停盘时段降频。
# 数据源: 日K=scan_store.load_window(sym,"day")(期货监控 K线仓库, 模板并集品种必在库);
#   最新价/当日量/当日仓=slot.get_quotes() 缓存(轮询线程已写, 零阻塞); 形态=ta_patterns 同口径。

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
_PAT_CROSS_WIN = 5       # MACD 金叉/死叉计入"技术形态"的近期窗口(根)
_PAT_DIV_WIN = 10        # 顶/底背离计入的近期窗口(根, x2 距今)

# [2026-11-04] 详情页结果缓存: 详情页 evaluate_short_term 每次点击会实时现算
# (3 周期 K 线 + 6 条件, 原约 10s), 且该同步计算占满 GIL 会饿死列表快照线程 -> 列表也卡。
# 成功结果按 symbol 缓存 120s, 命中零计算零网络; K 线数据源改本地仓库(与列表快照同源),
# 首算也从 ~10s 降到亚秒级, 彻底解除对快照线程的饿死。
_DETAIL_CACHE = {}            # symbol -> (ts, result)
_DETAIL_CACHE_LOCK = threading.Lock()
_DETAIL_CACHE_TTL = 120.0     # 秒(与列表快照交易时段 TTL 同量级)


def _pool_groups():
    """列表品种池(60s 缓存): 期货监控模板勾选品种并集 -> 全市场回落。
    返回 [(exchange, exchange_name, [{code,name,symbol}])], src_label。"""
    global _POOL_CACHE
    now = time.time()
    if _POOL_CACHE[0] and now - _POOL_CACHE[0] < 60:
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
    """量/仓展示: 亿/万两位紧凑格式, 空值显示 —。"""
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
    """增量刷新: 仅用实时 quote 更新 4 个实时字段(其余指标列沿用快照)。"""
    row = dict(row)
    row["price"] = _safe_float(q.get("last_price"))
    row["vol_now"] = _safe_float(q.get("volume"))
    row["oi_now"] = _safe_float(q.get("open_interest"))
    row["update"] = q.get("update_time") or row.get("update") or ""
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
        "price": None, "update": "",
        "ma20": None, "ma20_dir": "", "ma60": None, "ma60_dir": "",
        "bup": None, "bup_dir": "", "blw": None, "blw_dir": "",
        "vol_now": None, "oi_now": None,
        "vol5": None, "vol10": None, "vol55": None,
        "oi5": None, "oi10": None, "oi55": None,
        "pats": [], "note": "",
    }
    q = qmap.get(sym)
    if q:
        row["price"] = _safe_float(q.get("last_price"))
        row["vol_now"] = _safe_float(q.get("volume"))
        row["oi_now"] = _safe_float(q.get("open_interest"))
        row["update"] = q.get("update_time") or ""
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
        ma20 = _ma(close, 20)
        ma60 = _ma(close, 60)
        std = close.rolling(20, min_periods=2).std()
        bup = ma20 + 2 * std
        blw = ma20 - 2 * std
        n = len(close)
        row["ma20"] = float(ma20.iloc[-1])
        row["ma20_dir"] = _dir_of(row["ma20"], float(ma20.iloc[-2])) if n >= 2 else ""
        if n >= 61:
            row["ma60"] = float(ma60.iloc[-1])
            row["ma60_dir"] = _dir_of(row["ma60"], float(ma60.iloc[-2]))
        row["bup"] = float(bup.iloc[-1])
        row["bup_dir"] = _dir_of(row["bup"], float(bup.iloc[-2])) if n >= 2 else ""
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
        if row["vol_now"] is None:
            row["vol_now"] = float(vol.iloc[-1])
        if not row["update"]:
            try:
                row["update"] = df.index[-1].strftime("%m-%d")
            except Exception:
                row["update"] = str(df.index[-1])[:10]
        # 技术形态: MACD 金叉/死叉 + 顶/底背离(与期货监控/技术分析同一套 ta_patterns 口径)
        from services import ta_patterns
        dif, dea, _h = _macd(close)
        analysis = ta_patterns.analyze(
            df, {"macdDif": list(dif), "macdDea": list(dea)}, order=3, lookback=150)
        pats = []
        for c in analysis.get("macd_crosses", []):
            if n - 1 - c["idx"] <= _PAT_CROSS_WIN:
                pats.append("MACD金叉" if c["type"] == "golden" else "MACD死叉")
        for d in analysis.get("divergences", []):
            if n - 1 - d.get("x2", -1) <= _PAT_DIV_WIN:
                pats.append("顶背离" if d["type"] == "top" else "底背离")
        row["pats"] = pats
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
.sq-group{margin-bottom:18px}
.sq-group h3{color:var(--accent);font-size:15px;margin:0 0 8px;font-weight:700}
.sq-table{width:100%;border-collapse:collapse;background:var(--surface);border:1px solid var(--border);border-radius:8px;overflow:hidden;font-size:13px}
.sq-table th{background:var(--surface2);color:var(--muted);font-weight:600;padding:8px 10px;text-align:center;white-space:nowrap;position:sticky;top:0}
.sq-table td{padding:7px 10px;border-top:1px solid var(--border);text-align:center;white-space:nowrap}
.sq-table th.left,.sq-table td.left{text-align:left}
.sq-table tbody tr{cursor:pointer;transition:.12s}
.sq-table tbody tr:hover{background:rgba(64,158,255,.08)}
.sq-table .nm{font-weight:700}
.sq-table .code{color:var(--muted);font-size:12px}
.sq-table .s{color:var(--muted);font-size:12px}
.up{color:var(--up)} .dn{color:var(--down)} .flat{color:var(--muted)}
.pat{display:inline-block;padding:1px 7px;border-radius:10px;font-size:12px;margin:1px 2px;background:var(--surface2);color:var(--muted)}
.pat.bull{background:rgba(255,77,79,.15);color:var(--up)}
.pat.bear{background:rgba(25,195,125,.15);color:var(--down)}
.back-link{display:inline-block;margin-bottom:12px;color:var(--accent);text-decoration:none;font-size:13px}
.back-link:hover{text-decoration:underline}
</style>
'''

_SQ_LIST_SCRIPT = '''
<script>
var sqCurEx='';   // 当前选中交易所(空=全部)。搜索与 tab 过滤叠加生效, 互不覆盖。
function sqApply(){
  var q=document.getElementById('sqSearch').value.trim().toLowerCase();
  var groups=document.querySelectorAll('.sq-group');
  for(var i=0;i<groups.length;i++){
    var g=groups[i];
    var exOk=(!sqCurEx||g.getAttribute('data-group')===sqCurEx);
    var rows=g.querySelectorAll('tbody tr'); var any=false;
    for(var j=0;j<rows.length;j++){
      var r=rows[j]; var t=r.textContent.toLowerCase();
      var show=exOk&&(!q||t.indexOf(q)>=0);
      r.style.display=show?'':'none'; if(show) any=true;
    }
    g.style.display=(exOk&&any)?'':'none';
  }
}
function sqTextFilter(){ sqApply(); }
function sqEx(ex){
  sqCurEx=ex;
  var tabs=document.querySelectorAll('#sqExTabs button');
  for(var k=0;k<tabs.length;k++){ tabs[k].className=(tabs[k].getAttribute('data-ex')===ex)?'active':''; }
  sqApply();
}
function sqRowGo(sym){ location.href='?symbol='+encodeURIComponent(sym); }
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


def _cell_vol_oi(v, o):
    """量/仓并排单元格: 12.3万<span class="s">/45.6万</span>。"""
    if v is None and o is None:
        return "—"
    return f'{_fmt_vol(v)}<span class="s">/{_fmt_vol(o)}</span>'


def _cell_pats(pats):
    """技术形态徽章: 多头口径红(MACD金叉/底背离), 空头口径绿(MACD死叉/顶背离)。"""
    if not pats:
        return '<span class="s">—</span>'
    out = []
    for p in pats:
        cls = "bull" if ("金叉" in p or "底背离" in p) else "bear"
        out.append(f'<span class="pat {cls}">{html.escape(p)}</span>')
    return "".join(out)


def _build_list_html():
    """期货品种行式列表页: 按交易所分组表格 + 搜索/交易所 tab + 60s 自动刷新。
    数据全部来自后台快照 _LIST_SNAP(请求路径零计算零 HTTP)。"""
    global _LIST_VIEW_TS
    _LIST_VIEW_TS = time.time()
    _ensure_snap_thread()

    groups, src_label = _pool_groups()
    with _SNAP_LOCK:
        snap = dict(_LIST_SNAP)
    snap_ts = _LIST_SNAP_TS

    ex_tabs = '<button data-ex="" onclick="sqEx(\'\')" class="active">全部</button>'
    for ex, name, _ in groups:
        ex_tabs += f'<button data-ex="{html.escape(ex)}" onclick="sqEx(\'{ex}\')">{html.escape(name)}</button>'

    tables_html = ""
    total_rows = 0
    for ex, name, items in groups:
        rows_html = ""
        for i, it in enumerate(items, 1):
            r = snap.get(it["symbol"])
            if r is None:
                r = {"symbol": it["symbol"], "name": it["name"], "update": "", "price": None,
                     "ma20": None, "ma20_dir": "", "ma60": None, "ma60_dir": "",
                     "bup": None, "bup_dir": "", "blw": None, "blw_dir": "",
                     "vol_now": None, "oi_now": None, "vol5": None, "vol10": None, "vol55": None,
                     "oi5": None, "oi10": None, "oi55": None, "pats": [], "note": "快照预热中…"}
            sym_attr = html.escape(it["symbol"], quote=True)
            rows_html += (
                f'<tr title="点击查看短线量化详情" onclick="sqRowGo(\'{sym_attr}\')">'
                f'<td>{i}</td>'
                f'<td class="left"><span class="nm">{html.escape(r.get("name") or it["name"])}</span>'
                f' <span class="code">{html.escape(it["symbol"])}</span></td>'
                f'<td>{html.escape(r.get("update") or "—")}</td>'
                f'<td>{_cell_dir(r.get("price"), "flat", 2)}</td>'
                f'<td>{_cell_dir(r.get("ma20"), r.get("ma20_dir", ""))}</td>'
                f'<td>{_cell_dir(r.get("ma60"), r.get("ma60_dir", ""))}</td>'
                f'<td>{_cell_dir(r.get("bup"), r.get("bup_dir", ""))}</td>'
                f'<td>{_cell_dir(r.get("blw"), r.get("blw_dir", ""))}</td>'
                f'<td>{_cell_vol_oi(r.get("vol_now"), r.get("oi_now"))}</td>'
                f'<td>{_cell_vol_oi(r.get("vol5"), r.get("oi5"))}</td>'
                f'<td>{_cell_vol_oi(r.get("vol10"), r.get("oi10"))}</td>'
                f'<td>{_cell_vol_oi(r.get("vol55"), r.get("oi55"))}</td>'
                f'<td>{_cell_pats(r.get("pats") or [])}{"<br>" if r.get("pats") and r.get("note") else ""}'
                f'<span class="s">{html.escape(r.get("note") or "")}</span></td>'
                f'</tr>'
            )
            total_rows += 1
        tables_html += (
            f'<div class="sq-group" data-group="{html.escape(ex)}">'
            f'<h3>{html.escape(name)} <span class="s">({len(items)})</span></h3>'
            f'<table class="sq-table"><thead><tr>'
            f'<th>序号</th><th class="left">合约名称</th><th>更新时间</th><th>最新价格</th>'
            f'<th>MA20</th><th>MA60</th><th>BOLL上轨</th><th>BOLL下轨</th>'
            f'<th>当日 量/仓</th><th>5日均 量/仓</th><th>10日均 量/仓</th><th>55日均 量/仓</th>'
            f'<th>技术形态</th>'
            f'</tr></thead><tbody>{rows_html}</tbody></table></div>'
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
            f'<span class="sq-meta">{html.escape(snap_label)}</span></div>')
    doc += f'<div class="sq-ex-tabs" id="sqExTabs">{ex_tabs}</div>'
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
        return _build_list_html()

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


def register_routes(app, slots, default_key, get_slot=None):
    """由 main.py 在启动时调用，注入 Slot 与默认账户。"""
    global _SLOTS, _DEFAULT_KEY, _GET_SLOT
    _SLOTS = slots
    _DEFAULT_KEY = default_key
    _GET_SLOT = get_slot

    app.add_url_rule("/shortquant", view_func=short_quant_page, methods=["GET"])
    app.add_url_rule("/shortquant/api/signal", view_func=api_short_quant_signal, methods=["GET"])
    _ensure_snap_thread()
    print("[短线量化] 路由已注册: /shortquant, /shortquant/api/signal")
