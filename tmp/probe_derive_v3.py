# -*- coding: utf-8 -*-
"""派生对账 v3 —— 正确实现(纳秒 floor 到 dur)

v2 的 bug: key = ns - (ns % dur_sec * 1e9), 把"秒"当"纳秒"取模, 偏移量随机(0~dur 秒),
  结论(30m/60m 0%)无效。本版用严格 floor:
  key_ns = (bt_ns // (dur_sec*1e9)) * (dur_sec*1e9)

规则来源(已由 probe_bucket_rule.py 实证反推):
  天勤分钟桶 = 【自然时钟向下取整到 dur】, 休市时段没有 bar 故自然断桶,
  末桶不足 dur 也成柱(实测 30m 10:00 桶仅 3 根 / 60m 10:00 桶 9 根含跨休市合并)。
"""
import base64
import hashlib
import os
import sys
import time

import pandas as pd
import pymysql
from cryptography.fernet import Fernet

sys.path.insert(0, r"D:\mylog\stock_app")

conn = pymysql.connect(host="192.168.0.106", port=3304, user="zhq", password="zhq1",
                       database="d_lnx_tqhq", connect_timeout=10, read_timeout=60)
cur = conn.cursor()
cur.execute("SELECT tq_username, tq_password FROM tq_accounts WHERE account_name='cl' AND status=1")
USER, ENC = cur.fetchone()
conn.close()
raw = os.environ.get("TQ_PASS_KEY") or "stock-dev-default-passkey-change-me"
PASS = Fernet(base64.urlsafe_b64encode(hashlib.sha256(raw.encode()).digest())).decrypt(ENC.encode()).decode()

from tqsdk import TqApi, TqAuth  # noqa: E402

SYM = os.environ.get("PROBE_SYM") or "SHFE.au2612"


def derive_floor(df, dur_sec):
    """按自然时钟向下取整分桶。输入含 bt(北京 naive)/open/high/low/close/volume。"""
    d = df.copy().sort_values("bt").reset_index(drop=True)
    step = int(dur_sec) * 10 ** 9
    ns = d["bt"].astype("int64")
    d["_k"] = pd.to_datetime((ns // step) * step)
    return (d.groupby("_k", sort=True)
             .agg(bopen=("open", "first"), bhigh=("high", "max"), blow=("low", "min"),
                  bclose=("close", "last"), bvol=("volume", "sum"), n=("close", "size"))
             .reset_index().rename(columns={"_k": "bt"}))


def cmp_block(label, direct, derived):
    ts, ds = list(direct["bt"]), list(derived["bt"])
    n = min(len(ts), len(ds))
    st = sum(1 for i in range(n) if ts[i] == ds[i])
    print("  %-5s 直取 %d | 派生 %d | 逐根比 %d | bar_time 一致 %d = %.2f%%"
          % (label, len(ts), len(ds), n, st, 100.0 * st / max(1, n)))
    for i in range(n):
        if ts[i] != ds[i]:
            print("      首个边界差异 idx=%d 直取=%s 派生=%s" % (i, ts[i], ds[i]))
            break
    if st != n:
        return
    sc = dc = 0
    badv = []
    for i in range(n):
        ok = (abs(float(direct["close"].iloc[i]) - float(derived["bclose"].iloc[i])) < 1e-6
              and abs(float(direct["high"].iloc[i]) - float(derived["bhigh"].iloc[i])) < 1e-6
              and abs(float(direct["low"].iloc[i]) - float(derived["blow"].iloc[i])) < 1e-6
              and abs(float(direct["open"].iloc[i]) - float(derived["bopen"].iloc[i])) < 1e-6)
        if ok:
            sc += 1
        else:
            dc += 1
            if len(badv) < 6:
                badv.append((str(ts[i]),
                             "直 o%.2f h%.2f l%.2f c%.2f v%.0f" % tuple(
                                 float(direct[x].iloc[i]) for x in ("open", "high", "low", "close", "volume")),
                             "派 o%.2f h%.2f l%.2f c%.2f v%.0f n%d" % (
                                 float(derived["bopen"].iloc[i]), float(derived["bhigh"].iloc[i]),
                                 float(derived["blow"].iloc[i]), float(derived["bclose"].iloc[i]),
                                 float(derived["bvol"].iloc[i]), int(derived["n"].iloc[i]))))
    print("      OHLC(含open) 完全一致 %d | 不一致 %d | 一致率 %.2f%%" % (sc, dc, 100.0 * sc / max(1, sc + dc)))
    for b in badv:
        print("        值差异 %s  %s  %s" % b)


api = None
try:
    api = TqApi(auth=TqAuth(USER, PASS))

    def load(dur, n):
        k = api.get_kline_serial(SYM, dur, data_length=n)
        t0 = time.time()
        while len(k) < 30 and time.time() - t0 < 25:
            api.wait_update(0.5)
        for _ in range(16):
            api.wait_update(0.5)
        d = k.copy()
        d = d[d["datetime"] > 0]
        d["bt"] = (pd.to_datetime(d["datetime"], unit="ns", utc=True)
                   .dt.tz_convert("Asia/Shanghai").dt.tz_localize(None))
        return d.sort_values("bt").reset_index(drop=True)

    df5 = load(300, 5000)
    lo, hi = df5["bt"].iloc[0], df5["bt"].iloc[-1]
    print("5m 源 %s: %d 根 %s -> %s" % (SYM, len(df5), lo, hi))
    print("A) 5m -> 分钟派生 (自然时钟 floor, 含 open 比对)")
    for label, dur in (("15m", 900), ("30m", 1800), ("60m", 3600)):
        dd = load(dur, 3000)
        d2 = dd[(dd["bt"] >= lo) & (dd["bt"] <= hi)].reset_index(drop=True)
        dv = derive_floor(df5, dur)
        dv = dv[(dv["bt"] >= lo) & (dv["bt"] <= hi)].reset_index(drop=True)
        cmp_block(label, d2, dv)

    print("\nB) day -> 周/月/季 派生(仓库口径 scan_store._derive_from_daily, 逐根自检)")
    dd = load(86400, 3000)
    print("  day 直取 %d 根 %s -> %s" % (len(dd), dd["bt"].iloc[0], dd["bt"].iloc[-1]))
    from services import scan_store as sst
    di = dd.set_index("bt")
    for period in ("week", "month", "quarter"):
        dv = sst._derive_from_daily(di, period, 10 ** 6).reset_index()   # bar_time 变成列
        lab = list(pd.to_datetime(dv["bar_time"]))
        print("  %-7s %3d 根 | 末5标签 %s" % (
            period, len(dv), ", ".join(t.strftime("%Y-%m-%d") for t in lab[-5:])))
        print("          weekday集合=%s (week 必须 {0}=周一) | dom集合=%s (month/quarter 必须 {1}=期初)"
              % (sorted(set(pd.Series(lab).dt.weekday)),
                 sorted(set(pd.Series(lab).dt.day))))
        # 逐根 OHLC 自检: 派生每根 vs 该标签桶内日线聚合(桶 = [标签, 下一个标签))
        sc = dc = 0
        bad = []
        for i in range(len(dv)):
            hi_i = lab[i + 1] if i + 1 < len(lab) else di.index[-1] + pd.Timedelta(days=1)
            sel = di[(di.index >= lab[i]) & (di.index < hi_i)]
            if sel.empty:
                continue
            ok = (abs(float(dv["close"].iloc[i]) - float(sel["close"].iloc[-1])) < 1e-6
                  and abs(float(dv["high"].iloc[i]) - float(sel["high"].max())) < 1e-6
                  and abs(float(dv["low"].iloc[i]) - float(sel["low"].min())) < 1e-6
                  and abs(float(dv["volume"].iloc[i]) - float(sel["volume"].sum())) < 1e-6)
            if ok:
                sc += 1
            else:
                dc += 1
                if len(bad) < 4:
                    bad.append((str(lab[i]),
                                "派 c%.2f h%.2f l%.2f v%.0f" % (dv["close"].iloc[i], dv["high"].iloc[i],
                                                                dv["low"].iloc[i], dv["volume"].iloc[i]),
                                "算 c%.2f h%.2f l%.2f v%.0f (%d日 %s..%s)" % (
                                    sel["close"].iloc[-1], sel["high"].max(), sel["low"].min(),
                                    sel["volume"].sum(), len(sel),
                                    sel.index[0].strftime("%m-%d"), sel.index[-1].strftime("%m-%d"))))
        print("          OHLC+量 逐根一致 %d | 不一致 %d = %.2f%%" % (sc, dc, 100.0 * sc / max(1, sc + dc)))
        for b in bad:
            print("            差异 %s  %s  %s" % b)
finally:
    try:
        if api is not None:
            api.close()
            print("\n[会话已关闭]")
    except Exception:
        pass