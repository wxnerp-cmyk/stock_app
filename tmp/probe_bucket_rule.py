# -*- coding: utf-8 -*-
"""天勤分钟线【分桶规则】实证反推 —— 打印每根直取柱实际由哪些 5m 构成

背景: v2 对账里 15m 自然对齐 100% 一致, 但 30m/60m 不一致(且 v2 取整有单位 bug, 结论不可信)。
反常点: 60m 日盘下午首根标签 = 13:00, 而 30m = 13:30 —— 两者规则似乎相反。
本脚本不做任何假设, 直接用"基准回填"把每根直取柱的 5m 覆盖明细打出来, 人工判读天勤规则。
"""
import base64
import hashlib
import os
import sys
import time
from collections import defaultdict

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

    df5 = load(300, 3000)
    lo, hi = df5["bt"].iloc[0], df5["bt"].iloc[-1]
    print("5m 源 %s: %d 根 %s -> %s" % (SYM, len(df5), lo, hi))
    # 5m 在一个自然日里的时间点集合(判断时段)
    d0 = df5[df5["bt"].dt.date == df5["bt"].iloc[-1].date()]
    print("最新交易日 %s 的 5m 时刻(%d 根): %s" % (
        d0["bt"].iloc[-1].date(), len(d0),
        ",".join(t.strftime("%H:%M") for t in d0["bt"])))
    print("=" * 100)

    for label, dur in (("30m", 1800), ("60m", 3600)):
        dd = load(dur, 2000)
        dd = dd[(dd["bt"] >= lo) & (dd["bt"] <= hi)].reset_index(drop=True)
        if len(dd) < 10:
            print("%s 直取交集不足" % label)
            continue
        marks = list(dd["bt"])
        buckets = defaultdict(list)
        mi = 0
        for _, r in df5.iterrows():
            t = r["bt"]
            while mi + 1 < len(marks) and marks[mi + 1] <= t:
                mi += 1
            if t >= marks[mi]:
                buckets[mi].append(r)
        print("\n### %s 直取 %d 根 —— 每根柱的 5m 覆盖明细(取中间 26 根)" % (label, len(dd)))
        mid = len(dd) // 2
        for i in range(max(0, mid - 13), min(len(dd), mid + 13)):
            rows = buckets.get(i) or []
            if not rows:
                print("  柱[%3d] %s  <无 5m 可还原>" % (i, marks[i].strftime("%m-%d %H:%M")))
                continue
            first, last = rows[0]["bt"], rows[-1]["bt"]
            flag = "" if abs(float(dd["close"].iloc[i]) - float(rows[-1]["close"])) < 1e-6 else "  <<close不符"
            print("  柱[%3d] 标签=%s | 5m %s .. %s (%2d根) | 直close=%9.2f 派close=%9.2f%s" % (
                i, marks[i].strftime("%m-%d %H:%M"),
                first.strftime("%m-%d %H:%M"), last.strftime("%H:%M"), len(rows),
                float(dd["close"].iloc[i]), float(rows[-1]["close"]), flag))
finally:
    try:
        if api is not None:
            api.close()
            print("\n[会话已关闭]")
    except Exception:
        pass