# -*- coding: utf-8 -*-
"""实测天勤【日线/其它周期】不同 count 的下载耗时与真实可得历史长度

上一轮结论: 5m x 3600 根 3 秒给满(不是瓶颈); day x 2000 根 >40s 给不满(是瓶颈)。
本脚本: 逐个 count 独立建对象, 给足 60s, 看日线到底能给多少根、要多久。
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
cur.execute("SELECT tq_username, tq_password FROM tq_accounts "
            "WHERE role='monitor' AND status=1 ORDER BY id LIMIT 1")
USER, ENC = cur.fetchone()
conn.close()
raw = os.environ.get("TQ_PASS_KEY") or "stock-dev-default-passkey-change-me"
PASS = Fernet(base64.urlsafe_b64encode(hashlib.sha256(raw.encode()).digest())).decrypt(ENC.encode()).decode()

from tqsdk import TqApi, TqAuth  # noqa: E402

api = None
try:
    api = TqApi(auth=TqAuth(USER, PASS))
    api.wait_update(1.0)

    for sym in ("KQ.m@SHFE.au", "KQ.m@GFEX.ps", "KQ.m@CFFEX.IF"):
        print("\n=== %s 日线 ===" % sym)
        for n in (500, 1000, 1500, 2000, 3000):
            k = api.get_kline_serial(sym, 86400, data_length=n)
            t0 = time.time()
            got, full_t, last_advance = 0, None, t0
            while time.time() - t0 < 60:
                api.wait_update(0.4)
                g = int((k["datetime"] > 0).sum())
                if g != got:
                    got, last_advance = g, time.time()
                if g >= n:
                    full_t = time.time() - t0
                    break
                if time.time() - last_advance > 12:
                    break
            d = k[k["datetime"] > 0]
            span = ""
            if len(d):
                bt = (pd.to_datetime(d["datetime"], unit="ns", utc=True)
                      .dt.tz_convert("Asia/Shanghai"))
                span = "%s..%s" % (bt.iloc[0].strftime("%Y-%m-%d"), bt.iloc[-1].strftime("%Y-%m-%d"))
            print("  count=%-5d 给满 %-5d 根  耗时 %-8s 覆盖 %s" % (
                n, got, ("%.1fs" % full_t) if full_t else ">%ds(停更)" % (time.time() - t0), span))
            if got < n and got > 0:
                print("      ↑ 天勤只给了 %d 根(该主连历史就这么多), 请求更多只会空等" % got)
                break
finally:
    try:
        if api is not None:
            api.close()
    except Exception:
        pass