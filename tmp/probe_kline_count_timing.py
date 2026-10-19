# -*- coding: utf-8 -*-
"""实测天勤 K 线【不同 count 的下载耗时】+ 派生制可行性

背景: 派生制把 5m 源从 300 根提到 3600 根(才能派生 300 根 60m),
而 _fetch_kline_df 的就绪 deadline 只有 6 秒 -> 冷启动可能一直接不满。
本脚本测: 各 count 下天勤多久能给满, 以及【并发多标的】时的整体耗时。
"""
import base64
import hashlib
import os
import sys
import time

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

SYMS = ["KQ.m@GFEX.ps", "KQ.m@SHFE.au", "KQ.m@DCE.i", "KQ.m@CZCE.TA",
        "KQ.m@CFFEX.IF", "KQ.m@INE.sc", "KQ.m@SHFE.rb", "KQ.m@DCE.m"]
api = None
try:
    api = TqApi(auth=TqAuth(USER, PASS))
    print("会话建立")

    print("\nA) 单标的 5m: 不同 count 的下载耗时")
    print("  %-8s %-10s %-10s %-10s %s" % ("count", "首包根数", "给满根数", "给满耗时", "6s内是否给满"))
    for n in (300, 1000, 1500, 2000, 3000, 3600, 5000):
        k = api.get_kline_serial(SYMS[0], 300, data_length=n)
        t0 = time.time()
        first = 0
        while time.time() - t0 < 3:
            api.wait_update(0.2)
            if not first and len(k) and float(k["datetime"].iloc[-1] or 0) > 0:
                first = time.time() - t0
        full_t = None
        while time.time() - t0 < 40:
            api.wait_update(0.3)
            valid = int((k["datetime"] > 0).sum())
            if valid >= n:
                full_t = time.time() - t0
                break
        valid = int((k["datetime"] > 0).sum())
        print("  %-8d %-10s %-10d %-10s %s" % (
            n, ("%.1fs" % first) if first else "-", valid,
            ("%.1fs" % full_t) if full_t else ">40s", "是" if full_t and full_t < 6 else "否"))
        if n >= 3600:
            break

    print("\nB) day 2000 根下载耗时(同法)")
    for n in (500, 2000):
        k = api.get_kline_serial(SYMS[1], 86400, data_length=n)
        t0 = time.time()
        full_t = None
        while time.time() - t0 < 40:
            api.wait_update(0.3)
            if int((k["datetime"] > 0).sum()) >= n:
                full_t = time.time() - t0
                break
        print("  day count=%-6d 给满 %d 根, 耗时 %s" % (
            n, int((k["datetime"] > 0).sum()), ("%.1fs" % full_t) if full_t else ">40s"))

    print("\nC) 多标的并发(先全部登记, 再统一等): 5m x 3600 / 8 只")
    t0 = time.time()
    ks = {}
    for s in SYMS:
        ks[s] = api.get_kline_serial(s, 300, data_length=3600)
    print("  登记 8 只耗时 %.1fs" % (time.time() - t0))
    t0 = time.time()
    marks = []
    while time.time() - t0 < 90:
        api.wait_update(0.5)
        got = sum(1 for s in SYMS if int((ks[s]["datetime"] > 0).sum()) >= 3600)
        if got and (not marks or marks[-1][1] != got):
            marks.append((time.time() - t0, got))
        if got == len(SYMS):
            break
    print("  给满进度: %s" % " -> ".join("%.0fs:%d只" % m for m in marks[-6:]))
    print("  总耗时 %.1fs, 给满 %d/%d" % (
        time.time() - t0, sum(1 for s in SYMS if int((ks[s]["datetime"] > 0).sum()) >= 3600), len(SYMS)))
    for s in SYMS:
        print("     %-22s %d 根" % (s, int((ks[s]["datetime"] > 0).sum())))
finally:
    try:
        if api is not None:
            api.close()
    except Exception:
        pass