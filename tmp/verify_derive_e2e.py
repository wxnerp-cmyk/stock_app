# -*- coding: utf-8 -*-
"""派生制端到端真机验收(2026-10-19)

1) _monitor_symbols(): 取数范围 = 模板勾选品种的【全部主连】(87 只), 各交易所都在,
   不再有"GFEX/CFFEX 整族饿死"。对象账 = 只数 x 源对象数。
2) ingest -> 仓库 -> load_window(派生) -> judge_closed 全链路, 对一个真实主连跑,
   验证 60m 能拿到 >=45 根并能出判定结果(不抛异常、窗口成型)。
3) 与天勤直取对拍: 仓库派生出的 60m 末根 close vs 天勤 60m 末根 close。
"""
import os
import sys
import time
from collections import Counter

import pandas as pd

sys.path.insert(0, r"D:\mylog\stock_app")

from services import futures_kline as fk
from services import scan_store as sst

print("=" * 96)
print("1) 监控池取数范围(真实调用 _monitor_symbols)")
print("=" * 96)
syms = fk._auto_symbols()
ex = Counter(str(s).split("@", 1)[-1].split(".", 1)[0] for s in syms)
pers = fk._periods_for_symbol("KQ.m@X")
objs_each = fk._objs_for_periods(pers)
print("  模板勾选周期 = %s" % "/".join(pers))
print("  每只标的源对象数 = %d (%s)" % (objs_each, ",".join(fk._source_periods_of(pers))))
print("  监控池 = %d 只主连" % len(syms))
print("  各交易所分布 = %s" % dict(ex))
print("  对象账 = %d x %d = %d / 预算 %d" % (len(syms), objs_each, len(syms) * objs_each,
                                       fk.AUTO_BUDGET_OBJS))
st = fk.auto_monitor_state()
print("  state: mode=%s src=%s used=%d/%d cut=%d sub=%d" % (
    st.get("pool_mode"), st.get("pool_source"), st.get("symbols_used"),
    st.get("symbols_total"), st.get("pool_cut"), st.get("pool_sub_count")))
ok1 = len(syms) >= 80
ok2 = ex.get("GFEX", 0) > 0 and ex.get("CFFEX", 0) > 0
ok3 = len(syms) * objs_each <= fk.AUTO_BUDGET_OBJS
print("  [%s] 覆盖 >=80 只主连(实测 %d)" % ("PASS" if ok1 else "FAIL", len(syms)))
print("  [%s] GFEX/CFFEX 均有覆盖(旧代码按固定顺序会饿死)" % ("PASS" if ok2 else "FAIL"))
print("  [%s] 对象数未超预算" % ("PASS" if ok3 else "FAIL"))
for pc in ("ps", "si", "lc", "IF", "IH"):
    hit = [s for s in syms if str(s).split("@", 1)[-1].endswith("." + pc)]
    print("      %-4s -> %s" % (pc, hit[0] if hit else "!! 不在池内"))

print()
print("=" * 96)
print("2) 全链路: ingest -> 仓库 -> load_window(派生) -> judge_closed")
print("=" * 96)
target = next((s for s in syms if str(s).endswith(".ps")), syms[0])
print("  标的 = %s" % target)
class _BareSlot(object):
    """轻量 slot: 包装裸 TqApi, 只提供 ingest/load_window/judge 真正用到的方法。

    不用 AccountSlot 是为了避免导入 main 时把整个 app(自动监控守护/另两个账户槽)
    一起拉起来干扰验收 —— 那是线上才需要的重初始化, 与派生逻辑无关。
    """

    def __init__(self, api):
        self.client = type("C", (), {"api": api})()
        self.tq_user = "verify"
        self.status = "online"

    def _get_kline_obj(self, symbol, duration, count, end_dt=None):
        try:
            k = self.client.api.get_kline_serial(symbol, duration, data_length=count)
            return k, symbol
        except Exception as e:
            print("    !! get_kline_serial 失败 %s/%s/%d: %s" % (symbol, duration, count, str(e)[:120]))
            return None, symbol

    def _kline_ready(self, k):
        try:
            return len(k) > 0 and float(k["datetime"].iloc[-1]) > 0
        except Exception:
            return len(k) > 0


slot = None
api = None
try:
    import base64
    import hashlib
    import pymysql
    from cryptography.fernet import Fernet
    from tqsdk import TqApi, TqAuth
    conn = pymysql.connect(host="192.168.0.106", port=3304, user="zhq", password="zhq1",
                           database="d_lnx_tqhq", connect_timeout=10)
    cur = conn.cursor()
    cur.execute("SELECT tq_username, tq_password FROM tq_accounts "
                "WHERE role='monitor' AND status=1 ORDER BY id LIMIT 1")
    row = cur.fetchone()
    conn.close()
    raw = os.environ.get("TQ_PASS_KEY") or "stock-dev-default-passkey-change-me"
    pw = Fernet(base64.urlsafe_b64encode(hashlib.sha256(raw.encode()).digest())) \
        .decrypt(row[1].encode()).decode()
    api = TqApi(auth=TqAuth(row[0], pw))
    slot = _BareSlot(api)
    print("  裸会话已建立(账号 %s)" % row[0])
except Exception as e:
    import traceback
    print("  !! 会话建立失败: %s" % str(e)[:200])
    traceback.print_exc()

if slot is not None:
    for p in ("5m", "60m", "week"):
        t0 = time.time()
        n = sst.ingest_closed_bars(slot, target, p)
        print("  ingest %-6s -> 写入 %s 根 (%.1fs)" % (p, n, time.time() - t0))
    for p in ("5m", "15m", "30m", "60m", "day", "week"):
        bars = sst.load_window(target, p)
        if bars is None or bars.empty:
            print("  load_window %-6s -> 空!!" % p)
            continue
        print("  load_window %-6s -> %3d 根  %s .. %s  末根 close=%.2f" % (
            p, len(bars), bars.index[0].strftime("%m-%d %H:%M"),
            bars.index[-1].strftime("%m-%d %H:%M"), float(bars["close"].iloc[-1])))
    try:
        rules = fk._monitor_rules()
        for p in ("5m", "60m", "week"):
            r = sst.judge_closed(target, p, slot, rules)
            sigs = (r or {}).get("signals") or []
            print("  judge %-6s -> %s (信号 %d 条) close=%s" % (
                p, "OK" if r else "无信号(窗口不足45根会返回 None)",
                len(sigs), (r or {}).get("close")))
    except Exception as e:
        print("  !! judge 异常: %s" % str(e)[:200])

    print()
    print("3) 与天勤直取对拍(仓库派生 vs 天勤原周期)")
    try:
        if api is None:
            raise RuntimeError("裸会话 api 为空")
        for p, dur in (("60m", 3600), ("week", None)):
            bars = sst.load_window(target, p)
            if bars is None or bars.empty:
                continue
            if dur is None:
                print("  %-6s 仓库派生末根 = %s close=%.2f (日线重采样, 天勤不提供>86400, 无直取可比)"
                      % (p, bars.index[-1].strftime("%Y-%m-%d"), float(bars["close"].iloc[-1])))
                continue
            k = api.get_kline_serial(target, dur, data_length=200)
            t0 = time.time()
            while len(k) < 30 and time.time() - t0 < 20:
                api.wait_update(0.5)
            d = k.copy()
            d = d[d["datetime"] > 0]
            d["bt"] = (pd.to_datetime(d["datetime"], unit="ns", utc=True)
                       .dt.tz_convert("Asia/Shanghai").dt.tz_localize(None))
            d = d.sort_values("bt").reset_index(drop=True)
            # 与仓库派生窗口取交集逐根比
            common = [t for t in bars.index if t in set(d["bt"])]
            same = tot = 0
            for t in common:
                r1 = bars.loc[t]
                r2 = d[d["bt"] == t].iloc[0]
                tot += 1
                if (abs(float(r1["close"]) - float(r2["close"])) < 1e-6
                        and abs(float(r1["high"]) - float(r2["high"])) < 1e-6
                        and abs(float(r1["low"]) - float(r2["low"])) < 1e-6):
                    same += 1
            print("  %-6s 交集 %d 根 | 逐根一致 %d (%.2f%%) | 仓库末根 %s close=%.2f | 天勤末根 %s close=%.2f"
                  % (p, tot, same, 100.0 * same / max(1, tot),
                     bars.index[-1].strftime("%m-%d %H:%M"), float(bars["close"].iloc[-1]),
                     d["bt"].iloc[-1].strftime("%m-%d %H:%M"), float(d["close"].iloc[-1])))
    except Exception as e:
        print("  !! 对拍异常: %s" % str(e)[:200])

print()
print("  store_stats = %s" % sst.store_stats())
print("=" * 96)
print("完成")
print("=" * 96)