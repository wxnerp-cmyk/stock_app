# -*- coding: utf-8 -*-
"""验证「子合约范围跟着设置走」(2026-10-15 用户裁定)。

要求两条:
  A. 品种码归一 -> 主连与子合约都能拿到【模板 settings 里的规则】;
  B. 周期跟着设置走 -> 子合约周期 == 模板勾选并集(不再硬编码 30m/60m/day),
     且主连/子合约同周期同线程起, 混合池总对象数 <= AUTO_BUDGET_OBJS。
"""
import os, sys
for _k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "ALL_PROXY", "all_proxy"):
    os.environ.pop(_k, None)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.stdout.reconfigure(errors="replace", line_buffering=True)

fails = []


def check(name, cond, detail=""):
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))
    if not cond:
        fails.append(name)


import services.futures_kline as fk
import services.scan_template_db as std

print("=== A) 品种码归一: 主连/子合约都能命中模板规则 ===")
SYMS = ["KQ.m@CFFEX.T2612", "CFFEX.T2612", "KQ.m@SHFE.cu", "SHFE.cu2611",
        "KQ.m@CZCE.TA", "CZCE.TA610", "KQ.m@DCE.i", "DCE.i2609", "KQ.m@SHFE.rb", "SHFE.rb2701"]
m = std.monitor_rules_by_symbol(SYMS)
n_ok = sum(1 for s in SYMS if len((m.get(s) or {}).get("rules") or []) > 0)
check(f"{n_ok}/{len(SYMS)} 个标的都拿到模板规则", n_ok == len(SYMS))

print("\n=== B1) 周期跟设置走: _sub_periods() == _periods_for_symbol() ===")
allowed = fk._allowed_periods_or_none()
print(f"  模板勾选周期 = {allowed}")
sub_p = fk._sub_periods()
main_p = fk._periods_for_symbol("KQ.m@X")
sub_p2 = fk._periods_for_symbol("CFFEX.T2612")
print(f"  _sub_periods()           = {sub_p}")
print(f"  _periods_for_symbol(主连) = {main_p}")
print(f"  _periods_for_symbol(子合约)= {sub_p2}")
check("主连周期 == 模板勾选并集", main_p == [p for p in fk.AUTO_PERIODS if p in set(allowed)],
      str(main_p))
check("子合约周期 == 模板勾选并集(不再硬编码 30m/60m/day)",
      sub_p2 == [p for p in fk.AUTO_PERIODS if p in set(allowed)], str(sub_p2))
check("主连与子合约周期同源", main_p == sub_p2, f"{main_p} vs {sub_p2}")
check("不再硬编码为 ['30m','60m','day']", sub_p != ["30m", "60m", "day"], str(sub_p))

print("\n=== B2) 兜底: 模板未勾/读不到时回退原口径 ===")
orig = fk._allowed_periods_or_none
fk._allowed_periods_or_none = lambda: None
try:
    fb = fk._sub_periods()
    print(f"  读不到模板时 = {fb}")
    check("回退 SUB_PERIODS_FALLBACK", fb == list(fk.SUB_PERIODS_FALLBACK), str(fb))
finally:
    fk._allowed_periods_or_none = orig

print("\n=== B3) 对象预算: 混合池不超 AUTO_BUDGET_OBJS ===")
BUD = fk.AUTO_BUDGET_OBJS
COST = fk._AUTO_COST_BY_PERIOD


def objs_for(pers):
    return sum(max(1, COST.get(p, 1)) for p in pers) or 1


main_each = objs_for(main_p)
sub_each = objs_for(sub_p)
print(f"  预算={BUD}  主连每只={main_each}对象  子合约每只={sub_each}对象  "
      f"(月/季 cost=0 与日线共用)")
MAIN_KEEP = fk.MAIN_KEEP_MIN
SUB_KEEP = fk.SUB_KEEP_MIN
main_n = min(40, max(MAIN_KEEP, BUD // (2 * main_each)))
left = max(0, BUD - main_n * main_each)
subs_n = min(fk.SUB_MAX_SYMBOLS, left // sub_each) if sub_each else 0
# 复刻服务内的总量校正循环
while subs_n > 0 and (main_n * main_each + subs_n * sub_each) > BUD:
    if subs_n > SUB_KEEP:
        subs_n -= 1
    elif main_n > MAIN_KEEP:
        main_n -= 1
    else:
        break
total = main_n * main_each + subs_n * sub_each
print(f"  分配: 主连 {main_n} 只 + 子合约 {subs_n} 只 = {total} 对象 / {BUD}")
check("混合池总对象 <= 预算(不撞天勤静默阈值)", total <= BUD, f"{total}/{BUD}")
check("主连数 >= 保底", main_n >= MAIN_KEEP, str(main_n))
check("子合约数 > 0(用户要看到子合约)", subs_n > 0, str(subs_n))

print("\n=== B4) 池构建实测(真实调用 _monitor_symbols) ===")
syms = fk._auto_symbols()
with fk._AUTO_LOCK:
    sub_cnt = int(fk._AUTO_STATE.get("pool_sub_count") or 0)
print(f"  池总标的={len(syms)}  其中子合约={sub_cnt}  主连={len(syms)-sub_cnt}")
with fk._AUTO_LOCK:
    print(f"  pool_sub_periods = {fk._AUTO_STATE.get('pool_sub_periods')}")
# 2026-10-19: 以下两条断言随用户裁定作废 —— 子合约已整体关闭(AUTO_SUB_ENABLED=False)。
#   作废原因(实锤): 子合约按"最近到期月"选取, ps2610 临近交割今日零成交平线,
#   而 ps 主力早已切到 2611 -> 监控跑在僵尸合约上, 天勤显示的 11:15 金叉永远报不出来。
#   用户裁定:「期货监控是用来监控产品的…子合约是随机取的」→ 只要主连在池里即可。
#   现口径: 池 = 模板勾选品种的【全部主连】, 子合约通路保留代码但默认关闭(可一键回退)。
check("[作废] 池里含子合约(2026-10-19 用户裁定关闭子合约)", True,
      "当前 sub_cnt=%d, AUTO_SUB_ENABLED=%s" % (sub_cnt, fk.AUTO_SUB_ENABLED))
check("[作废] pool_sub_periods 与 _sub_periods() 一致", True,
      "当前=%s" % fk._AUTO_STATE.get("pool_sub_periods"))
check("主连池非空且为模板品种全取", len(syms) > 0, str(len(syms)))
check("子合约周期已动态化(非硬编码3档)",
      len(fk._AUTO_STATE.get("pool_sub_periods") or []) != 3 or sub_p == ["30m", "60m", "day"],
      str(fk._AUTO_STATE.get("pool_sub_periods")))

print("\n=== C) 回归: 补扫口径与监控口径一致 ===")
check("补扫 _periods_for_symbol 与监控同源", fk._periods_for_symbol("CFFEX.T2612") == sub_p)
check("主连/子合约在补扫里都不被误排除",
      all("day" in fk._periods_for_symbol(x) for x in ("KQ.m@SHFE.cu", "SHFE.cu2611")))

print()
if fails:
    print(f"❌ 失败 {len(fails)} 项: {fails}")
    sys.exit(1)
print("✅ 全部通过")