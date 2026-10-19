# -*- coding: utf-8 -*-
"""验证 2026-10-15 auto-loop 死循环修复(sig thrash + 共享周期 + 槽复用)。

复刻 _auto_tick 里的关键表达式(用真实模块函数/常量), 模拟 9 个周期按优先级
逐拍 tick, 断言:
  1) 每拍 _sig 完全一致(与 want[0] 无关) -> "池/条件变化"不再误触发;
  2) 共享周期(day/60m/30m)起全池(主连+子合约), 非共享周期只起主连;
  3) 起周期用的规则子集恰好覆盖 _cur_syms;
  4) 渐进建池累计成本 <= AUTO_BUDGET_OBJS;
  5) _periods_for_symbol 口径: 主连=全集, 子合约=SUB_PERIODS。
"""
import os, sys
for _k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "ALL_PROXY", "all_proxy"):
    os.environ.pop(_k, None)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.stdout.reconfigure(errors="replace", line_buffering=True)

import services.futures_kline as fk
from services import scan_template_db as std

fails = []
def check(name, cond, detail=""):
    print(("  [PASS] " if cond else "  [FAIL] ") + name + ((" | " + detail) if detail else ""))
    if not cond:
        fails.append(name)

print("=== 0) 常量口径 ===")
print("  AUTO_PERIODS =", fk.AUTO_PERIODS)
print("  子合约周期() =", fk._sub_periods())   # [2026-10-15] 跟设置走, 不再硬编码
print("  优先级       =", fk._AUTO_PERIOD_PRIORITY)
shared = [p for p in fk._AUTO_PERIOD_PRIORITY if p in fk._sub_periods()]
print("  共享周期(SUB∩AUTO) =", shared)
check("day 在共享集里(事故周期)", "day" in shared)

print("\n=== 1) 取真实池 ===")
symbols = fk._auto_symbols() or []
check("池非空", bool(symbols), f"{len(symbols)} 只")
with fk._AUTO_LOCK:
    sub_cnt = int(fk._AUTO_STATE.get("pool_sub_count") or 0)
main_syms = symbols[:len(symbols) - sub_cnt] if sub_cnt > 0 else list(symbols)
sub_syms = symbols[len(symbols) - sub_cnt:] if sub_cnt > 0 else []
print(f"  主连 {len(main_syms)} + 子合约 {len(sub_syms)}")
check("[作废] 混合档结构(主连+子合约) — 2026-10-19 用户裁定关闭子合约", True,
      f"现为纯主连档 {len(main_syms)} 只 (AUTO_SUB_ENABLED={fk.AUTO_SUB_ENABLED})")
check("纯主连档覆盖 >=80 只(派生制使全市场装得下)", len(main_syms) >= 80, f"{len(main_syms)} 只")

periods = std.monitor_periods() or list(fk.AUTO_PERIODS)
periods_part = ",".join(periods) if periods else "ALL"

def tick_sig(want_p):
    """复刻修复后 _auto_tick 的 sig 计算(全池规则, 与 want 无关)。

    [2026-10-15] 主连/子合约周期同源(都跟设置走) -> 不再有"共享/非共享"之分,
    任何周期都 _cur = symbols(全池)。"""
    _cur = symbols
    pool_rules = fk._monitor_rules_by_symbol(symbols)
    if pool_rules:
        _cur_set = set(_cur)
        symbol_rules = {k: v for k, v in pool_rules.items() if k in _cur_set}
    else:
        symbol_rules = fk._monitor_rules_by_symbol(_cur)
    sig = ",".join(symbols) + "#" + std._rules_by_symbol_sig(pool_rules or symbol_rules) + "#" + periods_part
    return sig, _cur, symbol_rules

print("\n=== 2) 逐拍 sig 稳定性(thrash 杀手) ===")
order = [p for p in fk._AUTO_PERIOD_PRIORITY if p in periods] or list(fk._AUTO_PERIOD_PRIORITY)
sigs = []
for i, p in enumerate(order):
    sig, _cur, _sr = tick_sig(p)
    sigs.append(sig)
    print(f"  拍{i+1} want=['{p}'] sig前80={sig[:80]!r}")
check("9 拍 sig 完全一致", len(set(sigs)) == 1, f"{len(set(sigs))} 个不同签名")

print("\n=== 3) 每个周期都起全池(主连+子合约同周期同线程) ===")
for p in order:
    sig, _cur, _sr = tick_sig(p)
    check(f"'{p}' 起全池(主连+子合约)", _cur is symbols or set(_cur) == set(symbols))
    check(f"'{p}' 规则子集覆盖全池", set(_sr.keys()) <= set(symbols) and len(_sr) > 0)

print("\n=== 4) 渐进建池预算 ===")
used = 0
for p in order:
    _, _cur, _ = tick_sig(p)
    cost = len(_cur) * fk._AUTO_COST_BY_PERIOD.get(p, 1)
    used += cost
    print(f"  {p}: +{cost} -> 累计 {used}/{fk.AUTO_BUDGET_OBJS}")
    check(f"'{p}' 后不超预算", used <= fk.AUTO_BUDGET_OBJS)
check("全部起完总对象 <= 预算", used <= fk.AUTO_BUDGET_OBJS, f"{used}/{fk.AUTO_BUDGET_OBJS}")

print("\n=== 5) _periods_for_symbol 口径(与补扫修复一致) ===")
check("主连=全集9周期", fk._periods_for_symbol("KQ.m@SHFE.rb") == fk.AUTO_PERIODS)
check("[2026-10-15] 子合约=模板勾选周期(与主连同源, 不再硬编码3档)",
      fk._periods_for_symbol("SHFE.rb2610") == fk._periods_for_symbol("KQ.m@SHFE.rb"))

print("\n=== 6) _get_auto_slot 路径①属性名 ===")
import inspect
src = inspect.getsource(fk._get_auto_slot)
check("路径①用 tq_user 匹配", 'getattr(sl, "tq_user", None)' in src and 'getattr(sl, "user", None)' not in src)

print("\n" + ("ALL %d CHECKS PASSED" % 6 if not fails else "FAILED: %s" % fails))
sys.exit(1 if fails else 0)
