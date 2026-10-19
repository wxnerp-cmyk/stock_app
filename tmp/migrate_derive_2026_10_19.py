# -*- coding: utf-8 -*-
"""派生制数据迁移(2026-10-19): 归档并清理 15m/30m/60m 的孤儿 bar/ind/coverage

背景: 2026-10-19 之前, 15m/30m/60m 各自独立订阅天勤并各写一份 bar/ind/coverage。
      派生制上线后, 这三个周期改为【由 5m 本地派生】(实测与天勤直取逐根 100% 一致),
      load_window 不再读它们、ingest 也不再写它们 —— 存量行成为【孤儿】:
        · 不再更新(coverage 停在旧值, 与实际运行状态不符 -> 覆盖统计失真)
        · 不再被读取(纯占空间; 实测 112,830 行)
      它们的全部内容都能由 5m 重新派生出来, 删除零信息损失。

安全设计:
  1. 默认【dry-run】, 只打印将影响的行数, 不动数据。
  2. --apply 才真正执行, 且先把孤儿行【归档】进 t_kline_bar_bak20261019 等表,
     可用 --rollback 一键回滚。
  3. 只动 15m/30m/60m; 1m/5m/day/week/month/quarter 一律不碰。
  4. week/month/quarter 本来就归并到 day(无独立行), 不在清理范围。

用法:
  python tmp/migrate_derive_2026_10_19.py                # dry-run, 看影响面
  python tmp/migrate_derive_2026_10_19.py --apply        # 归档 + 删除
  python tmp/migrate_derive_2026_10_19.py --rollback     # 从归档表恢复
"""
import sys

import pymysql

sys.path.insert(0, r"D:\mylog\stock_app")

DB = dict(host="192.168.0.106", port=3304, user="zhq", password="zhq1",
          database="d_lnx_tqhq", connect_timeout=15, read_timeout=300)
ORPHAN = ("15m", "30m", "60m")
BAK = "_bak20261019"

TABLES = ("t_kline_bar", "t_kline_bar_ind", "t_kline_coverage", "t_kline_roll")


def q(conn, sql, args=None):
    with conn.cursor() as cur:
        cur.execute(sql, args or ())
        return cur.fetchall()


def main():
    apply_ = "--apply" in sys.argv
    rollback = "--rollback" in sys.argv
    conn = pymysql.connect(**DB)
    try:
        if rollback:
            print("=== 回滚: 从归档表恢复 15m/30m/60m ===")
            for t in TABLES:
                bt = t + BAK
                if not q(conn, "SHOW TABLES LIKE %s", (bt,)):
                    print("  跳过 %s(归档表不存在)" % bt)
                    continue
                n = q(conn, "SELECT COUNT(*) FROM %s" % bt)[0][0]
                if n:
                    q(conn, "INSERT INTO %s SELECT * FROM %s" % (t, bt))
                q(conn, "DROP TABLE %s" % bt)
                print("  恢复 %s: %d 行" % (t, n))
            conn.commit()
            print("回滚完成")
            return

        print("=== 派生制孤儿数据清理 (15m/30m/60m) ===")
        print("模式: %s" % ("APPLY(会写库)" if apply_ else "DRY-RUN(只读)"))
        total = 0
        for t in TABLES:
            cols = [r[0] for r in q(conn, "SHOW COLUMNS FROM %s" % t)]
            if "period" not in cols:
                print("  %-18s 无 period 列, 跳过" % t)
                continue
            ph = ",".join(["%s"] * len(ORPHAN))
            n = q(conn, "SELECT COUNT(*) FROM %s WHERE period IN (%s)" % (t, ph), ORPHAN)[0][0]
            total += n
            print("  %-18s 孤儿行 = %d" % (t, n))
        print("  合计 = %d 行" % total)

        # 对照: 源周期(会被保留并继续增长)
        for p in ("1m", "5m", "day"):
            try:
                n = q(conn, "SELECT COUNT(*) FROM t_kline_bar WHERE period=%s", (p,))[0][0]
                print("  [保留] t_kline_bar period=%-4s %d 行" % (p, n))
            except Exception as e:
                print("  [保留] period=%s 读取失败: %s" % (p, str(e)[:80]))

        if not apply_:
            print("\nDRY-RUN 结束, 未改动任何数据。加 --apply 执行(会先归档再删)。")
            return

        print("\n=== 执行: 归档 + 删除 ===")
        for t in TABLES:
            bt = t + BAK
            cols = [r[0] for r in q(conn, "SHOW COLUMNS FROM %s" % t)]
            if "period" not in cols:
                continue
            q(conn, "DROP TABLE IF EXISTS %s" % bt)
            q(conn, "CREATE TABLE %s LIKE %s" % (bt, t))
            ph = ",".join(["%s"] * len(ORPHAN))
            q(conn, "INSERT INTO %s SELECT * FROM %s WHERE period IN (%s)" % (bt, t, ph), ORPHAN)
            q(conn, "DELETE FROM %s WHERE period IN (%s)" % (t, ph), ORPHAN)
            n = q(conn, "SELECT COUNT(*) FROM %s" % bt)[0][0]
            print("  %-18s -> 归档 %s: %d 行, 原表已清" % (t, bt, n))
        conn.commit()
        print("\n完成。回滚: python tmp/migrate_derive_2026_10_19.py --rollback")
    finally:
        conn.close()


if __name__ == "__main__":
    main()