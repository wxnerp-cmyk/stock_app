# -*- coding: utf-8 -*-
"""
监控扫描信号历史入库/查询模块。

用途：
1. 每次全市场扫描完成后，把命中信号异步写入 MySQL (d_lnx_tqhq.t_scan_signal_history)。
2. 提供历史复盘查询接口：按时间范围、周期、合约、方向、信号类型筛选。
"""
import json
import time
import uuid
import threading
import traceback
from datetime import datetime, timedelta

from services import futures_db


def _row_display_name(sym, real):
    """[2026-11-04] 库读路径的行名称, 与内存实时行同口径(scan_engine._symbol_display_name:
    主连=品种中文+主连月份, 子合约=中文+码)。

    旧逻辑只走 futures_db.option_underlying_name(期权标的专用), 对 KQ.m@SHFE.sp /
    KQ.m@CFFEX.TS 等主连代码返回空 -> 实时 tab 落库回读的行显示原始代码(用户实锤)。
    scan_engine 对本模块是函数内懒加载, 运行期反向引用无循环导入。"""
    try:
        from services import scan_engine as _se
        nm = _se._symbol_display_name(sym or "", real or "")
        if nm and nm not in (sym, real):
            return nm
    except Exception:
        pass
    try:
        nm = futures_db.option_underlying_name(real) or futures_db.option_underlying_name(sym)
        if nm and nm not in (sym, real):
            return nm
    except Exception:
        pass
    return real or sym or "-"


_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS t_scan_signal_history (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    batch_id VARCHAR(32) NOT NULL,
    scan_time DATETIME NOT NULL,
    period VARCHAR(16) NOT NULL,
    symbol VARCHAR(64) NOT NULL,
    real_symbol VARCHAR(64),
    side VARCHAR(16) NOT NULL,
    signal_type VARCHAR(32) NOT NULL,
    rule_id VARCHAR(64),
    rule_name VARCHAR(128),
    trigger_time DATETIME,
    close_price DECIMAL(18, 6),
    `change` DECIMAL(18, 6),
    change_pct DECIMAL(10, 4),
    zero_line DECIMAL(18, 6),
    zero_distance DECIMAL(18, 6),
    description TEXT,
    signal_json JSON,
    create_time DATETIME DEFAULT NOW(),
    INDEX idx_scan_time (scan_time),
    INDEX idx_period_trigger (period, trigger_time),
    INDEX idx_symbol (symbol),
    INDEX idx_side_type (side, signal_type),
    INDEX idx_batch (batch_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""


# 🔴 [2026-10-20 21:00] 业务唯一键(补数/监控并行 + 重复补判的幂等地基)。
#   背景(用户诉求): "补充发现有重复的, 就不补充, 意味着监控已经补进去了" ——
#     补扫线程与实时监控会判定同一根 bar(停机重启/多账户并行补数时必然发生),
#     原表只有 PRIMARY(id) + 普通索引, save_scan_signals 是裸 INSERT,
#     同一信号会被写成多行(前端重复弹窗/复盘条数虚高)。
#   口径: (period, symbol, rule_id, signal_type, trigger_time) 唯一。
#     - 不含 real_symbol: 换月后同一根 bar 重新落库算"同一信号"(主连口径), 不重复出行;
#     - 不含 side/batch_id/scan_time: 同一规则同一根 bar 的方向/批次本就唯一;
#     - rule_id/trigger_time 可空: MySQL 唯一索引视 NULL 互不相等, 空值行不去重
#       (历史遗留的极少数无 trigger_time 信号, 属可接受损耗)。
_ADD_UNIQUE_SQL = ("ALTER TABLE t_scan_signal_history "
                   "ADD UNIQUE KEY uk_sig (period, symbol, rule_id, signal_type, trigger_time)")
# 存量重复行清理(保留每组最小 id); MySQL 多表 DELETE 不支持 LIMIT, 用派生表绕开
# "不能在同一语句中引用目标表" 的限制, 每轮限量分批删, 避免大表长时间锁表。
# 🔴 [2026-10-20 实锤修正] 旧形状(五列自连接 t1 JOIN t2 + 外层 id IN 包装)在
#   DELETE 目标表同时出现在子查询里时被优化器绑定成相关求值: LIMIT 5000 实际只
#   匹配 337 行(独立 SELECT 同形状实锤), 清理"假完成"后 ALTER 必挂 1062, 自愈
#   永远建不上唯一键。新形状: 重复组键物化成派生表 d(与目标表不同名, 无自连接
#   混淆), 连接条件全部等值 + t1.id > d.min_id, 实测 LIMIT 10 精确删 10 行。
# 🔴 派生表里显式加 `rule_id IS NOT NULL AND trigger_time IS NOT NULL`:
#   GROUP BY 会把 NULL 键归为一组, 而唯一键把 NULL 视为互不相等(不去重)——
#   两者口径必须一致, 否则误删全 NULL 键历史信号(不可逆)。等值连接本身也
#   永不匹配 NULL, 双保险。新写入已把 None 归一成 ""(见 save_scan_signals)。
_DEDUP_SQL = """
    DELETE FROM t_scan_signal_history
    WHERE id IN (
        SELECT * FROM (
            SELECT t1.id FROM t_scan_signal_history t1
            JOIN (
                SELECT period, symbol, rule_id, signal_type, trigger_time, MIN(id) AS min_id
                FROM t_scan_signal_history
                GROUP BY period, symbol, rule_id, signal_type, trigger_time
                HAVING COUNT(*) > 1 AND rule_id IS NOT NULL AND trigger_time IS NOT NULL
            ) d
              ON t1.period = d.period AND t1.symbol = d.symbol
             AND t1.signal_type = d.signal_type
             AND t1.rule_id = d.rule_id
             AND t1.trigger_time = d.trigger_time
             AND t1.id > d.min_id
            LIMIT %s
        ) _tmp
    )
"""


# 🔴 [2026-10-20] 唯一键自愈守卫: save_scan_signals 每次调用都走 ensure_table ->
#   _ensure_unique_key, 重启后首批落库会多个周期线程同时撞上"索引未建" -> 并发跑
#   ALTER/清理互相 1062 拖慢全体落库。非阻塞锁: 只有一个线程执行清理+建索引,
#   其它线程直接返回(它们的 INSERT 不被任何东西挡住, 无需等待)。
_UK_LOCK = threading.Lock()


def _ensure_unique_key(cur):
    """给信号表加唯一键 uk_sig; 存量有重复行则先分批清理(保留最小 id)再建。

    幂等: 已存在直接返回; 并发下别的连接先建好 -> 1061 视为成功。
    任何失败都只打印不抛出 —— 唯一键是"锦上添花"的去重层, 落库主路径
    还有 scan_store._existing_keys 的事先去重兜底, 不能因为它挡住写库。
    """
    try:
        cur.execute("SHOW INDEX FROM t_scan_signal_history WHERE Key_name=%s", ("uk_sig",))
        if cur.fetchone():
            return
    except Exception as e:
        print(f"[scan_history] 唯一键检查失败(跳过): {e}")
        return
    if not _UK_LOCK.acquire(blocking=False):
        return                      # 别的线程正在清理/建索引, 本线程无需等待
    try:
        try:
            cur.execute(_ADD_UNIQUE_SQL)
            print("[scan_history] 已加唯一键 uk_sig(period,symbol,rule_id,signal_type,trigger_time)")
            return
        except Exception as e:
            msg = str(e)
            if "1061" in msg or "Duplicate key name" in msg:
                return                  # 并发下别的连接已建好
            if "1062" not in msg and "Duplicate entry" not in msg:
                print(f"[scan_history] 加唯一键失败(忽略, 不影响写入): {e}")
                return
        # 1062 = 存量重复行 -> 先清理再建
        print("[scan_history] 信号表存在重复行, 开始分批清理(保留每组最小 id)...")
        try:
            total = 0
            for _i in range(200):       # 分批上限: 200 x 5000 = 100 万行, 足够
                cur.execute(_DEDUP_SQL, (5000,))
                n = cur.rowcount or 0
                total += n
                if n < 5000:
                    break
            if total:
                print(f"[scan_history] 重复行清理完成: 删除 {total} 行")
            cur.execute(_ADD_UNIQUE_SQL)
            print("[scan_history] 重复行清理后已加唯一键 uk_sig")
        except Exception as e:
            print(f"[scan_history] 清理重复行/加唯一键失败(忽略, 不影响写入): {e}")
    finally:
        _UK_LOCK.release()


def _get_conn():
    return futures_db.get_connection()


def ensure_table():
    """幂等建表 + 追加阈值/算子列(旧表兼容) + 业务唯一键(幂等去重)。

    关键: 必须先设较短的 lock_wait_timeout —— MySQL 元数据锁等待默认长达 1 年,
    若此处直接 ALTER 遇上锁会【永久卡死后台写线程】(2026-08-31 事故: 线程泄漏 +
    列始终补不上, INSERT 持续报 Unknown column 'threshold')。
    """
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION lock_wait_timeout=5")
            cur.execute(_CREATE_TABLE_SQL)
            # 先查再 ALTER(避免不兼容的 IF NOT EXISTS 语法, 也避免无谓抢锁);
            # 并发下若别的连接已加上, 1060 视为成功。
            for col, ddl in (
                ("threshold", "ALTER TABLE t_scan_signal_history ADD COLUMN threshold DECIMAL(18,6)"),
                ("op", "ALTER TABLE t_scan_signal_history ADD COLUMN op VARCHAR(8)"),
            ):
                try:
                    cur.execute("SHOW COLUMNS FROM t_scan_signal_history LIKE %s", (col,))
                    if cur.fetchone():
                        continue
                    for _i in range(3):          # 短暂锁竞争: 最多重试 3 次
                        try:
                            cur.execute(ddl)
                            break
                        except Exception as ae:
                            msg = str(ae)
                            if "Duplicate column" in msg or "1060" in msg:
                                break            # 别的连接已加上
                            if "Lock wait timeout" in msg or "1205" in msg:
                                time.sleep(1)
                                continue
                            raise
                except Exception as e:
                    print(f"[scan_history] 补列 {col} 失败: {e}")
                    raise
            # 🔴 [2026-10-20 21:00] 唯一键(幂等地基): 失败不影响写库, 故单独 try
            _ensure_unique_key(cur)
        conn.commit()
    except Exception as e:
        # 不要静默吞掉: 建表/补列失败后续 INSERT 还会报 Unknown column, 打印以便定位。
        print(f"[scan_history] ensure_table 失败: {e}")
        raise
    finally:
        conn.close()


def _parse_dt(s):
    """把 ISO / 常用字符串转成 datetime。"""
    if not s:
        return None
    s = str(s).strip().replace('T', ' ')
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt)
        except Exception:
            pass
    return None


def save_scan_signals(scan_result):
    """把一次扫描结果中的全部信号写入历史表（在后台线程调用，不阻塞 HTTP 返回）。"""
    if not scan_result or not scan_result.get("ok"):
        return 0
    try:
        ensure_table()
    except Exception as e:
        # 建表/补列失败不应静默: 否则后续 INSERT 报 Unknown column 时难以定位。
        print(f"[scan_history] ensure_table 调用失败, 后续写入可能异常: {e}")

    batch_id = uuid.uuid4().hex[:16]
    scan_time = _parse_dt(scan_result.get("scan_time")) or datetime.now()
    period = scan_result.get("period", "day")

    rows = []
    for side, key in (("long", "long"), ("short", "short")):
        for item in scan_result.get(key, []):
            symbol = item.get("symbol", "")
            real_symbol = item.get("real_symbol", "")
            close_price = item.get("close")
            change = item.get("change")
            change_pct = item.get("change_pct")
            for sig in item.get("signals", []):
                trigger_time = _parse_dt(sig.get("trigger_time"))
                zero_line = sig.get("zero_line")
                zero_distance = sig.get("zero_distance")
                threshold = sig.get("threshold")
                op = sig.get("op")
                description = sig.get("desc") or ""
                try:
                    signal_json = json.dumps(sig, ensure_ascii=False, default=str)
                except Exception:
                    signal_json = "{}"
                rows.append((
                    batch_id, scan_time, period, symbol, real_symbol, side,
                    # 🔴 [2026-10-20 21:00] None -> "" 归一: signal_type/rule_id 是唯一键
                    #   组成列, 显式 None 会绕开唯一索引(NULL 互不相等)导致去不住重;
                    #   且 signal_type 列是 NOT NULL, None 在严格模式直接报错。
                    sig.get("type") or "", sig.get("rule_id") or "", sig.get("name") or "",
                    trigger_time,
                    close_price if close_price is not None else None,
                    change if change is not None else None,
                    change_pct if change_pct is not None else None,
                    zero_line if zero_line is not None else None,
                    zero_distance if zero_distance is not None else None,
                    threshold if threshold is not None else None,
                    op if op is not None else None,
                    description, signal_json
                ))
    if not rows:
        return 0

    # 🔴 [2026-10-20 21:00] INSERT IGNORE: 命中唯一键 uk_sig 的重复信号静默跳过
    #   ("补充发现有重复的, 就不补充")。实时监控/盘内补扫/多账户补数会判定同一根 bar,
    #   靠这一行保证库里同一信号只有一条。pymysql 的 executemany 会把本句改写成
    #   多行 VALUES 单条发送, 重复行逐行跳过、不影响同批其他行。
    sql = """
        INSERT IGNORE INTO t_scan_signal_history
            (batch_id, scan_time, period, symbol, real_symbol, side, signal_type,
             rule_id, rule_name, trigger_time, close_price, `change`, change_pct,
             zero_line, zero_distance, threshold, op, description, signal_json)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.executemany(sql, rows)
        conn.commit()
        return cur.rowcount      # INSERT IGNORE 下 = 真正插入的行数(重复行不计)
    except Exception as e:
        print(f"[scan_history] 写入失败: {e}\n{traceback.format_exc()}")
        return 0
    finally:
        conn.close()


def query_history(start=None, end=None, period=None, symbol=None, side=None,
                  signal_type=None, limit=200, offset=0):
    """查询历史信号列表。"""
    ensure_table()
    where = ["1=1"]
    params = []
    if start:
        dt = _parse_dt(start)
        if dt:
            where.append("scan_time >= %s")
            params.append(dt)
    if end:
        dt = _parse_dt(end)
        if dt:
            where.append("scan_time <= %s")
            params.append(dt)
    if period:
        where.append("period = %s")
        params.append(period)
    if symbol:
        where.append("(symbol LIKE %s OR real_symbol LIKE %s)")
        like = f"%{symbol}%"
        params.extend([like, like])
    if side:
        where.append("side = %s")
        params.append(side)
    if signal_type:
        where.append("signal_type = %s")
        params.append(signal_type)

    w = " AND ".join(where)
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT batch_id, scan_time, period, symbol, real_symbol, side,
                           signal_type, rule_id, rule_name, trigger_time, close_price,
                           `change`, change_pct, zero_line, zero_distance, threshold, op, description
                    FROM t_scan_signal_history
                    WHERE {w}
                    ORDER BY scan_time DESC, id DESC
                    LIMIT %s OFFSET %s""",
                tuple(params + [int(limit), int(offset)])
            )
            rows = cur.fetchall()
            cur.execute(
                f"SELECT COUNT(*) FROM t_scan_signal_history WHERE {w}",
                tuple(params)
            )
            total = cur.fetchone()[0]
    finally:
        conn.close()

    cols = [
        "batch_id", "scan_time", "period", "symbol", "real_symbol", "side",
        "signal_type", "rule_id", "rule_name", "trigger_time", "close_price",
        "change", "change_pct", "zero_line", "zero_distance", "threshold", "op", "description"
    ]
    # 兼容前端渲染: 实时/回溯统一用 close 字段名
    cols.append("close")
    rows = [list(row) + [row[10]] for row in rows]  # close_price 复制为 close
    out = []
    for row in rows:
        d = {cols[i]: row[i] for i in range(len(cols))}
        for k in ("scan_time", "trigger_time"):
            if d.get(k):
                try:
                    d[k] = d[k].strftime("%Y-%m-%d %H:%M")
                except Exception:
                    pass
        d["display_name"] = _row_display_name(d.get("symbol"), d.get("real_symbol"))
        out.append(d)
    return {"total": total, "rows": out}


def query_session_signals(start=None, end=None, period=None, limit=3000):
    """按盘次时间范围取信号(含 signal_json), 供监控启动/盘次切换时回填本盘已产生的信号。

    与 query_history 的区别: 这里按 scan_time 范围取、带完整 signal_json 以便原样还原信号对象,
    并按 id 升序(回填后由累积器统一按 trigger_time 排序)。
    """
    ensure_table()
    where = ["1=1"]
    params = []
    if start:
        dt = _parse_dt(start)
        if dt:
            where.append("scan_time >= %s")
            params.append(dt)
    if end:
        dt = _parse_dt(end)
        if dt:
            where.append("scan_time <= %s")
            params.append(dt)
    if period:
        where.append("period = %s")
        params.append(period)

    w = " AND ".join(where)
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT symbol, real_symbol, side, trigger_time, close_price, `change`,
                           change_pct, signal_json
                    FROM t_scan_signal_history
                    WHERE {w}
                    ORDER BY id ASC
                    LIMIT %s""",
                tuple(params + [int(limit)])
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    out = []
    for r in rows:
        sig = {}
        try:
            raw = r[7]
            sig = json.loads(raw) if raw else {}
        except Exception:
            sig = {}
        if not isinstance(sig, dict):
            sig = {}
        out.append({
            "symbol": r[0], "real_symbol": r[1], "side": r[2], "trigger_time": r[3],
            "close_price": r[4], "change": r[5], "change_pct": r[6], "signal": sig,
        })
    return out


def max_trigger_time_since(start_s, periods=None):
    """返回 scan_time >= start_s 的信号里最大的 trigger_time(可按周期过滤)。

    [2026-10-29] 供补扫闸门的"分钟覆盖性判定"用: 判断今天分钟信号的落库进度
    是否覆盖到当前应有的位置(进程中途死过再拉起时, 盘中空白+尾盘零星落库,
    旧口径"有落库就跳过"会被骗过)。MAX 聚合走 idx_scan_time 范围扫, 毫秒级。
    trigger_time 列为 ISO 文本, 字典序=时间序, MAX 语义正确。
    """
    sql = "SELECT MAX(trigger_time) FROM t_scan_signal_history WHERE scan_time >= %s"
    args = [start_s]
    if periods:
        sql += " AND period IN (%s)" % ",".join(["%s"] * len(periods))
        args.extend(periods)
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            row = cur.fetchone()
            return row[0] if row else None
    finally:
        try:
            conn.close()
        except Exception:
            pass


def query_range_signals(start=None, end=None, period=None, side=None, limit=5000,
                        need_order=True, by_scan_time=False,
                        trigger_start=None, trigger_end=None):
    """按时间范围取信号(含 period / display_name / signal 对象), 供「当天」视图与历史列表合并展示。

    与 query_history 的差别: 返回还原后的 signal 对象(前端实时表格需要 signals数组);
    与 query_session_signals 的差别: 额外返回 period 与 display_name, 支持 side 过滤。

    [2026-11-09] trigger_start / trigger_end: 额外按【信号所属 bar 的时间】(trigger_time)
    过滤。start/end 过滤的是 scan_time(落库时间), 两者不是一回事 —— 补扫/回扫历史 K 线
    窗口时, 历史 bar 的信号会以"今天落库"的身份写进来(11-09 实锤: 一条 bar_time=
    11-02 14:00 的铁矿石 15m 死叉在 11-09 10:48 落库, scan_time=今天)。当天视图只按
    scan_time 查就会把这种上一交易日的信号当成今天的显示出来, 而前端分钟级只显示
    HH:MM, 用户看到的就是一个"还没到的 14:00"。默认 None = 旧行为不变。

    need_order=False(2026-10-09 新增): 只需"有没有/取少量任意行"时关掉排序。
    表已78 万行、当天可达 20 万, 而 `ORDER BY trigger_time` 用不上 idx_period_trigger
    (首列是 period, 而按时间范围查的查询不带 period) -> filesort 排序全量。
    只判存在性的场景(如补扫判定)传 False 可直接走 idx_scan_time 范围扫, 毫秒级返回。
    注意: 关闭排序后返回的行顺序不确定, 仅供"只判断有无"的用途。

    by_scan_time=True(2026-10-09 新增, 性能关键): 排序键换成**已有索引的 scan_time**,
    走 idx_scan_time 的 Backward index scan, 消除 filesort。实测同一"当天"查询:
      ORDER BY trigger_time(原)   -> 15.8~23.9s / LIMIT 1200~5000
      ORDER BY scan_time DESC(新) -> 0.06~0.14s / 同样行数, 去重后品种数 56(反而更全)
    适用前提: 调用方下游按 symbol 去重(b[side][sym] = dict(it)), 只关心"每个品种最新一条",
    不关心跨品种的 trigger_time 先后 —— 满足时用本模式, 不满足则保持默认。
    """
    ensure_table()
    where = ["1=1"]
    params = []
    if start:
        dt = _parse_dt(start)
        if dt:
            where.append("scan_time >= %s")
            params.append(dt)
    if end:
        dt = _parse_dt(end)
        if dt:
            where.append("scan_time <= %s")
            params.append(dt)
    if period:
        where.append("period = %s")
        params.append(period)
    if side:
        where.append("side = %s")
        params.append(side)
    # [2026-11-09] 当天视图专用: 只认 bar 时间落在当前交易日内的信号(见函数注释)。
    # 与上面的 scan_time 窗口是 AND 关系; 仍走 idx_scan_time 做范围扫, 回表再过滤。
    if trigger_start:
        dt = _parse_dt(trigger_start)
        if dt:
            where.append("trigger_time >= %s")
            params.append(dt)
    if trigger_end:
        dt = _parse_dt(trigger_end)
        if dt:
            where.append("trigger_time <= %s")
            params.append(dt)

    w = " AND ".join(where)
    # 排序键优先级: by_scan_time(走 idx_scan_time 逆序, 无filesort) > need_order(原 trigger_time)
    if not need_order:
        order_sql = ""
    elif by_scan_time:
        order_sql = "ORDER BY scan_time DESC, id DESC"
    else:
        order_sql = "ORDER BY trigger_time ASC, id ASC"
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT symbol, real_symbol, side, period, trigger_time, close_price,
                           `change`, change_pct, signal_type, rule_name, signal_json,
                           scan_time
                    FROM t_scan_signal_history
                    WHERE {w}
                    {order_sql}
                    LIMIT %s""",
                tuple(params + [int(limit)])
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    out = []
    for r in rows:
        sig = {}
        try:
            sig = json.loads(r[10]) if r[10] else {}
        except Exception:
            sig = {}
        if not isinstance(sig, dict):
            sig = {}
        # [2026-11-26] 检出时刻: scan_time=信号真正落库的时刻, 与 trigger_time(bar 起点)严格区分。
        #   原先只有 MACD 幻影表 t_scan_edge_signal 带 detected_at; KDJ 幻影走正式信号表,
        #   查询没取 scan_time -> 页面无法在触发时间下显示检出小字。此处补进 signal 对象,
        #   前端仅对 phantom 信号展示, 普通金叉/死叉仍只显示触发时间(用户口径)。
        if r[11] is not None:
            try:
                sig["detected_at"] = r[11].strftime("%Y-%m-%d %H:%M:%S")
            except Exception:
                sig["detected_at"] = str(r[11])
        tt = r[4]
        try:
            tt = tt.strftime("%Y-%m-%d %H:%M") if tt else None
        except Exception:
            tt = str(tt) if tt else None
        sym, real = r[0], r[1]
        out.append({
            "symbol": sym, "real_symbol": real, "side": r[2], "period": r[3],
            "trigger_time": tt,
            "close_price": r[5], "change": r[6], "change_pct": r[7],
            "signal_type": r[8], "rule_name": r[9],
            "display_name": _row_display_name(sym, real),
            "signal": sig,
        })
    return out


def query_stats(start=None, end=None, period=None, symbol=None, side=None, signal_type=None):
    """统计聚合：在 query_history 同样的筛选条件下, 返回汇总与分布。"""
    ensure_table()
    where = ["1=1"]
    params = []
    if start:
        dt = _parse_dt(start)
        if dt:
            where.append("scan_time >= %s"); params.append(dt)
    if end:
        dt = _parse_dt(end)
        if dt:
            where.append("scan_time <= %s"); params.append(dt)
    if period:
        where.append("period = %s"); params.append(period)
    if symbol:
        where.append("(symbol LIKE %s OR real_symbol LIKE %s)")
        like = f"%{symbol}%"; params.extend([like, like])
    if side:
        where.append("side = %s"); params.append(side)
    if signal_type:
        where.append("signal_type = %s"); params.append(signal_type)

    w = " AND ".join(where)
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT COUNT(*),
                           SUM(CASE WHEN side='long' THEN 1 ELSE 0 END),
                           SUM(CASE WHEN side='short' THEN 1 ELSE 0 END),
                           COUNT(DISTINCT symbol)
                    FROM t_scan_signal_history WHERE {w}""",
                tuple(params)
            )
            total, long_c, short_c, distinct_sym = cur.fetchone()

            cur.execute(
                f"SELECT period, COUNT(*) FROM t_scan_signal_history WHERE {w} GROUP BY period ORDER BY COUNT(*) DESC",
                tuple(params)
            )
            by_period = [{"period": r[0], "cnt": r[1]} for r in cur.fetchall()]

            cur.execute(
                f"""SELECT COALESCE(NULLIF(rule_name,''), signal_type), COUNT(*)
                    FROM t_scan_signal_history WHERE {w}
                    GROUP BY COALESCE(NULLIF(rule_name,''), signal_type) ORDER BY COUNT(*) DESC LIMIT 12""",
                tuple(params)
            )
            by_type = [{"name": r[0], "cnt": r[1]} for r in cur.fetchall()]

            cur.execute(
                f"""SELECT DATE(scan_time), COUNT(*) FROM t_scan_signal_history WHERE {w}
                    GROUP BY DATE(scan_time) ORDER BY DATE(scan_time)""",
                tuple(params)
            )
            by_day = [{"day": str(r[0]), "cnt": r[1]} for r in cur.fetchall()]

            cur.execute(
                f"""SELECT real_symbol, symbol, COUNT(*) c FROM t_scan_signal_history WHERE {w}
                    GROUP BY real_symbol, symbol ORDER BY c DESC LIMIT 10""",
                tuple(params)
            )
            top_symbols = [{"real_symbol": r[0], "symbol": r[1], "cnt": r[2]} for r in cur.fetchall()]
    finally:
        conn.close()

    return {
        "total": total or 0,
        "long_count": long_c or 0,
        "short_count": short_c or 0,
        "distinct_symbols": distinct_sym or 0,
        "by_period": by_period,
        "by_type": by_type,
        "by_day": by_day,
        "top_symbols": top_symbols,
    }
