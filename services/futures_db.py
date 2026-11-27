# -*- coding: utf-8 -*-
"""
期货/期权到期日 MySQL 数据库操作
数据库: d_lnx_tqhq (MySQL 8.0, 端口 3304)
表: t_futures_expiry (期货到期), t_option_expiry (期权行权), t_product_info (品种名称)
"""
import pymysql
import ssl as _ssl
import datetime
import os
import queue
import threading
import time
import configparser

# 🔴 [2026-10-28] TLS 上下文全局缓存(修"期货监控首屏 4~11s"):
#   pymysql 每条新连接都会 _create_ssl_ctx -> ssl.create_default_context() +
#   load_default_certs(), Windows 上要加载整个系统证书库 —— 实测单次 ~170ms 且为
#   纯 Python 持 GIL。连接池(16)不够用时每次溢出借还都新建 TLS 连接, py-spy 实测
#   全进程 ~23% 采样烧在 _load_windows_store_certs, 所有请求线程被卡成碎片。
#   同参数的 SSLContext 全进程只建一次(SLLContext.wrap_socket 线程安全, 官方允许共享),
#   PREFERRED 语义不变(建出的 ctx 参数与原路径完全一致), 建连开销降到毫秒级。
_orig_create_ssl_ctx = pymysql.connections.Connection._create_ssl_ctx
_SSL_CTX_CACHE = {}
# 🔴 必须用 RLock: _cached_create_ssl_ctx 持锁调 _orig_create_ssl_ctx -> 内部
#   create_default_context -> load_default_certs -> _cached_load_default_certs
#   会在【同一线程】再次抢这把锁; 普通 Lock 直接自死锁(启动挂死, 2026-10-28 实锤,
#   与 _PRELOAD_LOCK 当年的坑同源)。
_SSL_CTX_LOCK = threading.RLock()
_DEF_CERTS = {}


def _cached_create_ssl_ctx(self, sslp):
    try:
        if isinstance(sslp, _ssl.SSLContext):
            return sslp
        key = (sslp.get("ca"), sslp.get("capath"),
               sslp.get("check_hostname"), str(sslp.get("verify_mode")))
    except Exception:
        return _orig_create_ssl_ctx(self, sslp)
    with _SSL_CTX_LOCK:
        ctx = _SSL_CTX_CACHE.get(key)
        if ctx is None:
            ctx = _orig_create_ssl_ctx(self, sslp)
            _SSL_CTX_CACHE[key] = ctx
        return ctx


pymysql.connections.Connection._create_ssl_ctx = _cached_create_ssl_ctx

# 🔴 [2026-10-28] 第二层: ssl.SSLContext.load_default_certs 进程级缓存。
#   除 MySQL 外, tx 兜底(urllib)、东财(requests)、天勤(websockets) 每条新 TLS 连接
#   也都会 load_default_certs -> _load_windows_store_certs 加载整个 Windows 证书库,
#   单次 ~170ms 纯 Python 持 GIL; 盘中 tx 轮询 1~3 次/s 直接烧掉约 1/4 个核,
#   是"盘中点击期货监控 4~10s 才出数据"的另一半根因(py-spy 实测占全进程 12~23% 采样)。
#   首次加载后缓存 DER 证书列表, 后续新连接用 cadata 拼接注入(毫秒级)。
#   只影响"系统默认证书库"路径; 显式传 cafile/capath/cadata 的调用不受影响。
#   回滚: 删除本段 monkey-patch 即恢复原行为。
def _cached_load_default_certs(self, purpose=_ssl.Purpose.SERVER_AUTH,
                               cafile=None, capath=None, cadata=None):
    if cafile or capath or cadata:
        return _orig_load_default_certs(self, purpose, cafile, capath, cadata)
    key = getattr(purpose, "name", str(purpose))
    with _SSL_CTX_LOCK:
        ders = _DEF_CERTS.get(key)
        if ders is None:
            _orig_load_default_certs(self, purpose)
            try:
                ders = tuple(self.get_ca_certs(binary_form=True) or [])
            except Exception:
                ders = ()
            _DEF_CERTS[key] = ders
            return None
    if not ders:
        return None
    try:
        self.load_verify_locations(cadata=b"".join(ders))
    except Exception:
        _orig_load_default_certs(self, purpose)


_orig_load_default_certs = _ssl.SSLContext.load_default_certs
_ssl.SSLContext.load_default_certs = _cached_load_default_certs

# 库配置来源优先级: 1) 环境变量 APP_CONFIG 指向的 config.ini(安装版 launcher 会设);
#                      2) 脚本同目录 config.ini;  3) 内置默认值(dev 环境走这条)。
# ⚠ 这只是【兜底】: 运行期若收到网关(stock_main)随注册下发的库配置, 会被 apply_db_config()
#   就地覆盖 —— 网关才是配置的唯一来源, 库里改地址只改网关一份即可。
_CONFIG_FILE = None


def _load_db_config(defaults):
    global _CONFIG_FILE
    cfg_path = os.environ.get("APP_CONFIG")
    if not (cfg_path and os.path.isfile(cfg_path)):
        here = os.path.dirname(os.path.abspath(__file__))
        cand = os.path.join(here, "config.ini")
        if os.path.isfile(cand):
            cfg_path = cand
    if cfg_path and os.path.isfile(cfg_path):
        try:
            cp = configparser.ConfigParser()
            cp.read(cfg_path, encoding="utf-8")
            if cp.has_section("database"):
                d = dict(defaults)
                for k in ("host", "port", "user", "password", "database", "charset"):
                    if cp.has_option("database", k):
                        v = cp.get("database", k).strip()
                        if k == "port":
                            try:
                                v = int(v)
                            except Exception:
                                pass
                        d[k] = v
                _CONFIG_FILE = cfg_path
                return d
        except Exception:
            pass
    return dict(defaults)


DB_CONFIG = _load_db_config({
    "host": "192.168.0.106",
    "port": 3304,
    "user": "zhq",
    "password": "zhq1",
    "database": "d_lnx_tqhq",
    "charset": "utf8mb4",
    # 🔴 [2026-11-04] 客户端超时三件套: 实测 /api/ivp 请求线程在 pymysql._read_bytes
    #   永久阻塞(py-spy 实锤, 3 线程卡死) —— MySQL 侧连接被服务端单方面卡死/半开时,
    #   socket 无超时 = 请求线程永久挂死 + 池连接只漏不还。有超时后死连接 -> 异常 ->
    #   借用方 except -> 下次 get_connection ping 不过自动丢弃重连, 自愈。
    "connect_timeout": 10,
    "read_timeout": 30,
    "write_timeout": 30,
})

# ===== 连接池：避免每次查询都新建 TCP 连接(远程 MySQL 握手约 60ms/次) =====
# 实测未池化时，单次 chain_panel 请求约 4 次 get_connection()，浪费 ~240ms。
# 池化后连接复用，ping 探活，close() 不再真正断开而是归还池中。
# 🔴 [2026-10-28] maxsize 16 -> 48: 本进程 ~25+ 线程会并发借用(backfill/slot/edge-scan/
#   请求线程/optrate/tech...), 超过 16 的部分每次借还都新建+真关 TLS 连接(churn),
#   配合上面的证书加载问题直接拖垮全局。48 覆盖峰值并发后, 新建只在冷启动发生。
_POOL = queue.Queue(maxsize=48)


class _PooledConnection:
    """连接池包装：除 close()/ping()/open 外，所有属性/方法均透传给底层真实连接。"""
    def __init__(self, conn):
        self._c = conn

    def __getattr__(self, name):
        return getattr(self._c, name)

    def close(self):
        # 归还池中而非真正关闭
        _return_connection(self._c)

    def ping(self, reconnect=True):
        return self._c.ping(reconnect=reconnect)

    @property
    def open(self):
        return getattr(self._c, "open", False)


def _return_connection(conn):
    try:
        if getattr(conn, "open", False):
            try:
                # 🔴 [2026-10-22] 归还前必须回滚结束事务: pymysql 默认 autocommit=False +
                #   REPEATABLE READ, 只读请求的 SELECT 会开启事务并持有当刻快照; 不回滚就
                #   归还, 下一个借用的请求读到的还是旧快照 —— 新提交的行"不可见",
                #   造成幻影信号/查询结果"闪没几秒又闪回"(2026-10-22 实锤根因)。
                #   对已 commit 的连接 rollback 是无害空操作; 对漏 commit 的写连接,
                #   丢弃未提交变更本就是调用方 bug, 不该带病回池。
                conn.rollback()
            except Exception:
                pass
            _POOL.put_nowait(conn)
            return
    except Exception:
        pass
    try:
        conn.close()
    except Exception:
        pass


def _drain_pool():
    """清空连接池: 切换数据库时必须调用, 否则池里还挂着指向旧库的连接。"""
    closed = 0
    while True:
        try:
            conn = _POOL.get_nowait()
        except queue.Empty:
            break
        try:
            conn.close()
            closed += 1
        except Exception:
            pass
    return closed


DB_SOURCE = 'local'          # 当前库配置来源(local / gateway / refresh), 便于排障
DB_SWITCH_COUNT = 0          # 运行期切库次数


def apply_db_config(cfg, source='gateway'):
    """采用网关下发的数据库配置(就地合并进 DB_CONFIG)。

    就地 update 而不是整体替换对象, 是为了让所有 `futures_db.DB_CONFIG` 的既有引用
    (stock_tech / stock_kline 里直接取 cfg 建连的地方) 自动生效, 无需逐个改调用点。
    配置确有变化时清空连接池 —— 否则池中旧连接仍会把查询打到旧库上。
    返回 True 表示库配置发生了实际变化。
    """
    global DB_SOURCE, DB_SWITCH_COUNT
    if not cfg:
        return False
    patch = {}
    for k in ('host', 'port', 'user', 'password', 'database', 'charset'):
        v = cfg.get(k)
        if v is None or v == '':
            continue
        if k == 'port':
            try:
                v = int(v)
            except Exception:
                continue
        patch[k] = v
    if not patch:
        return False
    changed = any(str(DB_CONFIG.get(k)) != str(v) for k, v in patch.items())
    if not changed:
        DB_SOURCE = source
        return False
    DB_CONFIG.update(patch)
    DB_SOURCE = source
    DB_SWITCH_COUNT += 1
    closed = _drain_pool()
    print('[DB配置] 已切换数据库 -> %s:%s/%s (来源=%s, 关闭旧连接 %d 个)'
          % (DB_CONFIG.get('host'), DB_CONFIG.get('port'), DB_CONFIG.get('database'),
             source, closed), flush=True)
    return True


def db_config_desc():
    """给日志/自检用的一行描述(不含口令)。"""
    return '%s:%s/%s (来源=%s)' % (DB_CONFIG.get('host'), DB_CONFIG.get('port'),
                                   DB_CONFIG.get('database'), DB_SOURCE)


def get_connection(cfg=None):
    """从连接池取一个可用连接(自动探活)，池空则新建。调用方照常 conn.close() 即可归还。"""
    cfg = cfg or DB_CONFIG
    try:
        conn = _POOL.get_nowait()
        if conn is not None and getattr(conn, "open", False):
            try:
                conn.ping(reconnect=True)
                return _PooledConnection(conn)
            except Exception:
                pass
    except queue.Empty:
        pass
    return _PooledConnection(pymysql.connect(**cfg))


# ========== 定时下载用的【有效账户缓存列表】(2026-09-08 需求) ==========
# 项目启动时加载所有有效账户; 后台线程定期刷新(剔除过期/停用, 加入新有效账户);
# 下载任务无有效账户时暂停并等待 _SYNC_WAKE 唤醒(用户关联新有效账户后由刷新线程置位)。
_SYNC_ACCOUNT_CACHE = []            # list of dict {id,user,pass,expiry}
_SYNC_CACHE_LOCK = threading.Lock()
_SYNC_WAKE = threading.Event()
_SYNC_CACHE_REFRESH_SEC = 60

def _decrypt_tq_pass(cipher):
    """天勤密码 Fernet 解密; 失败按明文兜底(迁移前旧数据)。"""
    import hashlib, base64
    try:
        from cryptography.fernet import Fernet
        raw = os.environ.get('TQ_PASS_KEY') or 'stock-dev-default-passkey-change-me'
        key = base64.urlsafe_b64encode(hashlib.sha256(raw.encode()).digest())
        return Fernet(key).decrypt(cipher.encode()).decode()
    except Exception:
        return cipher


def _load_valid_sync_accounts():
    """从 DB 载入所有【有效】账户(启用且未过期), 返回 list of dict。"""
    out = []
    try:
        conn = get_connection()
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT id, tq_username, tq_password FROM tq_accounts "
                "WHERE status=1 AND (expiry IS NULL OR expiry > NOW())")
            for aid, user, cipher in cur.fetchall():
                out.append({'id': aid, 'user': user, 'pass': _decrypt_tq_pass(cipher)})
        finally:
            conn.close()
    except Exception as e:
        print(f"[同步缓存] 载入有效账户失败: {e}", flush=True)
    return out


def init_sync_account_cache():
    """项目启动时调用: 加载所有有效账户到缓存列表。"""
    global _SYNC_ACCOUNT_CACHE
    with _SYNC_CACHE_LOCK:
        _SYNC_ACCOUNT_CACHE = _load_valid_sync_accounts()
    n = len(_SYNC_ACCOUNT_CACHE)
    print(f"[同步缓存] 初始化有效账户 {n} 个" + ("" if n else " (暂无可用的有效账户, 下载将暂停直至关联有效账户)"), flush=True)


def refresh_sync_account_cache():
    """后台线程: 定期刷新有效账户缓存。剔除过期/停用, 加入新有效账户。
    当缓存由空变非空(用户关联了新有效账户)时置位 _SYNC_WAKE 唤醒暂停的下载。"""
    global _SYNC_ACCOUNT_CACHE
    while True:
        try:
            new_list = _load_valid_sync_accounts()
            with _SYNC_CACHE_LOCK:
                was_empty = len(_SYNC_ACCOUNT_CACHE) == 0
                added = [a['user'] for a in new_list
                         if a['id'] not in {x['id'] for x in _SYNC_ACCOUNT_CACHE}]
                _SYNC_ACCOUNT_CACHE = new_list
                now_nonempty = len(new_list) > 0
            if (was_empty and now_nonempty) or added:
                _SYNC_WAKE.set()
                msg = "发现新的有效账户, 已唤醒暂停的下载" if (was_empty and now_nonempty) else f"新增有效账户: {', '.join(added)}"
                print(f"[同步缓存] {msg}", flush=True)
        except Exception as e:
            print(f"[同步缓存] 刷新异常: {e}", flush=True)
        time.sleep(_SYNC_CACHE_REFRESH_SEC)


def get_sync_account():
    """从缓存取一个有效账户 (user, pass); 缓存为空返回 (None, None)。
    多账户时每次轮换(用到末尾), 实现负载均衡。"""
    with _SYNC_CACHE_LOCK:
        if not _SYNC_ACCOUNT_CACHE:
            return None, None
        acct = _SYNC_ACCOUNT_CACHE[0]
        _SYNC_ACCOUNT_CACHE.append(_SYNC_ACCOUNT_CACHE.pop(0))  # 轮换
        return acct['user'], acct['pass']


def get_sync_account_or_wait(max_wait=None):
    """取得有效账户; 若无则暂停下载、等待唤醒(用户关联新有效账户会唤醒), 直到有账户或超时。
    max_wait=None 表示无限等待(用于定时下载: 直到用户关联有效账户才继续); 否则超时返回 (None,None)。"""
    if max_wait:
        deadline = time.time() + max_wait
    while True:
        u, p = get_sync_account()
        if u:
            return u, p
        with _SYNC_CACHE_LOCK:
            nonempty = bool(_SYNC_ACCOUNT_CACHE)
        if nonempty:
            continue
        _SYNC_WAKE.clear()
        remaining = None
        if max_wait:
            remaining = max(1, deadline - time.time())
            if remaining <= 0:
                return None, None
        print("[同步] 当前无有效账户, 暂停下载, 等待用户关联有效账户...", flush=True)
        _SYNC_WAKE.wait(remaining if remaining is not None else 3600)


def batch_upsert_expiry(records):
    """批量插入或更新到期日数据"""
    if not records:
        return 0
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            sql = """
                INSERT INTO t_futures_expiry
                    (symbol, exchange, exchange_name, product_code, product_name, contract_month, expire_date, data_source, create_time)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
                ON DUPLICATE KEY UPDATE
                    expire_date = VALUES(expire_date),
                    data_source = VALUES(data_source),
                    create_time = NOW()
            """
            cur.executemany(sql, records)
        conn.commit()
        return cur.rowcount
    finally:
        conn.close()


def query_by_month(year, month):
    """查询指定月份期货到期日，JOIN 品种名称表获取中文名"""
    contract_month = f"{str(year)[-2:]}{month:02d}"
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT e.symbol, COALESCE(p.exchange_name, e.exchange_name),
                       COALESCE(p.product_name, e.product_name), e.expire_date
                FROM t_futures_expiry e
                LEFT JOIN t_product_info p ON e.exchange=p.exchange AND e.product_code=p.product_code
                WHERE e.contract_month = %s
                ORDER BY e.expire_date, e.exchange
            """, (contract_month,))
            rows = cur.fetchall()
    finally:
        conn.close()

    from collections import defaultdict
    result = defaultdict(lambda: {"exchange": "", "products": []})
    for symbol, ex_name, prod_name, expire_date in rows:
        d_str = expire_date.strftime("%Y-%m-%d") if isinstance(expire_date, datetime.date) else str(expire_date)[:10]
        existing = [p[1] for p in result[d_str].get("products", [])]
        if prod_name not in existing:
            result[d_str]["exchange"] = ex_name
            result[d_str]["products"].append((symbol, prod_name))
    return dict(result)


def query_option_by_month(year, month):
    """查询指定月份(按行权日 exercise_date)的期权行权日, 按标的合约分组.
    注意: 商品期权行权日通常早于其合约月(如 b2610 期权 2026-09-16 行权, 合约月为 2610),
    故按行权日所在月份过滤, 保证日历上落在正确的行权日."""
    ym = f"{year}{month:02d}"
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT symbol, exchange_name, underlying, option_class,
                       strike_price, exercise_date
                FROM t_option_expiry
                WHERE DATE_FORMAT(exercise_date, %s) = %s
                ORDER BY underlying, strike_price, option_class
            """, ("%Y%m", ym))
            rows = cur.fetchall()
    finally:
        conn.close()

    from collections import defaultdict
    result = defaultdict(lambda: {"exchange": "", "underlyings": defaultdict(lambda: {"calls": [], "puts": [], "name": ""})})
    for symbol, ex_name, underlying, opt_class, strike, ex_date in rows:
        d_str = ex_date.strftime("%Y-%m-%d") if isinstance(ex_date, datetime.date) else str(ex_date)[:10]
        result[d_str]["exchange"] = ex_name
        ud = result[d_str]["underlyings"][underlying]
        if not ud["name"]:
            ud["name"] = option_underlying_name(underlying)
        entry = {"symbol": symbol, "strike": float(strike), "exercise_date": d_str}
        if opt_class in ("CALL", "看涨"):
            ud["calls"].append(entry)
        else:
            ud["puts"].append(entry)
    return dict(result)


def query_option_chain(underlying, exercise_date=None):
    """按标的(underlying, 即对应期货合约代码如 SHFE.cu2608)查询其完整期权链
    返回结构: {underlying, exchange, exercise_dates, strikes:[{strike,call,put}], count}
    参数 exercise_date: 可选, 形如 '2026-09-23'。若指定, 仅返回该行权日的合约;
                     若为 None, 返回所有行权日的合约(按 strike 聚合, 同一 strike 可能
                     来自不同行权日, 此时 strikes 列表中 call/put 仅取最早行权日)。
    [2026-11-18 污染修复] 未指定 exercise_date 时默认排除"行权日早于今天"的合约:
      1) 组合合约(郑商所 MSC/大商所 -MS- 等)属过期系列却挂在现月份 underlying 下,
         "同 strike 取最早行权日"会让它压过真单腿合约, IV/费率反解出崩值(菜油 0.7% 事故);
      2) ETF 期权(上交所/深交所 8 位期权号)各月份共用同一 underlying, 已过期月份同样
         会遮蔽当前月份。两类都靠本过滤排除; 需要历史链的调用方请显式传 exercise_date。
    无数据返回 None
    """
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            if exercise_date:
                cur.execute("""
                    SELECT symbol, exchange_name, option_class, strike_price, contract_month, exercise_date
                    FROM t_option_expiry
                    WHERE underlying = %s
                    ORDER BY strike_price, option_class, exercise_date
                """, (underlying,))
            else:
                cur.execute("""
                    SELECT symbol, exchange_name, option_class, strike_price, contract_month, exercise_date
                    FROM t_option_expiry
                    WHERE underlying = %s AND exercise_date >= CURDATE()
                    ORDER BY strike_price, option_class, exercise_date
                """, (underlying,))
            rows = cur.fetchall()
    finally:
        conn.close()
    if not rows:
        return None
    from collections import defaultdict
    exchange = rows[0][1]
    strikes = defaultdict(lambda: {"call": None, "put": None})
    ex_dates = set()
    for symbol, ex_name, opt_class, strike, contract_month, ex_date in rows:
        d_str = ex_date.strftime("%Y-%m-%d") if hasattr(ex_date, "strftime") else str(ex_date)[:10]
        # 若指定 exercise_date, 跳过非匹配行
        if exercise_date and d_str != exercise_date:
            continue
        s = float(strike)
        entry = {"symbol": symbol, "exercise": d_str, "contract_month": contract_month}
        if opt_class in ("CALL", "看涨"):
            # 同 strike + 同方向只取第一行（按 ORDER BY exercise_date ASC）
            if strikes[s]["call"] is None:
                strikes[s]["call"] = entry
        else:
            if strikes[s]["put"] is None:
                strikes[s]["put"] = entry
        ex_dates.add(d_str)
    ordered = sorted(strikes.keys())
    return {
        "underlying": underlying,
        "exchange": exchange,
        "exercise_dates": sorted(ex_dates),
        "exercise_date_filter": exercise_date,
        "strikes": [{"strike": k, "call": strikes[k]["call"], "put": strikes[k]["put"]} for k in ordered],
        "count": len(rows),
    }


def resolve_underlying_matches(underlying):
    """将输入的期货关联值解析为库中实际存在的 option underlying 列表.
    精确匹配优先; 否则按品种前缀(如 SHFE.cu -> SHFE.cu2508, DCE.b -> DCE.b2610)匹配.
    品种匹配要求前缀之后紧跟数字, 避免误匹配(如 DCE.b 不匹配 DCE.bz2610).
    返回 [] 表示库中无对应期权数据."""
    if not underlying:
        return []
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            # 1) 精确匹配(点击期货日历传来的具体合约)，优先未到期
            cur.execute("SELECT DISTINCT underlying FROM t_option_expiry WHERE underlying=%s AND exercise_date >= CURDATE()", (underlying,))
            exact = [r[0] for r in cur.fetchall()]
            if exact:
                return exact
            # 2) 品种前缀: 去掉尾随数字得到品种前缀(含交易所), 匹配 "前缀+数字" 的标的；只取未到期并按行权日升序
            pre = "".join(c for c in underlying if not c.isdigit())
            if not pre:
                return []
            like = pre + "%"
            cur.execute("SELECT DISTINCT underlying, exercise_date FROM t_option_expiry WHERE underlying LIKE %s AND exercise_date >= CURDATE() ORDER BY exercise_date", (like,))
            cands = [r[0] for r in cur.fetchall()]
            out = []
            for c in cands:
                rest = c[len(pre):] if c.startswith(pre) else c
                if rest and rest[0].isdigit():
                    out.append(c)
            return out
    finally:
        conn.close()


def get_underlying_months_with_days(underlying):
    """返回同品种所有期权标的 [(underlying, exercise_date_str, remaining_days), ...]，按行权日升序。
    用于期权链页面的"期权标的"下拉框：选择某品种后列出其全部可交易月份 + 剩余天数。
    例如 underlying='SHFE.cu2609' -> [('SHFE.cu2508','2026-07-27',-21),('SHFE.cu2609','2026-08-25',8),...]"""
    if not underlying:
        return []
    pre = "".join(c for c in underlying if not c.isdigit())
    if not pre:
        return []
    like = pre + "%"
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT underlying, exercise_date FROM t_option_expiry WHERE underlying LIKE %s AND exercise_date >= CURDATE() ORDER BY exercise_date",
                (like,),
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    out = []
    today = datetime.date.today()
    for u, ex in rows:
        ds = ex.strftime("%Y-%m-%d") if hasattr(ex, "strftime") else str(ex)[:10]
        try:
            ed = datetime.date.fromisoformat(ds)
            rem = (ed - today).days
        except Exception:
            rem = None
        # 仅保留"品种前缀后紧跟数字"的标的，避免 DCE.b 误匹配 DCE.bz
        rest = u[len(pre):] if u.startswith(pre) else u
        if rest and rest[0].isdigit():
            out.append((u, ds, rem))
    # 去重（同一标的可能因多行权日重复），保留较早行权日
    seen = {}
    for u, ds, rem in out:
        if u not in seen:
            seen[u] = (u, ds, rem)
    return list(seen.values())


def get_nearest_underlying(prefix):
    """按品种前缀(如 SHFE.cu, DCE.b)返回最近的期权标的 underlying。
    规则：优先选行权日≥今天且最近的；没有未到期则选已到期中最晚的。
    找不到返回 None。"""
    if not prefix:
        return None
    pre = "".join(c for c in prefix if not c.isdigit())
    if not pre:
        return None
    like = pre + "%"
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            # 优先只取未到期（含当日）
            cur.execute(
                "SELECT DISTINCT underlying, exercise_date FROM t_option_expiry WHERE underlying LIKE %s AND exercise_date >= CURDATE() ORDER BY exercise_date",
                (like,),
            )
            rows = cur.fetchall()
            # 没有未到期则回退到全部（取最晚到期）
            if not rows:
                cur.execute(
                    "SELECT DISTINCT underlying, exercise_date FROM t_option_expiry WHERE underlying LIKE %s ORDER BY exercise_date DESC",
                    (like,),
                )
                rows = cur.fetchall()
    finally:
        conn.close()
    today = datetime.date.today()
    cands = []
    for u, ex in rows:
        rest = u[len(pre):] if u.startswith(pre) else u
        if not (rest and rest[0].isdigit()):
            continue
        ds = ex.strftime("%Y-%m-%d") if hasattr(ex, "strftime") else str(ex)[:10]
        try:
            ed = datetime.date.fromisoformat(ds)
            rem = (ed - today).days
        except Exception:
            continue
        cands.append((rem, ed, u))
    if not cands:
        return None
    # 优先未到期（rem>=0）中 rem 最小；否则已到期中 rem 最大（绝对值最小）
    future = [c for c in cands if c[0] >= 0]
    if future:
        future.sort(key=lambda x: x[0])
        return future[0][2]
    cands.sort(key=lambda x: -x[0])
    return cands[0][2]


def get_option_expiry_days_map():
    """一次性返回 {期货品种前缀: {'d': 临期期权剩余天数, 'u': 临期标的期货短码}}，
    如 {'SHFE.ag': {'d': 12, 'u': 'ag2612'}, 'DCE.m': {'d': 5, 'u': 'm2611'}, ...}。
    数据源 t_option_expiry(期权日历同步入库)。按 underlying 去掉尾部数字得到品种前缀
    (SHFE.ag2508 -> SHFE.ag / CZCE.UR508 -> CZCE.UR)，每个前缀取最近行权日(>=今天)那条期权：
    d=该行权日剩余天数, u=该期权标的期货短码(DCE.m2611 -> m2611)。
    代码与天数取自同一条期权记录 -> 同源可对比(页面校验"代码月份 vs 天数"是否吻合)。
    供期货监控合约列"临期合约[剩余天数]"显示：一次全量查询 + 上层模块缓存，零额外行情订阅。
    SSE./SZSE. 的 ETF/指数期权标的(SSE.000300 去数字后仅剩 'SSE.')自动跳过。"""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT underlying, MIN(exercise_date) FROM t_option_expiry "
                "WHERE exercise_date >= CURDATE() GROUP BY underlying"
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    today = datetime.date.today()
    best = {}
    for u, ex in rows:
        i = len(u) - 1
        while i >= 0 and u[i].isdigit():
            i -= 1
        pre = u[:i + 1]
        # 前缀须形如 "交易所.品种字母"(尾部为字母); 过滤指数/ETF标的(SSE. )与异常
        if not pre or pre.endswith(".") or not pre[-1].isalpha():
            continue
        ds = ex.strftime("%Y-%m-%d") if hasattr(ex, "strftime") else str(ex)[:10]
        try:
            days = (datetime.date.fromisoformat(ds) - today).days
        except Exception:
            continue
        short = u.split(".", 1)[1] if "." in u else u   # DCE.m2611 -> m2611
        info = best.get(pre)
        if info is None or days < info["d"]:
            best[pre] = {"d": days, "u": short}
    return best


# ===================== 平值隐波历史（HIV/IVP 数据基座, 2026-11-02） =====================
# 用途: 期货监控合约列 sub 的「隐波百分位 IVP」= 当前平值 IV 在过去一年(250交易日)序列中的百分位。
# 数据来源: option_rate 后台扫描每轮算好的平值 IV(CALL/PUT 平均) -> 每轮 upsert 当日一条,
# 当日值随扫描自动覆盖为最新(收盘后的最后一次即当日口径); HIV 回填慢进程(盘后)也写这张表。
_IV_HIST_TABLE_READY = False


_IV_HIST_TABLES = ('t_option_iv_hist', 't_option_iv_hist_30d')
# [2026-11-12 strict 模式] 按竞品定义, 历史序列改用 30d 影子表; 两表分别记录建表状态。
_IV_HIST_TABLE_READY_SET = set()


def _check_iv_hist_table(table):
    """表名白名单: 只由本模块常量传入, 杜绝拼接注入。"""
    if table not in _IV_HIST_TABLES:
        raise ValueError('invalid iv hist table: %s' % table)
    return table


def ensure_iv_hist_table(table='t_option_iv_hist'):
    """幂等建 IV 历史表(主表 / 30d 影子表); 每表只 DDL 一次。"""
    global _IV_HIST_TABLE_READY
    table = _check_iv_hist_table(table)
    if table in _IV_HIST_TABLE_READY_SET:
        return
    if table == 't_option_iv_hist' and _IV_HIST_TABLE_READY:
        _IV_HIST_TABLE_READY_SET.add(table)
        return
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS %s ("
                " id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                " prefix VARCHAR(16) NOT NULL COMMENT '品种前缀 如 DCE.m',"
                " day DATE NOT NULL,"
                " iv DOUBLE NOT NULL COMMENT '平值ATM隐波(小数, CALL/PUT平均)',"
                " update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
                " UNIQUE KEY uk_prefix_day (prefix, day)"
                ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4" % table
            )
        conn.commit()
        _IV_HIST_TABLE_READY_SET.add(table)
        if table == 't_option_iv_hist':
            _IV_HIST_TABLE_READY = True
    finally:
        conn.close()


def upsert_iv_hist(items, table='t_option_iv_hist'):
    """批量写入当日平值 IV: items=[(prefix, 'YYYY-MM-DD', iv), ...]; 同 prefix+day 覆盖。

    [2026-11-12] table 可选 t_option_iv_hist_30d: strict 模式按竞品定义把「每日一个
    30 天固定期限收盘观测」追加进影子表, 主表(legacy 前月序列)保持不动, 便于一键回退。
    """
    if not items:
        return
    table = _check_iv_hist_table(table)
    ensure_iv_hist_table(table)
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO %s (prefix, day, iv) VALUES (%%s, %%s, %%s) "
                "ON DUPLICATE KEY UPDATE iv=VALUES(iv)" % table,
                items,
            )
        conn.commit()
    finally:
        conn.close()


_IV_SERIES_CACHE = {'ts': 0.0, 'data': {}}
_IV_SERIES_LOCK = threading.Lock()
_IV_SERIES_TTL = 600.0   # [2026-11-04] 进程内缓存 10min: 历史序列日内最多变一次(当日 upsert),
#                          请求路径不必反复全量拉 1.5 万行 —— 实测盘中 GIL 饱和(103线程/CPU109%)时,
#                          这笔全站最大单笔读在 app 内被放大到 35~60s+(裸跑 0.23s), 是 /api/ivp
#                          间歇性挂死的根因(每 300s TTL 过期必撞一次)。

def get_iv_hist_series():
    """返回 {prefix: [iv, iv, ...]} 按日升序(IVP 排名只需序列不需日期)。
    [2026-11-04] 进程内缓存 10min(线程安全), 大读移出请求热路径。"""
    now = time.time()
    with _IV_SERIES_LOCK:
        if now - _IV_SERIES_CACHE['ts'] < _IV_SERIES_TTL:
            return _IV_SERIES_CACHE['data']
    ensure_iv_hist_table()
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT prefix, day, iv FROM t_option_iv_hist ORDER BY prefix, day"
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    out = {}
    for pre, _d, iv in rows:
        try:
            out.setdefault(pre, []).append(float(iv))
        except (TypeError, ValueError):
            continue
    with _IV_SERIES_LOCK:
        _IV_SERIES_CACHE.update({'ts': now, 'data': out})
    return out


# ===================== IVP 口径模式开关（2026-11-10） =====================
# legacy = 现值/历史都用「最临到期前月 + 最新成交价」（上线既有口径）
# 30d    = 现值/历史都用「近月+次月按剩余天数插值到 30 天 + 买卖中间价」（对齐竞品
#          「平值隐波(1个月滚动窗口)」）。由盘后全量回填脚本在成功后写入，
#          未回填完成前 app 保持 legacy，避免现值与历史混期限；删掉该行即回滚。
_IVP_META_READY = False


def ensure_ivp_meta_table():
    global _IVP_META_READY
    if _IVP_META_READY:
        return
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS t_ivp_meta ("
                " k VARCHAR(32) NOT NULL PRIMARY KEY,"
                " v VARCHAR(64) NOT NULL,"
                " update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"
                ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
            )
        conn.commit()
        _IVP_META_READY = True
    finally:
        conn.close()


def get_ivp_mode():
    """返回 'legacy' / '30d' / 'strict'。表不存在或读取失败一律回落 legacy（安全侧）。

    strict = 严格按竞品「平值隐波(1个月滚动窗口)的现值处于过去一年历史数据中的
    百分位」定义: 分母读 30d 影子表, 分子用同口径实时值, 无样本门槛。
    """
    try:
        ensure_ivp_meta_table()
        conn = get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT v FROM t_ivp_meta WHERE k='ivp_mode'")
                row = cur.fetchone()
        finally:
            conn.close()
        return (row[0] if row and row[0] in ('legacy', '30d', 'strict') else 'legacy')
    except Exception:
        return 'legacy'


def set_ivp_mode(mode):
    """只允许 legacy / 30d / strict；由回填脚本调用，失败向上抛以便脚本不误切模式。"""
    if mode not in ('legacy', '30d', 'strict'):
        raise ValueError('invalid ivp mode: %s' % mode)
    ensure_ivp_meta_table()
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO t_ivp_meta (k, v) VALUES ('ivp_mode', %s) "
                "ON DUPLICATE KEY UPDATE v=VALUES(v)", (mode,))
        conn.commit()
    finally:
        conn.close()


def get_exchange_default_underlying(exchange):
    """按交易所代码返回该交易所下最近行权日的期权标的 underlying。
    优先选行权日≥今天且最近的；没有未到期则选已到期中最晚的。"""
    if not exchange:
        return None
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT underlying, exercise_date FROM t_option_expiry "
                "WHERE exchange=%s AND exercise_date >= CURDATE() ORDER BY exercise_date",
                (exchange,),
            )
            rows = cur.fetchall()
            if not rows:
                cur.execute(
                    "SELECT DISTINCT underlying, exercise_date FROM t_option_expiry "
                    "WHERE exchange=%s ORDER BY exercise_date DESC",
                    (exchange,),
                )
                rows = cur.fetchall()
    finally:
        conn.close()
    if not rows:
        return None
    today = datetime.date.today()
    cands = []
    for u, ex in rows:
        ds = ex.strftime("%Y-%m-%d") if hasattr(ex, "strftime") else str(ex)[:10]
        try:
            ed = datetime.date.fromisoformat(ds)
            rem = (ed - today).days
        except Exception:
            continue
        cands.append((rem, u))
    if not cands:
        return None
    future = [c for c in cands if c[0] >= 0]
    if future:
        future.sort(key=lambda x: x[0])
        return future[0][1]
    cands.sort(key=lambda x: -x[0])
    return cands[0][1]


def list_option_underlyings_by_exchange():
    """返回全部期权标的按交易所分组，用于期权目录页的品种树。
    结构: [(exchange_code, exchange_name, [(underlying, nearest_exercise_date_str), ...]), ...]
    按交易所代码排序，每个交易所内标的按行权日升序。只返回未到期(含当日)标的。"""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT underlying, exchange, exchange_name, MIN(exercise_date) "
                "FROM t_option_expiry WHERE exercise_date >= CURDATE() "
                "GROUP BY underlying, exchange, exchange_name "
                "ORDER BY exchange, MIN(exercise_date)"
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    if not rows:
        return []
    # 交易所展示顺序(商品/股指/ETF)
    order = ["SHFE", "INE", "DCE", "CZCE", "GFEX", "CFFEX", "SSE", "SZSE"]
    grouped = {}
    for underlying, exchange, ex_name, ex_date in rows:
        ds = ex_date.strftime("%Y-%m-%d") if hasattr(ex_date, "strftime") else str(ex_date)[:10]
        grouped.setdefault(exchange, {"name": ex_name or exchange, "items": []})
        grouped[exchange]["items"].append((underlying, ds))
    out = []
    for ex in order:
        if ex in grouped:
            out.append((ex, grouped[ex]["name"], grouped[ex]["items"]))
    # 补充未在预定顺序中的交易所
    for ex in grouped:
        if ex not in order:
            out.append((ex, grouped[ex]["name"], grouped[ex]["items"]))
    return out


# 期权品种前缀 -> 中文名(覆盖常见商品/股指/ETF期权, 命中不到时回退显示前缀)
PROD_NAME = {
    # 上期所
    "SHFE.cu": "沪铜", "SHFE.al": "沪铝", "SHFE.zn": "沪锌", "SHFE.pb": "沪铅",
    "SHFE.ni": "沪镍", "SHFE.sn": "沪锡", "SHFE.ao": "氧化铝", "SHFE.alu": "铝合金",
    "SHFE.au": "沪金", "SHFE.ag": "沪银", "SHFE.rb": "螺纹钢", "SHFE.fu": "燃料油",
    "SHFE.bu": "沥青", "SHFE.br": "BR橡胶", "SHFE.ru": "橡胶", "SHFE.sp": "纸浆",
    # 大商所
    "DCE.a": "豆一", "DCE.b": "豆二", "DCE.c": "玉米", "DCE.cs": "玉米淀粉",
    "DCE.eb": "苯乙烯", "DCE.eg": "乙二醇", "DCE.i": "铁矿石", "DCE.jd": "鸡蛋",
    "DCE.l": "塑料", "DCE.lg": "原木", "DCE.lh": "生猪", "DCE.m": "豆粕",
    "DCE.p": "棕榈油", "DCE.pg": "液化石油气", "DCE.pp": "聚丙烯", "DCE.v": "PVC", "DCE.y": "豆油",
    # 郑商所(库内暂无, 预留)
    "CZCE.TA": "PTA", "CZCE.MA": "甲醇", "CZCE.SR": "白糖", "CZCE.CF": "棉花",
    "CZCE.OI": "菜油", "CZCE.RM": "菜粕", "CZCE.CJ": "红枣", "CZCE.AP": "苹果",
    "CZCE.SA": "纯碱", "CZCE.UR": "尿素", "CZCE.PF": "短纤", "CZCE.SF": "硅铁",
    "CZCE.SM": "锰硅", "CZCE.PK": "花生", "CZCE.FG": "玻璃", "CZCE.ZC": "动力煤",
    "CZCE.PR": "瓶片", "CZCE.PX": "对二甲苯", "CZCE.SH": "烧碱",
    # 广期所
    "GFEX.si": "工业硅", "GFEX.lc": "碳酸锂", "GFEX.ps": "多晶硅",
    "GFEX.pd": "钯", "GFEX.pt": "铂",
    # 上期能源
    "INE.sc": "原油", "INE.lu": "低硫燃油", "INE.nr": "20号胶",
    # 中金所股指(标的形如 SSE.000300)
    "SSE.000016": "上证50股指", "SSE.000300": "沪深300股指", "SSE.000852": "中证1000股指",
    # ETF(免费版暂无, 预留)
    "SSE.50ETF": "50ETF", "SSE.300ETF": "300ETF", "SZSE.500ETF": "500ETF",
    "DCE.bz": "苯乙烯",
}
# 补充库内偶发缺漏/历史并存代码(优先于 t_product_info 自动加载)
PROD_NAME.update({
    "SHFE.op": "胶版纸", "SHFE.ad": "铝合金",
    "DCE.jm": "焦煤", "DCE.j": "焦炭",
    "INE.bc": "国际铜",
    "CZCE.PL": "瓶片",
    # 中金所(2026-10-14 补: 子合约监控纳入了 CFFEX 品种, 原表只有 IF 在
    # t_product_info 里能查到, 国债期货 T/TF/TS/TL 查不到 -> 页面显示原始代码)。
    # 显示口径对齐文华 WH6/东方财富习惯写法。
    "CFFEX.IF": "沪深300股指", "CFFEX.IC": "中证500股指",
    "CFFEX.IH": "上证50股指", "CFFEX.IM": "中证1000股指",
    "CFFEX.T": "10年期国债", "CFFEX.TF": "5年期国债",
    "CFFEX.TS": "2年期国债", "CFFEX.TL": "30年期国债",
    # 2026-10-22 补充: 实际监控池在用、但名称字典与 t_product_info 均缺失的品种
    #   (实测 t_kline_coverage/t_scan_signal_history 中查不到中文名的全部 5 个)。
    #   官方名取自 t_futures_expiry.product_name(剥尾随月份), 胶合板用官方全称(非"胶板"简写)。
    "CZCE.JR": "粳稻", "CZCE.RI": "早稻", "CZCE.RS": "菜籽",
    "DCE.bb": "胶合板", "INE.ec": "欧线集运",
    # 2026-11-19 补: 郑商所葵花籽油期权标的 CZCE.SO(天勤官方名"葵花籽油2705")。
    #   此前 t_option_expiry 里 CZCE.SO705/SO707 因缺映射显示裸码, t_product_info/t_futures_expiry 均无此品种。
    "CZCE.SO": "葵花籽油",
})

# 品种中文名 DB 映射缓存(来自 t_product_info, 覆盖全市场期货/期权品种, 含 PROD_NAME 未列者)
_PROD_NAME_DB = None


def _load_prod_name_db():
    """从 t_product_info 加载 交易所.品种字母 -> 中文名, 进程内缓存一次。
    另从 t_futures_expiry 取清洗后的品种名做【缺口兜底】: 覆盖 t_product_info 缺失的品种
    (如 胶合板/欧线集运/稻谷类), 使监控池新增任何品种都自动获得中文名, 无需手工维护字典。
    DB 不可用时回退空字典。"""
    global _PROD_NAME_DB
    if _PROD_NAME_DB is not None:
        return _PROD_NAME_DB
    d = {}
    try:
        conn = get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT exchange, product_code, product_name FROM t_product_info")
                for e, p, n in cur.fetchall():
                    if e and p and n:
                        d[f"{e}.{p}"] = n
                # [2026-10-22] 缺口兜底: t_futures_expiry 按 (exchange, product_code) 去重,
                # 剥掉 product_name 尾随月份数字, 仅填补 t_product_info 未覆盖者。
                try:
                    cur.execute(
                        "SELECT DISTINCT exchange, product_code, product_name "
                        "FROM t_futures_expiry WHERE product_name IS NOT NULL AND product_name <> ''")
                    import re as _re
                    for e, p, raw in cur.fetchall():
                        key = f"{e}.{p}"
                        if key in d or not (e and p and raw):
                            continue
                        _clean = _re.sub(r"\d+$", "", raw or "")
                        if _clean and _clean != p:
                            d[key] = _clean
                except Exception:
                    pass
        finally:
            conn.close()
    except Exception as _e:
        print(f"[品种名] t_product_info 加载失败, 仅用内置映射: {_e}")
    _PROD_NAME_DB = d
    return d


def _prod_name_lookup(exchange, prod):
    """品种键 交易所.字母 -> 中文名: 内置 PROD_NAME 优先, 回退 t_product_info。"""
    key = f"{exchange}.{prod}"
    if key in PROD_NAME:
        return PROD_NAME[key]
    return _load_prod_name_db().get(key)

# 交易所代码 -> 中文名(用于目录页分区标题)
EXCHANGE_CN = {
    "SHFE": "上期所", "INE": "上期能源", "DCE": "大商所", "CZCE": "郑商所",
    "GFEX": "广期所", "CFFEX": "中金所", "SSE": "上交所", "SZSE": "深交所",
}

# ETF 期权标的代码 -> 中文名(标的形如 SSE.510050 / SZSE.159915)
ETF_NAME = {
    "510050": "50ETF", "510300": "300ETF", "510500": "500ETF",
    "588000": "科创50ETF", "588080": "科创50ETF",
    "159901": "深100ETF", "159915": "创业板ETF", "159919": "300ETF", "159922": "500ETF",
}

# 中金所指数期权产品字母 -> 中文名(用于合约代码转换, symbol 形如 CFFEX.IO2608C4000)
INDEX_OPT_PROD = {"IO": "沪深300股指", "HO": "上证50股指", "MO": "中证1000股指"}


def _prod_letters(code):
    """提取合约代码中的产品字母前缀(如 cu2608C80000 -> cu, IO2608C4000 -> IO, RM608 -> RM)。"""
    import re
    m = re.match(r"([A-Za-z]+)", code or "")
    return m.group(1) if m else ""


def option_underlying_name(underlying):
    """期权标的代码 -> 中文可读名(让人好阅读).
    SHFE.cu2608 -> 沪铜2608; CZCE.AP510 -> 苹果510; SSE.000300 -> 沪深300股指; SSE.510050 -> 50ETF;
    KQ.m@DCE.m -> 豆粕主连 [2026-11-02] 主连分支: 分钟线实时信号 real_symbol 就是主连码,
    旧版不认识 KQ.m@ 形态 -> 监控列表回退显示裸码(KQ.m@DCE.bb)。命中不到时回退原代码。"""
    if not underlying:
        return underlying
    if underlying in PROD_NAME:                 # 股指标的(键为完整代码如 SSE.000300)
        return PROD_NAME[underlying]
    # [2026-11-02] 主连码(KQ.m@EXCH.prod): 内置 PROD_NAME/品种映射出中文名 + "主连"
    if underlying.startswith("KQ.m@") and "@" in underlying[3:]:
        try:
            ex, pc = underlying.split("@", 1)[1].split(".", 1)
            nm = _prod_name_lookup(ex, pc)
            if nm:
                return nm + "主连"
        except Exception:
            pass
    if "." not in underlying:
        return underlying
    ex, code = underlying.split(".", 1)
    if ex in ("SSE", "SZSE") and code.isdigit():
        return ETF_NAME.get(code, code)         # ETF 标的
    letters = _prod_letters(code)
    if letters:
        nm = _prod_name_lookup(ex, letters)
        if nm:
            return nm + code[len(letters):]   # 产品中文 + 合约月(如 沪铜2608)
    return underlying


def option_symbol_display(symbol, und_name=None):
    """期权合约代码 -> 中文可读名, 原始代码保留在 data-sym/title 供复制。
    SHFE.cu2608C80000 -> 沪铜2608C80000; CFFEX.IO2608C4000 -> 沪深300股指2608C4000;
    ETF(SSE.10011257) -> 用标的名 und_name(行内已有行权价/类型列), 无则回退原代码。"""
    if not symbol or "." not in symbol:
        return symbol
    ex, code = symbol.split(".", 1)
    if ex in ("SSE", "SZSE") and code.isdigit():
        return und_name or code                  # ETF 期权代码不直观, 用标的名
    letters = _prod_letters(code)
    if ex == "CFFEX" and letters in INDEX_OPT_PROD:
        return INDEX_OPT_PROD[letters] + code[len(letters):]
    if letters:
        nm = _prod_name_lookup(ex, letters)
        if nm:
            return nm + code[len(letters):]
    return symbol


def symbol_display_name(symbol, real_symbol=None):
    """合约代码 -> 中文可读名(主连: 产品名+主连+当前月份; 月份合约: 产品名+月份)。
    与 scan_engine._symbol_display_name 同口径, 但置于本模块以便 scan_store 等无循环依赖地复用
    (scan_store 不能直接 import scan_engine)。real_symbol 为主连底层真实合约(含月份), 取不到则主连不带月份。"""
    try:
        if symbol and symbol.startswith("KQ.m@") and "@" in symbol and "." in symbol:
            rest = symbol.split("@", 1)[1]  # CZCE.MA
            ex, pc = rest.split(".", 1)
            nm = _prod_name_lookup(ex, pc)
            base = (nm + "主连") if nm else (rest + "主连")
            rs = real_symbol or ""
            tail = ""
            if rs and "." in rs:
                code = rs.split(".")[-1]
                if code.startswith(pc):
                    tail = code[len(pc):]
                else:
                    tail = "".join(ch for ch in code if ch.isdigit())
            return base + (tail or "")
        name = option_underlying_name(real_symbol) if real_symbol else None
        if name and name != real_symbol:
            return name
        name = option_underlying_name(symbol)
        if name and name != symbol:
            return name
    except Exception:
        pass
    return real_symbol or symbol


def _prod_key(exchange, underlying):
    """从 (exchange, underlying) 提取品种键: 商品取 交易所.品种字母, 股指直接用标的代码。"""
    import re
    if exchange == "CFFEX":
        return underlying  # 股指期权标的形如 SSE.000300
    parts = underlying.split(".")
    if len(parts) >= 2:
        prod = re.sub(r"\d+$", "", parts[1])
        if prod:
            return parts[0] + "." + prod
    return underlying


def list_option_product_tree():
    """返回 (exchange, ex_name, [(prod_key, prod_name, [(underlying, date), ...]), ...]) 三层结构。
    用于期权目录页的 交易所 -> 品种 -> 标的 分层渲染。只返回未到期(含当日)标的。"""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT underlying, exchange, exchange_name, MIN(exercise_date) "
                "FROM t_option_expiry WHERE exercise_date >= CURDATE() "
                "GROUP BY underlying, exchange, exchange_name "
                "ORDER BY exchange, MIN(exercise_date)"
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    if not rows:
        return []
    order = ["SHFE", "INE", "DCE", "CZCE", "GFEX", "CFFEX", "SSE", "SZSE"]
    tree = {}
    for underlying, exchange, ex_name, ex_date in rows:
        ds = ex_date.strftime("%Y-%m-%d") if hasattr(ex_date, "strftime") else str(ex_date)[:10]
        pk = _prod_key(exchange, underlying)
        pname = PROD_NAME.get(pk, pk.split(".")[-1] if "." in pk else pk)
        tree.setdefault(exchange, {"name": ex_name or exchange, "prods": {}})
        tree[exchange]["prods"].setdefault(pk, {"name": pname, "items": []})
        tree[exchange]["prods"][pk]["items"].append((underlying, ds))
    out = []
    for ex in order:
        if ex in tree:
            prods = sorted(tree[ex]["prods"].items(), key=lambda kv: kv[1]["name"])
            prod_list = [(pk, pd["name"], pd["items"]) for pk, pd in prods]
            out.append((ex, EXCHANGE_CN.get(ex, tree[ex]["name"]), prod_list))
    for ex in tree:
        if ex not in order:
            prods = sorted(tree[ex]["prods"].items(), key=lambda kv: kv[1]["name"])
            prod_list = [(pk, pd["name"], pd["items"]) for pk, pd in prods]
            out.append((ex, EXCHANGE_CN.get(ex, tree[ex]["name"]), prod_list))
    return out


def list_option_products_by_exchange(exchange):
    """返回某交易所下当前有未到期期权的品种列表 [(prod_key, prod_name), ...]，按品种名排序。
    商品期权取 交易所.品种字母；股指/ETF 直接取 underlying。"""
    if not exchange or exchange.startswith("__"):
        return []
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT underlying FROM t_option_expiry "
                "WHERE exchange=%s AND exercise_date >= CURDATE()",
                (exchange,),
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    prod_map = {}
    for (u,) in rows:
        pk = _prod_key(exchange, u)
        # 中文名：精确匹配、忽略大小写；都失败则回退显示品种字母
        pname = PROD_NAME.get(pk)
        if not pname:
            pname = PROD_NAME.get(pk.upper()) or PROD_NAME.get(pk.lower())
        if not pname:
            pname = pk.split(".")[-1] if "." in pk else pk
        prod_map[pk] = pname
    return sorted(prod_map.items(), key=lambda x: x[1])


def get_underlying_exercise_months(underlying):
    """返回该 underlying(精确) 所有期权行权月份 [(y,m), ...], 用于点击跳转定位."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT exercise_date FROM t_option_expiry WHERE underlying=%s", (underlying,))
            dates = [r[0] for r in cur.fetchall()]
    finally:
        conn.close()
    months = set()
    for d in dates:
        ds = d.strftime("%Y-%m-%d") if hasattr(d, "strftime") else str(d)[:10]
        try:
            months.add((int(ds[:4]), int(ds[5:7])))
        except Exception:
            pass
    return sorted(months)


def get_underlyings_exercise_months(underlyings):
    """返回多个 underlying 的全部期权行权月份 [(y,m), ...] (去重排序)."""
    if not underlyings:
        return []
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            ph = ",".join(["%s"] * len(underlyings))
            cur.execute(f"SELECT DISTINCT exercise_date FROM t_option_expiry WHERE underlying IN ({ph})", tuple(underlyings))
            dates = [r[0] for r in cur.fetchall()]
    finally:
        conn.close()
    months = set()
    for d in dates:
        ds = d.strftime("%Y-%m-%d") if hasattr(d, "strftime") else str(d)[:10]
        try:
            months.add((int(ds[:4]), int(ds[5:7])))
        except Exception:
            pass
    return sorted(months)


def build_option_chain_summary(underlyings):
    """品种(多合约)汇总: {underlying: {exchange, exercise_date, calls, puts, count}}"""
    result = {}
    if not underlyings:
        return result
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            for u in underlyings:
                cur.execute(
                    "SELECT symbol, option_class, exercise_date FROM t_option_expiry WHERE underlying=%s",
                    (u,),
                )
                rows = cur.fetchall()
                if not rows:
                    continue
                calls = sum(1 for r in rows if r[1] in ("CALL", "看涨"))
                puts = len(rows) - calls
                ex = rows[0][2]
                ex_s = ex.strftime("%Y-%m-%d") if hasattr(ex, "strftime") else str(ex)[:10]
                sym0 = rows[0][0] or ""
                exg = sym0.split(".")[0] if "." in sym0 else ""
                result[u] = {"exchange": exg, "exercise_date": ex_s, "calls": calls, "puts": puts, "count": len(rows)}
    finally:
        conn.close()
    return result


def batch_upsert_options(records):
    """批量插入期权行权日"""
    if not records:
        return 0
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            sql = """INSERT INTO t_option_expiry
                (symbol, exchange, exchange_name, underlying, option_class,
                 strike_price, contract_month, exercise_date, data_source, create_time)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
                ON DUPLICATE KEY UPDATE exercise_date=VALUES(exercise_date)"""
            cur.executemany(sql, records)
        conn.commit()
        return cur.rowcount
    finally:
        conn.close()


def _noop_cb(total, done, msg):
    pass


def count_rows(table):
    """返回表行数, 用于判断是否需要首次全量初始化."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            return cur.fetchone()[0]
    finally:
        conn.close()


def get_existing_symbols(table):
    """返回表中已有 symbol 集合, 用于增量同步时跳过已入库合约."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT symbol FROM {table}")
            return set(r[0] for r in cur.fetchall())
    finally:
        conn.close()


def _symbol_to_yyyymm(symbol):
    """从合约代码中提取合约月份并归一化为 6 位完整年月(YYYYMM).

    规则: 去掉交易所前缀后, 取品种字母后的第一个连续数字串作为合约月份。
    支持两种格式:
      - 4 位 YYMM: SHFE.cu2508 -> 202508
      - 3 位 YMM : CZCE.AP610  -> 202610 (郑商所/部分期权代码)
    3 位年份按当前十年 + 最近原则推算, 避免跨年代歧义.
    无法解析返回 None.
    """
    import re
    if not symbol:
        return None
    part = symbol.split(".")[-1] if "." in symbol else symbol
    # 品种字母后的第一个数字串才是合约月份(期权尾部还有行权价数字,不能取最后一个)
    m = re.search(r"[A-Za-z]+(\d+)", part)
    if not m:
        return None
    ms = m.group(1)
    if len(ms) == 4:
        return f"20{ms[:2]}{ms[2:]}"
    if len(ms) == 3:
        y = int(ms[0])
        mm = int(ms[1:3])
        cur_year = datetime.datetime.now().year
        decade = (cur_year // 10) * 10
        yy = decade + y
        if yy - cur_year > 5:
            yy -= 10
        elif cur_year - yy > 5:
            yy += 10
        return f"{yy}{mm:02d}"
    return None


def _build_target_yyyymms(months_ahead, months_back):
    """生成目标合约月份集合 6 位年月."""
    now = datetime.datetime.now()
    targets = set()
    for i in range(-months_back, months_ahead + 1):
        m = now.month + i
        y = now.year
        while m <= 0:
            m += 12
            y -= 1
        while m > 12:
            m -= 12
            y += 1
        targets.add(f"{y}{m:02d}")
    return targets


def _bypass_proxy():
    """强制直连天勤: 本机可能存在透明代理(HTTPS_PROXY)会拦死 auth.shinnytech.com,
    需清除代理变量并放行所有域, 否则 TqSdk 登录会超时。"""
    for _k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy",
               "ALL_PROXY", "all_proxy", "NO_PROXY", "no_proxy"):
        os.environ.pop(_k, None)
    os.environ["NO_PROXY"] = "*"
    os.environ["no_proxy"] = "*"


def sync_from_tqsdk(months_ahead=12, months_back=12, progress_cb=None, incremental=False):
    """从天勤拉取期货到期日写入 t_futures_expiry, progress_cb(total, done, msg)
    默认覆盖过去 12 个月 + 未来 12 个月, 包含已到期合约(过期日在日历上灰色显示)"""
    if progress_cb is None:
        progress_cb = _noop_cb

    import time, math, os, re, calendar as cal
    _bypass_proxy()
    try:
        from tqsdk import TqApi, TqAuth
    except ImportError:
        print("[同步-期货] tqsdk 未安装")
        return 0

    EX = {"SHFE":"上期所","DCE":"大商所","CZCE":"郑商所","CFFEX":"中金所","INE":"上期能源","GFEX":"广期所"}
    print("[同步-期货] 连接天勤...")
    _su, _sp = get_sync_account_or_wait()
    if not _su:
        print("[同步-期货] 等待超时仍无有效账户, 本次同步跳过(下次定时将重试)")
        return 0
    api = TqApi(auth=TqAuth(_su, _sp))
    all_syms = api.query_quotes(ins_class="FUTURE", expired=False)
    if incremental:
        # 增量: 仅保留库里还没有的合约, 跳过已入库的(到期日静态不会变)
        existing = get_existing_symbols("t_futures_expiry")
        all_syms = [s for s in all_syms if s not in existing]
        print(f"[同步-期货] 增量模式: 库中已 {len(existing)} 个, 待新增 {len(all_syms)} 个")
    total_count = len(all_syms)
    print(f"[同步-期货] {total_count} 个期货(待处理)")

    target_yyyymms = _build_target_yyyymms(months_ahead, months_back)
    by_month = {}
    skipped_no_month = 0
    for s in all_syms:
        ym = _symbol_to_yyyymm(s)
        if ym is None:
            skipped_no_month += 1
            continue
        by_month.setdefault(ym, []).append(s)

    months = sorted(target_yyyymms)
    print(f"[同步-期货] 目标月份 {months[0]} ~ {months[-1]}, 按月份分组 {len(by_month)} 个, 无法解析月份 {skipped_no_month} 个")

    total = 0; conn = get_connection()
    try:
        with conn.cursor() as cur:
            for idx, ms in enumerate(months):
                if ms not in by_month: continue
                syms = by_month[ms]
                progress_cb(total_count, total, f"正在处理 {ms} ({len(syms)} 合约)")
                print(f"[同步-期货] {ms}: {len(syms)} 个")

                quotes, valid = [], []
                for s in syms:
                    try: quotes.append(api.get_quote(s)); valid.append(s)
                    except: pass
                api.wait_update(deadline=time.time()+20)

                recs = []
                for s, q in zip(valid, quotes):
                    # 已到期合约也入库, 日历上以灰色显示; 不再因 expired 跳过
                    exp = getattr(q,'expire_datetime',float('nan'))
                    if exp and not math.isnan(exp) and exp > 0:
                        ds = datetime.datetime.fromtimestamp(exp).strftime("%Y-%m-%d"); src = "expire_datetime"
                    else:
                        dy = getattr(q,'delivery_year',0); dm = getattr(q,'delivery_month',0)
                        if dy>0 and dm>0: ds = f"{dy}-{dm:02d}-{cal.monthrange(dy,dm)[1]:02d}"; src = "delivery_month"
                        else: continue
                    ex = s.split(".")[0] if "." in s else ""
                    pc = ''.join(c for c in (s.split(".")[1] if "." in s else s) if c.isalpha())
                    pn = getattr(q,'instrument_name',pc)
                    recs.append((s, ex, EX.get(ex,ex), pc, pn, ms[-4:], ds, src))

                if recs:
                    cur.executemany("""INSERT INTO t_futures_expiry
                        (symbol,exchange,exchange_name,product_code,product_name,contract_month,expire_date,data_source,create_time)
                        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,NOW())
                        ON DUPLICATE KEY UPDATE
                            exchange_name=VALUES(exchange_name),
                            product_code=VALUES(product_code),
                            product_name=VALUES(product_name),
                            contract_month=VALUES(contract_month),
                            expire_date=VALUES(expire_date)""", recs)
                    conn.commit(); total += len(recs)
                    progress_cb(total_count, total, f"{ms}: +{len(recs)} 条, 累计 {total}")
                    print(f"  +{len(recs)} 条")

        progress_cb(total_count, total, f"完成: 共入库 {total} 条")
        print(f"[同步-期货] 完成, {total} 条")
    finally:
        conn.close(); api.close()
    return total


def sync_options_from_tqsdk(months_ahead=12, months_back=12, progress_cb=None, incremental=False, exchanges=None):
    """从天勤拉取期权行权日写入 t_option_expiry。

    默认仅拉未到期期权(未来 months_ahead 个月)。把 months_back 设 >0 时,
    会一并回溯拉取已到期(近月)的商品期货期权, 用于补全历史到期日。
    progress_cb(total, done, msg)
    """
    if progress_cb is None:
        progress_cb = _noop_cb

    import time, math, os, re
    _bypass_proxy()
    try:
        from tqsdk import TqApi, TqAuth
    except ImportError:
        print("[同步-期权] tqsdk 未安装")
        return 0

    EX = {"SHFE":"上期所","DCE":"大商所","CZCE":"郑商所","CFFEX":"中金所","INE":"上期能源","GFEX":"广期所","SSE":"上交所","SZSE":"深交所"}
    print("[同步-期权] 连接天勤...")
    _su, _sp = get_sync_account_or_wait()
    if not _su:
        print("[同步-期权] 等待超时仍无有效账户, 本次同步跳过(下次定时将重试)")
        return 0
    api = TqApi(auth=TqAuth(_su, _sp))

    # 收集候选 symbol: 未到期 + 已到期(回溯)。
    # 合约月份无法从代码可靠解析(尤其上交所/深交所 ETF 期权代码是8位期权号),
    # 故先全部收为候选, 真正到期日/合约月份在抓取 quote 后用 last_exercise_datetime 反推。
    # [2026-11-18 污染修复] 排除组合合约: 天勤 query_quotes(OPTION) 会把组合合约一并返回
    #   (郑商所 MSC/MSP、大商所 -MS-/-SP- 系列、跨品种 & 等)。组合合约代码里嵌着系列月份,
    #   能通过下方合约月窗口过滤入库; 入库后其 underlying 指向现月份期货合约, 而
    #   "同 strike 取最早行权日"会让它压过真单腿合约 -> IV/费率反解出崩值(11-18 菜油事故)。
    #   单腿链表里永远不该有组合合约, 在候选阶段直接剔除。
    _COMBO_PAT = re.compile(r"MSC|MSP|-MS|-SP|&")
    seen = set(); candidates = []; cand_by_ex = {}
    _combo_skipped = 0
    for exp in (False, True):
        try:
            d = api.query_quotes(ins_class="OPTION", expired=exp)
            keys = list(d.keys()) if hasattr(d, "keys") else list(d)
            added = 0
            for s in keys:
                if s in seen:
                    continue
                seen.add(s)
                if _COMBO_PAT.search(s):
                    _combo_skipped += 1
                    continue
                candidates.append(s); added += 1
                ex = s.split(".")[0] if "." in s else "OTHER"
                cand_by_ex[ex] = cand_by_ex.get(ex, 0) + 1
            print(f"[同步-期权] query_quotes(expired={exp}): 候选新增 {added} 个")
        except Exception as e:
            print(f"[同步-期权] query_quotes(expired={exp}) 失败: {e}")
    if _combo_skipped:
        print(f"[同步-期权] 排除组合合约 {_combo_skipped} 个(MSC/MSP/-MS-/-SP-/&)")

    print(f"[同步-期权] 候选按交易所统计: {cand_by_ex}")

    if exchanges:
        exset = set(exchanges)
        before_ex = len(candidates)
        candidates = [s for s in candidates if s.split(".")[0] in exset]
        print(f"[同步-期权] 限定交易所 {exchanges}: {before_ex} -> {len(candidates)}")

    if incremental:
        # 增量: 仅保留库里还没有的合约, 跳过已入库的(行权日静态不会变)
        existing = get_existing_symbols("t_option_expiry")
        before = len(candidates)
        candidates = [s for s in candidates if s not in existing]
        print(f"[同步-期权] 增量模式: 库中已 {len(existing)} 个, 待新增 {before}->{len(candidates)} 个")
    # ---- 合约月份窗口过滤(核心优化) ----
    # 天勤 query_quotes 不支持按到期日/product 过滤期权, 未到期+已到期候选合计 20 万+,
    # 若全部 get_quote 订阅根本跑不完(这正是历史月份大量缺失的根因)。
    # 本地解析合约月份(各交易所代码规则, _symbol_to_yyyymm 已支持 SHFE/DCE/CZCE/CFFEX/GFEX/INE,
    # ETF期权 8位数字代码无法解析->跳过), 只保留行权日窗口附近的合约月, 候选从 20万 降到 1~2 万。
    tgt = _build_target_yyyymms(months_ahead + 1, months_back + 1)  # 合约月窗口比行权日窗口各放宽1个月
    kept, skipped = [], 0
    for s in candidates:
        ym = _symbol_to_yyyymm(s)
        if ym and ym in tgt:
            kept.append(s)
        else:
            skipped += 1
    if skipped:
        print(f"[同步-期权] 合约月窗口过滤: {len(candidates)} -> {len(kept)} (跳过 {skipped} 个窗口外/ETF等无法解析)")
    candidates = kept
    total_count = len(candidates)
    print(f"[同步-期权] 合计候选 {total_count} 个期权")

    # 到期日窗口(过滤过远/过旧): [今天-months_back月, 今天+months_ahead月]
    today = datetime.date.today()
    min_ex = today - datetime.timedelta(days=int(months_back * 31))
    max_ex = today + datetime.timedelta(days=int(months_ahead * 31))
    min_ex_str = min_ex.strftime("%Y-%m-%d")
    max_ex_str = max_ex.strftime("%Y-%m-%d")
    print(f"[同步-期权] 到期日窗口: {min_ex_str} ~ {max_ex_str}")

    total = 0; inserted_by_ex = {}; permission_skipped = 0; conn = get_connection()
    try:
        with conn.cursor() as cur:
            BS = 800
            for b in range(0, len(candidates), BS):
                batch = candidates[b:b+BS]
                quotes, valid = [], []
                for s in batch:
                    try:
                        quotes.append(api.get_quote(s)); valid.append(s)
                    except Exception as e:
                        err = str(e)
                        if "不支持查看" in err or "需要购买" in err:
                            permission_skipped += 1
                api.wait_update(deadline=time.time()+15)
                progress_cb(total_count, total, f"批{b//BS+1}: 已订阅 {len(valid)}/{len(candidates)}")

                recs = []
                for s, q in zip(valid, quotes):
                    # 天勤官方字段语义(api.py 文档):
                    #   expire_datetime      = 到期具体日(=最后交易日), 即交易软件"到期日"
                    #   last_exercise_datetime= 期权最后行权日
                    # 期权日历应展示"到期日", 故用 expire_datetime(而非 last_exercise_datetime)。
                    # 实测当前活跃合约两字段同天, 但语义上 expire_datetime 才是正确"到期日"。
                    edt = getattr(q, 'expire_datetime', 0)
                    if not edt or edt <= 0:
                        continue
                    dd = datetime.datetime.fromtimestamp(edt)
                    exercise_date = dd.strftime("%Y-%m-%d")
                    if exercise_date < min_ex_str or exercise_date > max_ex_str:
                        continue
                    ex = s.split(".")[0] if "." in s else ""
                    ms = dd.strftime("%Y%m")  # 完整 YYYYMM (到期月)
                    recs.append((s, ex, EX.get(ex, ex),
                        getattr(q, 'underlying_symbol', ''),
                        getattr(q, 'option_class', ''),
                        float(getattr(q, 'strike_price', 0) or 0),
                        ms[-4:], exercise_date, "expire_datetime"))  # contract_month 存 YYMM(到期月)
                    inserted_by_ex[ex] = inserted_by_ex.get(ex, 0) + 1
                if recs:
                    cur.executemany("""INSERT INTO t_option_expiry
                        (symbol,exchange,exchange_name,underlying,option_class,
                         strike_price,contract_month,exercise_date,data_source,create_time)
                        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
                        ON DUPLICATE KEY UPDATE
                            exchange_name=VALUES(exchange_name),
                            underlying=VALUES(underlying),
                            option_class=VALUES(option_class),
                            strike_price=VALUES(strike_price),
                            contract_month=VALUES(contract_month),
                            exercise_date=VALUES(exercise_date)""", recs)
                    conn.commit(); total += len(recs)
                    progress_cb(total_count, total, f"批{b//BS+1}: +{len(recs)} 条, 累计 {total}")
                    print(f"  +{len(recs)} 条")

        progress_cb(total_count, total, f"完成: 共入库 {total} 条")
        print(f"[同步-期权] 完成, {total} 条")
        print(f"[同步-期权] 按交易所入库统计: {inserted_by_ex}")
        if permission_skipped:
            print(f"[同步-期权] 因账号权限跳过(SSE/SZSE ETF期权等): {permission_skipped} 个")
    finally:
        conn.close(); api.close()
    return total

# ===== 自选合约(按天勤账户隔离) =====
# 历史实现把自选存在 stock_app 进程内全局变量 DEFAULT_SYMBOLS, 导致【所有账户共享同一份自选】
# (Mr qia 能看到 zhubajie 加的合约)。改为按账户落库, 每个天勤账户拥有独立自选列表。
def init_watchlist_table():
    """创建自选合约表(按账户隔离)。"""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS t_watchlist (
                id          INT AUTO_INCREMENT PRIMARY KEY,
                account_id  INT          NOT NULL,
                symbol      VARCHAR(64)  NOT NULL,
                sort_order  INT          DEFAULT 0,
                created_at  DATETIME     DEFAULT CURRENT_TIMESTAMP,
                UNIQUE KEY uk_acct_sym (account_id, symbol),
                KEY idx_acct (account_id)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """)
        conn.commit()
    finally:
        conn.close()


def get_account_id_by_tq_user(tq_user):
    """天勤用户名 -> 本地账户 id (tq_accounts)。"""
    if not tq_user:
        return None
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT id FROM tq_accounts WHERE tq_username=%s", (tq_user,))
        r = cur.fetchone()
        return r[0] if r else None
    finally:
        conn.close()


def get_watchlist_symbols(account_id, seed=None):
    """返回该账户的自选合约列表(按 sort_order 排序)。
    若账户尚无自选且给定 seed(默认合约), 则用 seed 初始化(保证老行为: 默认 4 个主连可见)。"""
    if not account_id:
        return []
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT symbol FROM t_watchlist WHERE account_id=%s ORDER BY sort_order, id",
            (account_id,))
        rows = [r[0] for r in cur.fetchall()]
        if not rows and seed:
            for i, s in enumerate(seed):
                try:
                    cur.execute(
                        "INSERT IGNORE INTO t_watchlist (account_id, symbol, sort_order) VALUES (%s, %s, %s)",
                        (account_id, s, i))
                except Exception:
                    pass
            conn.commit()
            rows = list(seed)
        return rows
    finally:
        conn.close()


def add_watchlist_symbol(account_id, symbol):
    if not account_id or not symbol:
        return False
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT COALESCE(MAX(sort_order), 0) + 1 FROM t_watchlist WHERE account_id=%s",
            (account_id,))
        nxt = cur.fetchone()[0]
        cur.execute(
            "INSERT IGNORE INTO t_watchlist (account_id, symbol, sort_order) VALUES (%s, %s, %s)",
            (account_id, symbol, nxt))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def remove_watchlist_symbol(account_id, symbol):
    if not account_id or not symbol:
        return False
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "DELETE FROM t_watchlist WHERE account_id=%s AND symbol=%s",
            (account_id, symbol))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


# ===== K线"无权限/毒化"标的黑名单(按天勤账户持久化) =====
# 实锤根因(2026-09-09): 用无权限标的调 get_kline_serial 会【毒化整条天勤会话】——
# 此后该会话不再推送任何行情包(轮询 got=False/距上次收包=-1s), 连本来正常的期货K线也全空。
# 对照组: 同账户独立进程仅订阅期货 -> 289/289 全部收包; 请求 SSE.000688(graphql报错)/
# SZSE.399006(超时) 之后 -> 0/14 收包, 会话静默。
# 因此"账户-无权限标的"必须落库持久记忆, 主会话永不触碰。
def init_kline_deny_table():
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS t_kline_deny (
                id          INT AUTO_INCREMENT PRIMARY KEY,
                account_id  INT          NOT NULL,
                symbol      VARCHAR(64)  NOT NULL,
                reason      VARCHAR(255) DEFAULT '',
                created_at  DATETIME     DEFAULT CURRENT_TIMESTAMP,
                UNIQUE KEY uk_acct_sym (account_id, symbol),
                KEY idx_acct (account_id)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """)
        conn.commit()
    finally:
        conn.close()


def get_kline_deny(account_id):
    """返回该账户已知会毒化会话的标的集合。"""
    if not account_id:
        return set()
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT symbol FROM t_kline_deny WHERE account_id=%s", (account_id,))
        return {r[0] for r in cur.fetchall()}
    finally:
        conn.close()


def add_kline_deny(account_id, symbol, reason=""):
    """记录一个会毒化会话的标的(供后续会话直接跳过)。"""
    if not account_id or not symbol:
        return False
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "INSERT IGNORE INTO t_kline_deny (account_id, symbol, reason) VALUES (%s, %s, %s)",
            (account_id, symbol, (reason or "")[:250]))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()
