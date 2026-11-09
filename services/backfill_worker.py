# -*- coding: utf-8 -*-
"""多账户并行补数线程(BackfillWorker) —— 2026-10-20 用户诉求落地。

用户原话(两条):
  ① "我后台有那么多账户, 虽然有些是免费, 有些是专业, 但是, 如果这里对账户专业度没要求,
      你是否可以用多个账户分别去取呢? 我说的取, 特指补充用。"
  ② "补充完了, 然后才会触发监控... 应该两边同时进行, 然后补充发现有重复的, 就不补充,
      意味着监控已经补进去了, 对吗?"

本模块只负责【取数(ingest)】这一环, 且只用"补充"账户:
  * 每个可用账户一条独立线程 + 一个独立 Slot(天勤同一 auth 多 TqApi 实例会被踢/拒,
    必须一账户一实例; main.get_slot 按 user:pass 缓存, 天然幂等不会重复建);
  * 账户间物理隔离 —— 各吃各会话的 K 线对象预算, 互不抢占;
  * 默认只挑 shared/monitor 角色账户, 【绝不碰 primary】(技术分析的订阅资源不可被抢占,
    这是项目铁律; 专业版账户是给技术分析页用的, 补数免费账户就够);
  * 没有补数任务时【不建任何 Slot】—— 零天勤成本, 不影响监控与分析。

"两边同时进行"的接线(scan_store.scan_period_from_store 的 ingest_delegate):
  监控线程一拍发现"未完结标的数 >= HANDOFF_MIN" -> 整体移交给本线程(非阻塞) ->
  监控线程本拍直接进判定; 本线程按账户并行把 bar 灌进仓库, 监控下一拍就能判到。
  移交被拒(没起来/队列满) -> 监控线程照旧自己全量取数, 行为与改动前完全一致。

"发现有重复的就不补充"的三层保障:
  ① ingest_closed_bars 本身是增量语义(只写 > coverage.max_time), 同一根 bar 重复取
     也只会 upsert 同一行(ON DUPLICATE KEY UPDATE);
  ② 多账户/多线程可能同时取同一标的 —— scan_store._ingest_guard_take(3s TTL) 让
     重复调用直接跳过, 不产生第二个取数;
  ③ 信号侧由 t_scan_signal_history 唯一键 uk_sig + INSERT IGNORE 兜底
     (scan_history_db.save_scan_signals), 补判/监控重复判定同一根 bar 只落一行。

回滚: 环境变量 BF_ENABLED=0 -> start() 直接返回、submit() 永远返回 False,
      监控线程一切照旧(本线程完全不参与)。
"""
import os
import time
import threading
import queue
import zlib


# ---------------------------------------------------------------- 开关与参数
def _env_flag(name, default="1"):
    v = os.environ.get(name, default)
    return str(v).strip().lower() not in ("0", "false", "no", "off")


BF_ENABLED = _env_flag("BF_ENABLED", "1")
# 可用账户角色(按优先级): shared = 闲置账户(首选, 与 monitor 槽物理隔离);
# monitor = 监控专用账户(兜底; 与监控线程共用同一 Slot, 只起"多线程"作用不起"多连接"作用)。
# 🔴 绝不放 primary —— 技术分析账户的订阅资源不可被抢占(项目铁律)。
BF_ACCOUNT_ROLES = [r.strip() for r in
                    (os.environ.get("BF_ACCOUNT_ROLES", "shared,monitor") or "").split(",")
                    if r.strip()]
BF_MAX_ACCOUNTS = int(os.environ.get("BF_MAX_ACCOUNTS", "4") or 4)   # 最多起几条补数线程
BF_MAX_QUEUE = int(os.environ.get("BF_MAX_QUEUE", "600") or 600)     # 待取数符号上限(防爆)
BF_SLOT_WAIT = float(os.environ.get("BF_SLOT_WAIT", "30") or 30)     # 单账户等槽上线时长
BF_REFRESH_SEC = float(os.environ.get("BF_REFRESH_SEC", "120") or 120)   # 无账户时重扫间隔
BF_POP_TIMEOUT = 0.5        # 队列空口的轮询间隔(短一点: 空闲线程要尽快去"偷"别人的活)
BF_SUMMARY_SEC = 30.0       # 进度汇总打印间隔


class BackfillWorker:
    """多账户并行补数(单例, 见 get_worker)。

    线程模型: 一账户一线程。线程内懒建 Slot(有活才建), 顺序取数。
    提交侧: submit(period, symbols) 由监控线程每拍调用(缺口大时), 内部去重。
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._pending = set()          # (period, symbol) 已入队未完成(提交去重)
        self._stop_ev = threading.Event()
        self._threads = []             # [{"user","pw","alive","q","thread"}]
        self._accts_at = 0.0           # 上次扫账户的时刻
        self._started = False
        self._stats = {
            "submitted": 0, "done": 0, "skipped_complete": 0, "failed": 0,
            "dropped": 0,               # 提交被拒(队列满/无线程)的次数
            "stolen": 0,                # 空闲线程从别线程队列"偷"来的条目数
            "last_submit_at": 0.0, "last_done_at": 0.0, "last_round": "",
        }
        self._summary_at = 0.0

    # ------------------------------------------------------------ 生命周期
    def start(self):
        """启动(幂等)。BF_ENABLED=0 时完全不启动。"""
        if not BF_ENABLED or self._started:
            return self._started
        self._started = True
        self._ensure_threads(force=True)
        n = len([t for t in self._threads if t["alive"]])
        if n:
            print(f"[补数线程] 已启动: {n} 个账户并行补数"
                  f"(roles={BF_ACCOUNT_ROLES}, 队列上限 {BF_MAX_QUEUE})")
        else:
            print("[补数线程] 已启动但当前无可用账户(稍后自动重试); "
                  "监控线程将自行取数, 功能不受影响")
        return self._started

    def stop(self):
        self._stop_ev.set()

    def _ensure_threads(self, force=False):
        """按角色扫账户并补足线程(无账户时按 BF_REFRESH_SEC 重试)。

        只在 start()/submit() 里调用, 不是热路径; 扫库前先看时间戳节流。
        """
        now = time.time()
        if not force and now - self._accts_at < BF_REFRESH_SEC:
            return
        self._accts_at = now
        try:
            from services import futures_kline as fk
            cands = []
            for role in BF_ACCOUNT_ROLES:
                for pair in fk._pick_valid_tq_accounts(role):
                    if pair not in cands:
                        cands.append(pair)
        except Exception as e:
            print(f"[补数线程] 扫账户失败(忽略, %ds 后重试): {e}" % int(BF_REFRESH_SEC))
            return
        with self._lock:
            have = {t["user"] for t in self._threads if t["alive"]}
        for u, pw in cands:
            with self._lock:
                alive = len([t for t in self._threads if t["alive"]])
                if alive >= BF_MAX_ACCOUNTS or u in have:
                    continue
                rec = {"user": u, "pw": pw, "alive": True, "q": queue.Queue(),
                       "thread": None}
                th = threading.Thread(target=self._worker, args=(rec,),
                                      daemon=True, name=f"bf-{u[:12]}")
                rec["thread"] = th
                self._threads.append(rec)
            th.start()
            print(f"[补数线程] 账户 {u} 补数线程已启动")

    # ------------------------------------------------------------ 提交侧
    def submit(self, period, symbols):
        """提交一批"待取数"标的。返回 True = 已被受理(监控线程本拍可不取数)。

        分配方式: 按 symbol 稳定哈希分到各账户线程的【独立队列】——
          * 一标的一账户, 两个账户不会同时取同一标的(不浪费 _ingest_guard_take);
          * 保证多账户真并行(用户诉求"用多个账户分别去取"), 不是单账户吃满;
          * 某账户会话挂了, 别的账户空闲时会"偷"它的队列项(见 _steal), 不烂尾。
        去重: 已在队/在处理的 (period, symbol) 不重复入队 —— 这就是
        "补充发现有重复的就不补充"的第一层(取数层)。
        """
        if not BF_ENABLED or not self._started:
            return False
        syms = [s for s in (symbols or []) if s]
        if not syms:
            return False
        self._ensure_threads()
        with self._lock:
            live = [t for t in self._threads if t["alive"] and t["q"] is not None]
        if not live:
            self._stats["dropped"] += 1
            return False                   # 无可用账户 -> 让监控线程自己取
        n = len(live)
        added = 0
        with self._lock:
            for s in syms:
                key = (period, s)
                if key in self._pending:
                    continue
                if len(self._pending) >= BF_MAX_QUEUE:
                    break                   # 队列满: 余量留给下一拍(监控线程自行兜底)
                self._pending.add(key)
                # 稳定哈希 -> 固定落槽(同标的始终同一账户, 便于排查/复看)
                live[zlib.crc32(s.encode("utf-8")) % n]["q"].put(key)
                added += 1
        if added:
            self._stats["submitted"] += added
            self._stats["last_submit_at"] = time.time()
        return True

    def _finish(self, key):
        with self._lock:
            self._pending.discard(key)

    def _steal(self, me):
        """本账户队列空了, 从最挤的别线程队列偷一个(处理账户掉线/不均衡)。"""
        with self._lock:
            others = [t for t in self._threads
                      if t["alive"] and t is not me and t["q"] is not None]
        if not others:
            return None
        others.sort(key=lambda t: t["q"].qsize(), reverse=True)
        for t in others:
            try:
                item = t["q"].get_nowait()
                self._stats["stolen"] += 1
                return item
            except queue.Empty:
                continue
        return None

    # ------------------------------------------------------------ 工作线程
    def _get_slot(self, rec):
        """懒建/复用本账户的 Slot。返回 None 表示暂不可用(调用方退避重试)。"""
        user, pwd = rec["user"], rec["pw"]
        try:
            from services import futures_kline as fk
            maker = fk._MAKE_SLOT
            if maker is None:
                return None
            slot = maker(user, pwd)
        except Exception as e:
            print(f"[补数线程] {user} 开槽异常: {e}")
            return None
        if slot is None:
            return None
        # 等上线(天勤连接由 Slot 专属线程异步进行)
        deadline = time.time() + BF_SLOT_WAIT
        while time.time() < deadline and not self._stop_ev.is_set():
            st = getattr(slot, "status", "")
            if st == "online":
                return slot
            if st in ("expired", "error"):
                return None
            time.sleep(0.5)
        return None

    def _worker(self, rec):
        """一账户一线程: 懒建槽 -> 顺序取数 -> 异常退避。永不主动退出。"""
        from services import scan_store as sst
        user = rec["user"]
        myq = rec["q"]
        slot = None
        backoff = 5.0
        while not self._stop_ev.is_set():
            if slot is None:
                slot = self._get_slot(rec)
                if slot is None:
                    if self._stop_ev.wait(backoff):
                        break
                    backoff = min(backoff * 2, 60.0)
                    continue
                backoff = 5.0
                print(f"[补数线程] {user} 会话就绪, 开始补数")
            item = None
            try:
                item = myq.get(timeout=BF_POP_TIMEOUT)
            except queue.Empty:
                # 自己队列空了: 先看槽是否还活着(掉线则弃槽重建), 再偷别人的活
                if getattr(slot, "status", "") not in ("online", "init", "connecting"):
                    print(f"[补数线程] {user} 会话状态 {getattr(slot,'status','?')}, 弃槽重建")
                    slot = None
                    continue
                item = self._steal(rec)
                if item is None:
                    self._maybe_summary()
                    continue
            period, sym = item
            try:
                # 完结的直接跳过(第二层"不重复补": 库里已到完结上界)
                if sst.is_period_complete(sym, period):
                    self._stats["skipped_complete"] += 1
                    self._finish(item)
                    continue
                n = sst.ingest_closed_bars(slot, sym, period)
                self._stats["done"] += 1
                self._stats["last_done_at"] = time.time()
                self._stats["last_round"] = f"{user} {sym}/{period} +{n}根"
            except Exception as e:
                self._stats["failed"] += 1
                # 取数异常不重试(监控线程下一拍会重新发现缺口再提交), 只计数
                print(f"[补数线程] {user} 取数失败 {sym}/{period}: {str(e)[:120]}")
            finally:
                self._finish(item)
            self._maybe_summary(force_done=True)

    def _maybe_summary(self, force_done=False):
        """进度汇总(每 BF_SUMMARY_SEC 或累计 50 个打一行)。"""
        now = time.time()
        with self._lock:
            qlen = sum(t["q"].qsize() for t in self._threads if t["q"] is not None)
            pend = len(self._pending)
        st = self._stats
        if force_done:
            st["_since"] = st.get("_since", 0) + 1
        if (now - self._summary_at) < BF_SUMMARY_SEC and st.get("_since", 0) < 50:
            return
        self._summary_at = now
        st["_since"] = 0
        if pend <= 0 and not force_done:
            return
        print(f"[补数线程] 进度: 待取 {pend}(队列 {qlen}) | 已提交 {st['submitted']} "
              f"已完成 {st['done']} 跳过(已完结) {st['skipped_complete']} "
              f"失败 {st['failed']} 偷单 {st.get('stolen', 0)} 被拒 {st['dropped']} "
              f"| {st['last_round']}",
              flush=True)

    # ------------------------------------------------------------ 状态
    def status(self):
        with self._lock:
            threads = [{"user": t["user"], "alive": t["alive"],
                        "queue": t["q"].qsize() if t["q"] is not None else 0}
                       for t in self._threads]
            qlen = sum(t["queue"] for t in threads)
            pend = len(self._pending)
        st = dict(self._stats)
        st.pop("_since", None)
        return {
            "enabled": BF_ENABLED,
            "started": self._started,
            "threads": threads,
            "queue": qlen,
            "pending": pend,
            "roles": BF_ACCOUNT_ROLES,
            "stats": st,
        }


_WORKER = None
_WORKER_LOCK = threading.Lock()


def get_worker():
    """全局单例(线程安全懒初始化)。"""
    global _WORKER
    if _WORKER is None:
        with _WORKER_LOCK:
            if _WORKER is None:
                _WORKER = BackfillWorker()
    return _WORKER
