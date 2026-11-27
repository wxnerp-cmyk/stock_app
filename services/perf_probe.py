# -*- coding: utf-8 -*-
"""[2026-11-09] 卡顿取证探针 —— 默认关闭，关闭时零开销。

用户反馈「软件启动后偶尔整个卡住、啥都动不了」，怀疑后台行情监控/计算抢资源。
猜测没有意义，本模块在卡住那一瞬间抓 **全 Python 线程栈**，直接指出是哪个函数
占着 GIL、哪个线程阻塞在 DB / socket / 锁上。

开启方式（都不用改代码、不用重新编译，重启程序生效）：
  1) 在安装根目录放一个空文件  perf_probe.on
  2) 或启动前设环境变量        PERF_PROBE=1
关闭：删掉文件 / 去掉环境变量并重启。

开启后写在 安装根/logs/：
  stalls_YYYYMMDD.log         每次 STALL 的完整现场（全线程栈 + CPU/RSS/线程数 + DB 池）
  slow_requests_YYYYMMDD.log  耗时 > 1s 的 HTTP 请求
  slow_loops_YYYYMMDD.log     耗时 > 5s 的后台循环（需业务循环调用 loop_tick）
  threads_YYYYMMDD.log        每 60s 一次常驻线程栈顶快照，看后台循环在干什么
  GET /api/perf/stalls        最近 20 次 STALL 摘要（经网关访问会自动带 X-Gw-Token）

可调环境变量：PERF_STALL_MS(默认1000) / PERF_SLOW_REQ_MS(默认1000) /
              PERF_SLOW_LOOP_MS(默认5000)

设计约束（务必保持）：
  - 默认关闭：只做一次文件/环境变量判断，不注册钩子、不起线程、不写盘。
  - 开启后正常路径每 0.25s 只有一次 sleep + perf_counter，零 IO。
  - 只有 STALL / 慢请求 / 60s 快照才落盘；STALL 落盘节流 5s，避免日志风暴。
  - 抓栈用 sys._current_frames()，不中断任何线程，单次约几毫秒。
"""
import json
import os
import sys
import threading
import time
import traceback
from collections import deque

_INTERVAL = 0.25
_STALL_S = float(os.environ.get("PERF_STALL_MS", "1000")) / 1000.0
_SLOW_REQ_S = float(os.environ.get("PERF_SLOW_REQ_MS", "1000")) / 1000.0
_SLOW_LOOP_S = float(os.environ.get("PERF_SLOW_LOOP_MS", "5000")) / 1000.0
_THREAD_SNAP_S = 60.0
_DUMP_GAP_S = 5.0

_lock = threading.RLock()
_events = deque(maxlen=50)
_last_dump = [0.0]
_started = [False]
_root_cache = [None]


def _root():
    """定位安装根/日志根。

    打包版 sys.executable = <安装根>/stock_app/stock_app.exe，只看 exe 所在目录
    和它的父目录；绝不无限向上递归到盘符根目录（曾误判到 D:\\ 并把日志写进 D:\\logs）。
    dev 回退到 cwd。可用 PERF_LOG_DIR 显式指定日志根目录（测试/特殊部署用）。
    """
    if _root_cache[0]:
        return _root_cache[0]
    override = os.environ.get("PERF_LOG_DIR", "").strip()
    if override:
        try:
            os.makedirs(override, exist_ok=True)
        except Exception:
            pass
        if os.path.isdir(override):
            _root_cache[0] = override
            return override
    exe_dir = os.path.dirname(os.path.abspath(sys.executable))
    cands = [exe_dir, os.path.dirname(exe_dir), os.getcwd()]
    for c in cands:
        has_mysql = os.path.isfile(os.path.join(c, "mysql", "my.ini"))
        has_bundle = (os.path.isdir(os.path.join(c, "logs")) and
                      (os.path.isdir(os.path.join(c, "stock_app")) or
                       os.path.isdir(os.path.join(c, "launcher"))))
        if has_mysql or has_bundle:
            _root_cache[0] = c
            return c
    _root_cache[0] = os.getcwd()
    return _root_cache[0]


def enabled():
    if os.environ.get("PERF_PROBE", "").strip().lower() in ("1", "on", "yes", "true"):
        return True
    for p in (os.path.join(_root(), "perf_probe.on"), os.path.join(os.getcwd(), "perf_probe.on")):
        if os.path.isfile(p):
            return True
    return False


def _logdir():
    p = os.path.join(_root(), "logs")
    try:
        os.makedirs(p, exist_ok=True)
    except Exception:
        p = os.getcwd()
    return p


def _append(name, text):
    try:
        with open(os.path.join(_logdir(), name), "a", encoding="utf-8", errors="replace") as f:
            f.write(text)
    except Exception:
        pass  # 诊断设施绝不能影响主业务


def _stamp():
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()) + ".%03d" % (int((time.time() % 1) * 1000))


def _day(name):
    return "%s_%s.log" % (name, time.strftime("%Y%m%d"))


def _thread_names():
    out = {}
    try:
        for t in threading.enumerate():
            out[t.ident] = t.name
    except Exception:
        pass
    return out


def _capture_stacks(limit=14):
    """不中断任何线程，抓所有 Python 线程当前调用栈（栈顶在前）。"""
    me = threading.get_ident()
    names = _thread_names()
    try:
        frames = sys._current_frames()
    except Exception as e:
        return ["  <_current_frames failed: %s>" % e]
    res = []
    for tid, f in frames.items():
        if tid == me:
            continue
        try:
            st = traceback.extract_stack(f, limit=limit)
            lines = ["%s:%d %s" % (os.path.basename(fn), ln, fnc) for fn, ln, fnc, _ in st]
            res.append("  [%s] %s\n      %s" % (tid, names.get(tid, "?"), "\n      ".join(reversed(lines))))
        except Exception as e:
            res.append("  [%s] <stack failed: %s>" % (tid, e))
    return res


def _proc_state():
    try:
        import psutil
        p = psutil.Process()
        with p.oneshot():
            return {"cpu_pct": p.cpu_percent(interval=None),
                    "rss_mb": round(p.memory_info().rss / 1048576, 1),
                    "threads": p.num_threads(),
                    "sys_cpu_pct": psutil.cpu_percent(interval=None),
                    "mem_avail_mb": round(psutil.virtual_memory().available / 1048576)}
    except Exception as e:
        return {"err": str(e)[:100]}


def _db_state():
    """连接池余量：pool_free 长期为 0 且 pool_max=48 是连接未归还的直接信号。"""
    try:
        from services import futures_db
        q = getattr(futures_db, "_POOL", None)
        if q is None:
            return {"err": "no _POOL"}
        cfg = getattr(futures_db, "DB_CONFIG", {}) or {}
        return {"pool_free": q.qsize(), "pool_max": getattr(q, "maxsize", None),
                "timeouts": {k: cfg.get(k) for k in ("connect_timeout", "read_timeout", "write_timeout")}}
    except Exception as e:
        return {"err": str(e)[:100]}


def _on_stall(drift):
    now = time.time()
    with _lock:
        if now - _last_dump[0] < _DUMP_GAP_S:
            return
        _last_dump[0] = now
    ps = _proc_state()
    db = _db_state()
    stacks = _capture_stacks()
    head = ("\n===== STALL %s  sleep_drift=%.3fs  heartbeat=%.2fs =====\n"
            "proc=%s\ndb=%s\nthreads=%d\n" %
            (_stamp(), drift, _INTERVAL, json.dumps(ps, ensure_ascii=False),
             json.dumps(db, ensure_ascii=False), len(stacks)))
    _append(_day("stalls"), head + "\n".join(stacks) + "\n")
    with _lock:
        _events.append({"ts": _stamp(), "drift_ms": round(drift * 1000),
                        "proc": ps, "db": db,
                        "hot": [s.strip().split("\n")[0] for s in stacks[:8]]})


def _log_slow(path, dt, code):
    _append(_day("slow_requests"), "%s  %7.3fs  status=%s  thread=%s  %s\n" %
            (_stamp(), dt, code, threading.current_thread().name, path))


def loop_tick(name, t0, extra=""):
    """可选接入：后台循环每拍结束时调用一次；只有超过阈值才落盘。

    用法：
        t0 = time.perf_counter()
        ... 一轮扫描 ...
        perf_probe.loop_tick("option_rate._scan_once", t0)
    """
    if not enabled():
        return
    dt = time.perf_counter() - t0
    if dt >= _SLOW_LOOP_S:
        _append(_day("slow_loops"), "%s  %7.3fs  %s  %s\n" % (_stamp(), dt, name, extra))


def _worker():
    last = time.perf_counter()
    last_snap = last
    while True:
        time.sleep(_INTERVAL)
        now = time.perf_counter()
        drift = now - last - _INTERVAL
        last = now
        if drift > _STALL_S:
            _on_stall(drift)
        if now - last_snap >= _THREAD_SNAP_S:
            last_snap = now
            _append(_day("threads"), "\n===== THREADS %s =====\n%s\n" %
                    (_stamp(), "\n".join(_capture_stacks(6))))


def install(app):
    """在 Flask app 上挂慢请求钩子 + /api/perf/stalls，并启动心跳线程。

    必须在首次请求之前调用（app.run 之前）。默认关闭时直接返回，不做任何注册。
    """
    if not enabled():
        return False
    with _lock:
        if _started[0]:
            return True
        _started[0] = True
    try:
        from flask import g, request, jsonify

        @app.before_request
        def _pp_before():
            g._perf_t0 = time.perf_counter()

        @app.after_request
        def _pp_after(resp):
            t0 = getattr(g, "_perf_t0", None)
            if t0 is not None:
                dt = time.perf_counter() - t0
                if dt >= _SLOW_REQ_S:
                    _log_slow(request.path, dt, resp.status_code)
            return resp

        @app.route("/api/perf/stalls")
        def _pp_stalls():
            with _lock:
                ev = list(_events)
            return jsonify({"ok": True, "enabled": True, "count": len(ev), "events": ev[-20:]})
    except Exception as e:
        _append(_day("stalls"), "%s install hook failed: %s\n" % (_stamp(), e))
    threading.Thread(target=_worker, name="perf_probe_heartbeat", daemon=True).start()
    _append(_day("stalls"), "%s perf_probe ENABLED interval=%.2fs stall=%.2fs slow_req=%.2fs root=%s\n" %
            (_stamp(), _INTERVAL, _STALL_S, _SLOW_REQ_S, _root()))
    return True
