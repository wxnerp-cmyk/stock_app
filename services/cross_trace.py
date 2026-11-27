# -*- coding: utf-8 -*-
"""幻影/实时信号延迟诊断日志。

专写 stock_app/tmp/cross_trace.log：
  - RotatingFileHandler(maxBytes=5MB, backupCount=1)：尺寸上限, 不会无限增长。
  - 每 30 分钟强制滚动一次(doRollover)：用户要求"及时清理, 每半小时一次"的时间兜底。
设计纪律：调用方只在【边界】打点(每轮起止/新增信号/接口取数), 绝不进 per-symbol 热循环,
          单条 logging 调用毫秒级, 不影响扫描/请求速度。
"""
import logging
import logging.handlers
import os
import threading

_LOGGER = None
_TIMER_ON = {"v": False}


def get_logger():
    global _LOGGER
    if _LOGGER is not None:
        return _LOGGER
    lg = logging.getLogger("cross_trace")
    lg.setLevel(logging.INFO)
    lg.propagate = False
    try:
        _dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tmp")
        _fpath = os.path.join(_dir, "cross_trace.log")
        _h = logging.handlers.RotatingFileHandler(
            _fpath, maxBytes=5 * 1024 * 1024, backupCount=1, encoding="utf-8")
        _h.setFormatter(logging.Formatter(
            "%(asctime)s.%(msecs)03d %(message)s", datefmt="%H:%M:%S"))
        lg.addHandler(_h)

        def _roll():
            try:
                _h.doRollover()
            except Exception:
                pass
            _t = threading.Timer(1800.0, _roll)   # 每 30 分钟滚动一次
            _t.daemon = True
            _t.start()
        if not _TIMER_ON["v"]:
            _TIMER_ON["v"] = True
            _t0 = threading.Timer(1800.0, _roll)
            _t0.daemon = True
            _t0.start()
    except Exception:
        # 日志不可用绝不拖累主业务
        pass
    _LOGGER = lg
    return lg
