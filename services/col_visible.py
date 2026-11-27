# -*- coding: utf-8 -*-
"""页面列显示配置（按账号 + 页面维度持久化，2026-11-20 用户拍板）。

背景：用户在监控页 / 短线量化页表头末尾的"设置"图标里勾选要显示的列，
勾选即时生效 + 自动保存到数据库；每个登录账号独立配置，默认全勾选。

存储：t_col_visible(owner, page, cols_json)，PK(owner,page)。
  - owner 取网关 X-Gw-Token 的 uname，无令牌（本地直连）回落 'local'，
    与 short_term_quant._sq_conf_owner / futures_kline._current_owner 同口径。
  - page: 'monitor'（期货监控实时主表） / 'shortquant'（短线量化列表）。
  - cols_json: 可见列 key 的 JSON 数组；缺省/异常 => 返回全部列（默认全勾选）。
"""
import base64
import json
import threading

from flask import request

from services import futures_db

_TABLE = "t_col_visible"
_DDL_LOCK = threading.Lock()
_DDL_DONE = False

# 各页面允许的列 key（用于过滤脏数据）。前端渲染顺序与 key 一一对应。
PAGE_KEYS = {
    "monitor": ["num", "period", "sym", "time", "price", "ma", "dma", "boll", "signals"],
    "shortquant": ["idx", "mark", "name", "update", "price", "boll",
                   "oi0", "oi5", "oi10", "oi55", "pats", "ma", "macross", "bias"],
}


def current_owner():
    """当前登录名；无令牌回落 'local'（本地直连开发）。"""
    try:
        token = request.headers.get('X-Gw-Token', '')
        if not token or '.' not in token:
            return 'local'
        body = token.split('.', 1)[0]
        payload = json.loads(base64.urlsafe_b64decode(body))
        uname = str(payload.get('uname') or '').strip()
        return uname or 'local'
    except Exception:
        return 'local'


def _ensure_table(conn):
    global _DDL_DONE
    if _DDL_DONE:
        return True
    with _DDL_LOCK:
        if _DDL_DONE:
            return True
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "CREATE TABLE IF NOT EXISTS %s ("
                    "owner VARCHAR(64) NOT NULL, "
                    "page VARCHAR(32) NOT NULL, "
                    "cols_json TEXT NOT NULL, "
                    "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, "
                    "PRIMARY KEY(owner, page)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4" % _TABLE)
            _DDL_DONE = True
            return True
        except Exception as e:
            print("[列显示配置] 建表失败: %s" % e)
            return False


def load_visible(owner, page):
    """返回可见列 key 列表；无记录/异常返回该页全部列（默认全勾选）。"""
    allowed = PAGE_KEYS.get(page) or []
    default = list(allowed)
    try:
        conn = futures_db.get_connection()
        try:
            if not _ensure_table(conn):
                return default
            with conn.cursor() as cur:
                cur.execute("SELECT cols_json FROM %s WHERE owner=%%s AND page=%%s" % _TABLE,
                            (owner, page))
                row = cur.fetchone()
            if row and row[0]:
                saved = json.loads(row[0]) or []
                # 只保留合法 key，按前端顺序返回；至少保留一列避免整表消失
                keys = [k for k in allowed if k in saved]
                return keys if keys else default
        finally:
            conn.close()
    except Exception:
        pass
    return default


def save_visible(owner, page, keys):
    """保存可见列 key。成功 True。空列表不落库（回落默认全选的语义由 load 保证）。"""
    allowed = PAGE_KEYS.get(page) or []
    clean = [k for k in allowed if k in (keys or [])]
    try:
        payload = json.dumps(clean, ensure_ascii=False)
        conn = futures_db.get_connection()
        try:
            if not _ensure_table(conn):
                return False
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO %s(owner, page, cols_json) VALUES(%%s,%%s,%%s) "
                    "ON DUPLICATE KEY UPDATE cols_json=%%s" % _TABLE,
                    (owner, page, payload, payload))
            conn.commit()
            return True
        finally:
            conn.close()
    except Exception as e:
        print("[列显示配置] 保存失败: %s" % e)
        return False
