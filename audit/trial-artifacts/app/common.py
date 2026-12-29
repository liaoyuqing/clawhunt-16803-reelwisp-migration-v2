"""Shared helpers for the ReelWisp new stack (clipd/threadd/feedd).

PostgreSQL 18 is the system of record; MySQL 8 is the legacy source; Kafka 3.9
carries the transactional-outbox events.
"""
import datetime
import hashlib
import json
import os
import uuid

import psycopg
from psycopg.rows import dict_row

GENESIS = "0" * 64


def utcnow():
    return datetime.datetime.now(datetime.timezone.utc)


def iso(dt):
    if dt is None:
        return None
    if isinstance(dt, str):
        txt = dt.strip()
        if txt.endswith("Z"):
            txt = txt[:-1] + "+00:00"
        dt = datetime.datetime.fromisoformat(txt)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt.astimezone(datetime.timezone.utc).isoformat()


def parse_ts(value):
    if value is None or value == "":
        return None
    if isinstance(value, datetime.datetime):
        dt = value
    else:
        txt = str(value).strip()
        if txt.endswith("Z"):
            txt = txt[:-1] + "+00:00"
        dt = datetime.datetime.fromisoformat(txt)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt.astimezone(datetime.timezone.utc)


def pg_connect():
    return psycopg.connect(
        host=os.environ.get("PG_HOST", "postgres"),
        port=int(os.environ.get("PG_PORT", "5432")),
        dbname=os.environ.get("PG_DB", "reelwisp"),
        user=os.environ.get("PG_USER", "reelwisp"),
        password=os.environ.get("PG_PASSWORD", "reelwisp_pw"),
        row_factory=dict_row,
        connect_timeout=10,
    )


class Tx:
    def __enter__(self):
        self.conn = pg_connect()
        return self.conn

    def __exit__(self, exc_type, exc, tb):
        try:
            if exc_type is None:
                self.conn.commit()
            else:
                self.conn.rollback()
        finally:
            self.conn.close()
        return False


def tx():
    return Tx()


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def sha256_hex(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def audit_append(conn, actor_id, action, entity_type, entity_id, detail=None):
    """Append one hash-chained audit entry inside the caller's transaction."""
    detail = {} if detail is None else detail
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (1680301,))
    row = conn.execute("SELECT entry_hash FROM audit_log ORDER BY seq DESC LIMIT 1").fetchone()
    prev = row["entry_hash"] if row else GENESIS
    created = utcnow()
    body = {
        "actor_id": actor_id,
        "action": action,
        "entity_type": entity_type,
        "entity_id": entity_id,
        "detail": detail,
        "created_at": iso(created),
    }
    entry_hash = sha256_hex(prev + "|" + canonical(body))
    cur = conn.execute(
        "INSERT INTO audit_log(actor_id, action, entity_type, entity_id, detail, created_at, prev_hash, entry_hash) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING seq",
        (actor_id, action, entity_type, entity_id, json.dumps(detail, ensure_ascii=False), created, prev, entry_hash),
    )
    seq = cur.fetchone()["seq"]
    head_row = conn.execute("SELECT value FROM system_state WHERE key='audit_head'").fetchone()
    head = head_row["value"] if head_row else None
    try:
        count = int(head.get("count", 0)) + 1 if isinstance(head, dict) else 1
    except (TypeError, ValueError):
        count = 1
    new_head = json.dumps({"seq": seq, "entry_hash": entry_hash, "count": count})
    conn.execute(
        "INSERT INTO system_state(key, value) VALUES ('audit_head', %s) "
        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        (new_head,),
    )
    return entry_hash


def outbox_insert(conn, event_type, aggregate_id, payload):
    event_id = "ev_" + uuid.uuid4().hex
    conn.execute(
        "INSERT INTO outbox(event_id, topic, event_type, aggregate_id, payload, created_at) "
        "VALUES (%s,%s,%s,%s,%s,%s)",
        (
            event_id,
            os.environ.get("KAFKA_TOPIC", "reelwisp-events"),
            event_type,
            aggregate_id,
            json.dumps(payload, ensure_ascii=False),
            utcnow(),
        ),
    )
    return event_id


def user_exists(conn, user_id):
    if not user_id:
        return None
    return conn.execute("SELECT * FROM users WHERE user_id=%s", (user_id,)).fetchone()


def can_view(conn, viewer_id, video, author=None):
    """Visibility closure shared by detail, feed, comments and remix."""
    if video is None:
        return False
    if video["status"] == "deleted":
        return False
    is_author = viewer_id is not None and viewer_id == video["author_id"]
    if video["status"] != "published" and not is_author:
        return False
    author = author or conn.execute("SELECT * FROM users WHERE user_id=%s", (video["author_id"],)).fetchone()
    if author is None:
        return False
    if author.get("is_deleted") and not is_author:
        return False
    if viewer_id is not None:
        blocked = conn.execute(
            "SELECT 1 FROM blocks WHERE (blocker_id=%s AND blocked_id=%s) "
            "OR (blocker_id=%s AND blocked_id=%s) LIMIT 1",
            (author["user_id"], viewer_id, viewer_id, author["user_id"]),
        ).fetchone()
        if blocked:
            return False
    if is_author:
        return True
    visibility = video["visibility"]
    if visibility == "public":
        return True
    if viewer_id is None:
        return False
    if visibility == "followers":
        return bool(
            conn.execute(
                "SELECT 1 FROM follows WHERE follower_id=%s AND followee_id=%s",
                (viewer_id, author["user_id"]),
            ).fetchone()
        )
    if visibility == "close":
        return bool(
            conn.execute(
                "SELECT 1 FROM close_friends WHERE owner_id=%s AND friend_id=%s",
                (author["user_id"], viewer_id),
            ).fetchone()
        )
    if visibility == "private":
        return False
    return False
