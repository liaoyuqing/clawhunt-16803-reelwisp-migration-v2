"""feedd: detail, feed, remix listing, export/delete, appeals, audit chain and migration control."""
import base64
import datetime
import json
import uuid

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from . import migrator
from .common import (
    GENESIS,
    audit_append,
    can_view,
    canonical,
    iso,
    outbox_insert,
    parse_ts,
    sha256_hex,
    tx,
    user_exists,
    utcnow,
)

app = FastAPI(title="feedd")


class ApiError(Exception):
    def __init__(self, status, code, detail=None):
        self.status = status
        self.code = code
        self.detail = detail or code
        super().__init__(code)


@app.exception_handler(ApiError)
async def _api_error(request, exc):
    return JSONResponse(status_code=exc.status, content={"error": exc.code, "detail": exc.detail})


@app.exception_handler(migrator.MigrationError)
async def _migration_error(request, exc):
    return JSONResponse(status_code=exc.status, content={"error": exc.code, "detail": exc.detail})


def _require_actor(conn, actor):
    user = user_exists(conn, actor)
    if not user or user["is_deleted"]:
        raise ApiError(401, "UNAUTHORIZED", "missing or unknown X-User-Id")
    return user


def _export_rows(rows):
    """Convert exported rows to JSON-friendly dicts, preserving all original columns."""
    out = []
    for row in rows:
        data = dict(row)
        for key, value in list(data.items()):
            if isinstance(value, datetime.datetime):
                data[key] = iso(value)
        out.append(data)
    return out


def _int_arg(body, name, default):
    try:
        return int(body.get(name, default))
    except (TypeError, ValueError):
        return default


@app.get("/health")
def health():
    return {"ok": True, "service": "feedd"}


def _video_detail(conn, video, viewer):
    author = conn.execute("SELECT user_id, handle, display_name, is_deleted FROM users WHERE user_id=%s", (video["author_id"],)).fetchone()
    counters = conn.execute("SELECT * FROM video_counters WHERE video_id=%s", (video["video_id"],)).fetchone() or {
        "like_count": 0,
        "save_count": 0,
        "comment_count": 0,
    }
    captions = []
    for proj in conn.execute(
        "SELECT lang, version FROM caption_projection WHERE video_id=%s ORDER BY lang", (video["video_id"],)
    ).fetchall():
        cues = conn.execute(
            "SELECT cue_index, start_ms, end_ms, text FROM cues WHERE video_id=%s AND lang=%s AND version=%s ORDER BY cue_index",
            (video["video_id"], proj["lang"], proj["version"]),
        ).fetchall()
        captions.append({"lang": proj["lang"], "version": proj["version"], "cues": cues})
    sources = conn.execute(
        "SELECT source_video_id, src_start_ms, src_end_ms FROM video_remix_sources WHERE video_id=%s ORDER BY source_video_id",
        (video["video_id"],),
    ).fetchall()
    children = conn.execute(
        "SELECT v.* FROM video_remix_sources r JOIN videos v ON v.video_id=r.video_id WHERE r.source_video_id=%s ORDER BY v.created_at",
        (video["video_id"],),
    ).fetchall()
    remixes = [
        {"video_id": c["video_id"], "title": c["title"], "author_id": c["author_id"], "visibility": c["visibility"]}
        for c in children
        if can_view(conn, viewer, c)
    ]
    return {
        "video_id": video["video_id"],
        "author_id": video["author_id"],
        "title": video["title"],
        "description": video["description"],
        "visibility": video["visibility"],
        "status": video["status"],
        "duration_ms": video["duration_ms"],
        "publish_at": iso(video["publish_at"]),
        "withdraw_at": iso(video["withdraw_at"]),
        "published_at": iso(video["published_at"]),
        "withdrawn_at": iso(video["withdrawn_at"]),
        "created_at": iso(video["created_at"]),
        "author": {
            "user_id": author["user_id"],
            "handle": author["handle"],
            "display_name": author["display_name"],
        },
        "counters": {
            "like_count": counters["like_count"],
            "save_count": counters["save_count"],
            "comment_count": counters["comment_count"],
        },
        "captions": captions,
        "remix_sources": sources,
        "remixes": remixes,
    }


@app.get("/videos/{video_id}")
def get_video(video_id: str, request: Request):
    viewer = request.headers.get("x-user-id")
    with tx() as conn:
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s", (video_id,)).fetchone()
        if video is None or not can_view(conn, viewer, video):
            raise ApiError(404, "VIDEO_NOT_FOUND")
        return _video_detail(conn, video, viewer)


def _encode_feed_cursor(published_at, video_id):
    return base64.urlsafe_b64encode((iso(published_at) + "|" + video_id).encode("utf-8")).decode("ascii")


def _decode_feed_cursor(cursor):
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True).decode("utf-8")
        ts, vid = raw.split("|", 1)
        if not ts or not vid:
            raise ValueError("incomplete cursor")
        return parse_ts(ts), vid
    except Exception:
        raise ApiError(422, "CURSOR_INVALID", "cursor is malformed")


@app.get("/feed")
def get_feed(request: Request, limit: int = 20, cursor: str = None):
    viewer = request.headers.get("x-user-id")
    limit = max(1, min(int(limit), 100))
    collected = []
    with tx() as conn:
        while len(collected) < limit + 1:
            if cursor:
                ts, vid = _decode_feed_cursor(cursor)
                rows = conn.execute(
                    "SELECT * FROM videos WHERE status='published' AND published_at IS NOT NULL "
                    "AND (published_at, video_id) < (%s, %s) ORDER BY published_at DESC, video_id DESC LIMIT 200",
                    (ts, vid),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM videos WHERE status='published' AND published_at IS NOT NULL "
                    "ORDER BY published_at DESC, video_id DESC LIMIT 200"
                ).fetchall()
            if not rows:
                break
            for v in rows:
                if can_view(conn, viewer, v):
                    collected.append(v)
                    if len(collected) >= limit + 1:
                        break
            last = rows[-1]
            cursor = _encode_feed_cursor(last["published_at"], last["video_id"])
            if len(rows) < 200:
                break
        has_more = len(collected) > limit
        page = collected[:limit]
        items = [
            {
                "video_id": v["video_id"],
                "author_id": v["author_id"],
                "title": v["title"],
                "visibility": v["visibility"],
                "duration_ms": v["duration_ms"],
                "published_at": iso(v["published_at"]),
            }
            for v in page
        ]
        next_cursor = _encode_feed_cursor(page[-1]["published_at"], page[-1]["video_id"]) if has_more and page else None
    return {"items": items, "next_cursor": next_cursor, "has_more": has_more}


@app.get("/videos/{video_id}/remixes")
def list_remixes(video_id: str, request: Request):
    viewer = request.headers.get("x-user-id")
    with tx() as conn:
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s", (video_id,)).fetchone()
        if video is None or not can_view(conn, viewer, video):
            raise ApiError(404, "VIDEO_NOT_FOUND")
        rows = conn.execute(
            "SELECT v.* FROM video_remix_sources r JOIN videos v ON v.video_id=r.video_id "
            "WHERE r.source_video_id=%s ORDER BY v.created_at, v.video_id",
            (video_id,),
        ).fetchall()
        items = [
            {"video_id": r["video_id"], "title": r["title"], "author_id": r["author_id"], "visibility": r["visibility"]}
            for r in rows
            if can_view(conn, viewer, r)
        ]
    return {"video_id": video_id, "remixes": items, "items": items}


@app.get("/users/{user_id}/export")
def export_user(user_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    if actor != user_id:
        raise ApiError(403, "FORBIDDEN", "you may only export your own data")
    with tx() as conn:
        user = conn.execute("SELECT * FROM users WHERE user_id=%s", (user_id,)).fetchone()
        if user is None:
            raise ApiError(404, "USER_NOT_FOUND")
        if user["is_deleted"]:
            raise ApiError(410, "USER_DELETED", "deleted accounts are anonymized and cannot be exported")
        videos = conn.execute(
            "SELECT * FROM videos WHERE author_id=%s ORDER BY created_at, video_id", (user_id,)
        ).fetchall()
        comments = conn.execute(
            "SELECT * FROM comments WHERE author_id=%s ORDER BY created_at, comment_id", (user_id,)
        ).fetchall()
        reactions = conn.execute(
            "SELECT * FROM reactions WHERE user_id=%s ORDER BY created_at, video_id, kind", (user_id,)
        ).fetchall()
        follows = conn.execute(
            "SELECT * FROM follows WHERE follower_id=%s ORDER BY created_at, followee_id", (user_id,)
        ).fetchall()
        close_friends = conn.execute(
            "SELECT * FROM close_friends WHERE owner_id=%s ORDER BY created_at, friend_id", (user_id,)
        ).fetchall()
        blocks = conn.execute(
            "SELECT * FROM blocks WHERE blocker_id=%s ORDER BY created_at, blocked_id", (user_id,)
        ).fetchall()
        audit = conn.execute(
            "SELECT * FROM audit_log WHERE actor_id=%s ORDER BY seq", (user_id,)
        ).fetchall()
    exported_comments = _export_rows(comments)
    for comment in exported_comments:
        if comment.get("deleted_at") is not None:
            comment["body"] = None
    return {
        "export_version": 1,
        "redacted": True,
        "user": _export_rows([user])[0],
        "videos": _export_rows(videos),
        "comments": exported_comments,
        "reactions": _export_rows(reactions),
        "follows": _export_rows(follows),
        "close_friends": _export_rows(close_friends),
        "blocks": _export_rows(blocks),
        "audit": _export_rows(audit),
    }


@app.post("/users/{user_id}/delete")
async def delete_user(user_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    if actor != user_id:
        raise ApiError(403, "FORBIDDEN", "you may only delete your own account")
    with tx() as conn:
        user = conn.execute("SELECT * FROM users WHERE user_id=%s FOR UPDATE", (user_id,)).fetchone()
        if user is None:
            raise ApiError(404, "USER_NOT_FOUND")
        if user["is_deleted"]:
            return {"user_id": user_id, "deleted": True, "already": True, "anonymized": True}
        new_handle = "deleted_" + sha256_hex(user_id)[:12]
        conn.execute(
            "UPDATE users SET is_deleted=true, handle=%s, display_name=NULL, bio=NULL, "
            "deleted_at=now(), updated_at=now() "
            "WHERE user_id=%s",
            (new_handle, user_id),
        )
        affected = conn.execute(
            "SELECT DISTINCT video_id FROM comments WHERE author_id=%s AND deleted_at IS NULL", (user_id,)
        ).fetchall()
        conn.execute(
            "UPDATE comments SET deleted_at=COALESCE(deleted_at, now()), body=NULL "
            "WHERE author_id=%s AND (deleted_at IS NULL OR body IS NOT NULL)",
            (user_id,),
        )
        videos = conn.execute(
            "SELECT video_id, status FROM videos WHERE author_id=%s AND status NOT IN ('withdrawn','deleted') FOR UPDATE",
            (user_id,),
        ).fetchall()
        for v in videos:
            conn.execute(
                "UPDATE videos SET status='withdrawn', withdrawn_at=now(), updated_at=now(), revision=revision+1 WHERE video_id=%s",
                (v["video_id"],),
            )
            event_id = None
            if v["status"] == "published":
                event_id = outbox_insert(conn, "video.withdrawn", v["video_id"], {"video_id": v["video_id"], "author_id": user_id, "reason": "user_deleted"})
            audit_append(
                conn, actor, "video.withdrawn", "video", v["video_id"],
                {"event_id": event_id, "reason": "user_deleted"},
            )
        for row in affected:
            conn.execute(
                "UPDATE video_counters SET comment_count = (SELECT count(*) FROM comments c WHERE c.video_id=%s AND c.deleted_at IS NULL) "
                "WHERE video_id=%s",
                (row["video_id"], row["video_id"]),
            )
        audit_append(conn, actor, "user.deleted", "user", user_id, {"anonymized": True, "videos_withdrawn": len(videos)})
    return {"user_id": user_id, "deleted": True, "already": False, "anonymized": True}


@app.post("/appeals")
async def create_appeal(request: Request):
    actor = request.headers.get("x-user-id")
    body = await request.json()
    entity_type = body.get("entity_type")
    entity_id = body.get("entity_id")
    reason = body.get("reason")
    if not entity_type or not entity_id or not isinstance(reason, str) or not reason.strip():
        raise ApiError(422, "APPEAL_INVALID", "entity_type, entity_id and reason are required")
    appeal_id = "ap_" + uuid.uuid4().hex[:10]
    with tx() as conn:
        _require_actor(conn, actor)
        conn.execute(
            "INSERT INTO appeals(appeal_id, user_id, entity_type, entity_id, reason) VALUES (%s,%s,%s,%s,%s)",
            (appeal_id, actor, entity_type, entity_id, reason),
        )
        audit_append(conn, actor, "appeal.created", "appeal", appeal_id, {"entity_type": entity_type, "entity_id": entity_id, "reason": reason})
    return JSONResponse(
        status_code=201,
        content={"appeal_id": appeal_id, "user_id": actor, "entity_type": entity_type, "entity_id": entity_id, "status": "open"},
    )


@app.post("/appeals/{appeal_id}/resolve")
async def resolve_appeal(appeal_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    body = await request.json()
    resolution = body.get("resolution") or "resolved"
    with tx() as conn:
        _require_actor(conn, actor)
        appeal = conn.execute("SELECT * FROM appeals WHERE appeal_id=%s FOR UPDATE", (appeal_id,)).fetchone()
        if appeal is None:
            raise ApiError(404, "APPEAL_NOT_FOUND")
        if appeal["status"] == "resolved":
            return {"appeal_id": appeal_id, "status": "resolved", "already": True}
        conn.execute(
            "UPDATE appeals SET status='resolved', resolved_at=now(), resolved_by=%s, resolution=%s WHERE appeal_id=%s",
            (actor, resolution, appeal_id),
        )
        audit_append(conn, actor, "appeal.resolved", "appeal", appeal_id, {"resolution": resolution})
    return {"appeal_id": appeal_id, "status": "resolved", "already": False}


@app.post("/audit/verify")
def audit_verify():
    with tx() as conn:
        rows = conn.execute("SELECT * FROM audit_log ORDER BY seq").fetchall()
        prev = GENESIS
        ok = True
        broken = None
        for r in rows:
            body = {
                "actor_id": r["actor_id"],
                "action": r["action"],
                "entity_type": r["entity_type"],
                "entity_id": r["entity_id"],
                "detail": r["detail"],
                "created_at": iso(r["created_at"]),
            }
            h = sha256_hex(prev + "|" + canonical(body))
            if r["prev_hash"] != prev or r["entry_hash"] != h:
                ok = False
                broken = r["seq"]
                break
            prev = r["entry_hash"]
        head_row = conn.execute("SELECT value FROM system_state WHERE key='audit_head'").fetchone()
        head = head_row["value"] if head_row else None
        expected_seq = rows[-1]["seq"] if rows else 0
        if ok and (
            not isinstance(head, dict)
            or head.get("count") != len(rows)
            or head.get("entry_hash") != prev
            or head.get("seq") != expected_seq
        ):
            ok = False
            broken = "head"
    return {"ok": ok, "entries": len(rows), "head_hash": prev, "broken_seq": broken}


@app.get("/admin/state")
def admin_state():
    return migrator.state()


@app.post("/admin/freeze")
async def admin_freeze(request: Request):
    body = await request.json()
    if "frozen" not in body:
        raise ApiError(422, "FROZEN_REQUIRED", "frozen boolean is required")
    migrator.set_freeze(bool(body["frozen"]))
    return migrator.state()


@app.post("/admin/migrate")
async def admin_migrate(request: Request):
    body = await request.json()
    phase = body.get("phase")
    if phase == "reset":
        return migrator.reset_legacy()
    if phase == "backfill":
        return migrator.backfill(_int_arg(body, "batch_size", 50), _int_arg(body, "max_batches", 1000))
    if phase == "catchup":
        counts = migrator.full_scan(_int_arg(body, "batch_size", 200))
        return {"phase": "catchup", "counts": counts, "verify": migrator.verify()}
    if phase == "verify":
        return migrator.verify()
    if phase == "cutover":
        return migrator.cutover()
    if phase == "rollback":
        return migrator.rollback()
    if phase == "state":
        return migrator.state()
    raise ApiError(422, "PHASE_INVALID", "unknown migration phase")
