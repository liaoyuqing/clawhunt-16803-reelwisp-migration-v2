"""threadd: users, follows, close friends, blocks, reactions and comments."""
import base64
import uuid

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .common import audit_append, can_view, iso, parse_ts, tx, user_exists, utcnow

app = FastAPI(title="threadd")


class ApiError(Exception):
    def __init__(self, status, code, detail=None):
        self.status = status
        self.code = code
        self.detail = detail or code
        super().__init__(code)


@app.exception_handler(ApiError)
async def _api_error(request, exc):
    return JSONResponse(status_code=exc.status, content={"error": exc.code, "detail": exc.detail})


def require_user(conn, user_id, status=401):
    user = user_exists(conn, user_id)
    if not user or user.get("is_deleted"):
        if status == 401:
            raise ApiError(401, "UNAUTHORIZED", "missing or unknown X-User-Id")
        raise ApiError(status, "USER_NOT_FOUND", "user does not exist")
    return user


def _encode_cursor(created_at, comment_id):
    raw = (iso(created_at) + "|" + comment_id).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _decode_cursor(cursor):
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True).decode("utf-8")
        ts, cid = raw.split("|", 1)
        if not ts or not cid:
            raise ValueError("incomplete cursor")
        return parse_ts(ts), cid
    except Exception:
        raise ApiError(422, "CURSOR_INVALID", "cursor is malformed")


@app.get("/health")
def health():
    return {"ok": True, "service": "threadd"}


@app.post("/users")
async def create_user(request: Request):
    body = await request.json()
    user_id = body.get("user_id") or ("u_" + uuid.uuid4().hex[:12])
    handle = body.get("handle") or user_id
    now = utcnow()
    with tx() as conn:
        if conn.execute("SELECT 1 FROM users WHERE user_id=%s", (user_id,)).fetchone():
            raise ApiError(409, "USER_EXISTS", "user_id already exists")
        conn.execute(
            "INSERT INTO users(user_id, handle, display_name, bio, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,%s)",
            (user_id, handle, body.get("display_name"), body.get("bio"), now, now),
        )
        conn.execute("INSERT INTO user_counters(user_id) VALUES (%s)", (user_id,))
        audit_append(conn, user_id, "user.created", "user", user_id, {"handle": handle})
    return JSONResponse(status_code=201, content={"user_id": user_id, "handle": handle})


@app.post("/users/{user_id}/follow")
async def follow_user(user_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    if actor == user_id:
        raise ApiError(422, "SELF_FOLLOW", "a user cannot follow themselves")
    with tx() as conn:
        require_user(conn, actor)
        require_user(conn, user_id, status=404)
        inserted = conn.execute(
            "INSERT INTO follows(follower_id, followee_id) VALUES (%s,%s) ON CONFLICT DO NOTHING RETURNING follower_id",
            (actor, user_id),
        ).fetchone()
        if inserted:
            for uid in sorted({actor, user_id}):
                conn.execute("INSERT INTO user_counters(user_id) VALUES (%s) ON CONFLICT DO NOTHING", (uid,))
                conn.execute("SELECT 1 FROM user_counters WHERE user_id=%s FOR UPDATE", (uid,))
            conn.execute("UPDATE user_counters SET following_count=following_count+1 WHERE user_id=%s", (actor,))
            conn.execute("UPDATE user_counters SET follower_count=follower_count+1 WHERE user_id=%s", (user_id,))
            audit_append(conn, actor, "follow.created", "user", user_id, {})
        counters = conn.execute("SELECT * FROM user_counters WHERE user_id=%s", (user_id,)).fetchone()
    return {"following": True, "created": bool(inserted), "follower_count": counters["follower_count"] if counters else 0}


@app.delete("/users/{user_id}/follow")
async def unfollow_user(user_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    with tx() as conn:
        require_user(conn, actor)
        require_user(conn, user_id, status=404)
        removed = conn.execute(
            "DELETE FROM follows WHERE follower_id=%s AND followee_id=%s RETURNING follower_id", (actor, user_id)
        ).fetchone()
        if removed:
            for uid in sorted({actor, user_id}):
                conn.execute("INSERT INTO user_counters(user_id) VALUES (%s) ON CONFLICT DO NOTHING", (uid,))
                conn.execute("SELECT 1 FROM user_counters WHERE user_id=%s FOR UPDATE", (uid,))
            conn.execute(
                "UPDATE user_counters SET following_count=GREATEST(following_count-1,0) WHERE user_id=%s", (actor,)
            )
            conn.execute(
                "UPDATE user_counters SET follower_count=GREATEST(follower_count-1,0) WHERE user_id=%s", (user_id,)
            )
            audit_append(conn, actor, "follow.deleted", "user", user_id, {})
        counters = conn.execute("SELECT * FROM user_counters WHERE user_id=%s", (user_id,)).fetchone()
    return {"following": False, "removed": bool(removed), "follower_count": counters["follower_count"] if counters else 0}


@app.post("/users/{user_id}/close-friends")
async def add_close_friend(user_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    body = await request.json()
    if actor != user_id:
        raise ApiError(403, "FORBIDDEN", "only the owner may manage close friends")
    friend_id = body.get("friend_id")
    with tx() as conn:
        require_user(conn, actor)
        require_user(conn, friend_id, status=404)
        inserted = conn.execute(
            "INSERT INTO close_friends(owner_id, friend_id) VALUES (%s,%s) ON CONFLICT DO NOTHING RETURNING friend_id",
            (user_id, friend_id),
        ).fetchone()
        if inserted:
            audit_append(conn, actor, "close_friend.created", "user", friend_id, {})
    return {"owner_id": user_id, "friend_id": friend_id, "close_friend": True}


@app.delete("/users/{user_id}/close-friends/{friend_id}")
async def remove_close_friend(user_id: str, friend_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    if actor != user_id:
        raise ApiError(403, "FORBIDDEN", "only the owner may manage close friends")
    with tx() as conn:
        require_user(conn, actor)
        removed = conn.execute(
            "DELETE FROM close_friends WHERE owner_id=%s AND friend_id=%s RETURNING friend_id",
            (user_id, friend_id),
        ).fetchone()
        if removed:
            audit_append(conn, actor, "close_friend.deleted", "user", friend_id, {})
    return {"owner_id": user_id, "friend_id": friend_id, "close_friend": False}


@app.post("/users/{user_id}/blocks")
async def add_block(user_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    body = await request.json()
    if actor != user_id:
        raise ApiError(403, "FORBIDDEN", "only the blocker may manage blocks")
    blocked_id = body.get("blocked_id")
    with tx() as conn:
        require_user(conn, actor)
        require_user(conn, blocked_id, status=404)
        inserted = conn.execute(
            "INSERT INTO blocks(blocker_id, blocked_id) VALUES (%s,%s) ON CONFLICT DO NOTHING RETURNING blocked_id",
            (user_id, blocked_id),
        ).fetchone()
        if inserted:
            audit_append(conn, actor, "block.created", "user", blocked_id, {})
    return {"blocker_id": user_id, "blocked_id": blocked_id, "blocked": True}


@app.delete("/users/{user_id}/blocks/{blocked_id}")
async def remove_block(user_id: str, blocked_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    if actor != user_id:
        raise ApiError(403, "FORBIDDEN", "only the blocker may manage blocks")
    with tx() as conn:
        require_user(conn, actor)
        removed = conn.execute(
            "DELETE FROM blocks WHERE blocker_id=%s AND blocked_id=%s RETURNING blocked_id",
            (user_id, blocked_id),
        ).fetchone()
        if removed:
            audit_append(conn, actor, "block.deleted", "user", blocked_id, {})
    return {"blocker_id": user_id, "blocked_id": blocked_id, "blocked": False}


@app.get("/users/{user_id}/counters")
def user_counters(user_id: str):
    with tx() as conn:
        row = conn.execute("SELECT * FROM user_counters WHERE user_id=%s", (user_id,)).fetchone()
        if row is None:
            raise ApiError(404, "USER_NOT_FOUND")
    return row


@app.post("/videos/{video_id}/reactions")
async def add_reaction(video_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    body = await request.json()
    kind = body.get("kind")
    if kind not in ("like", "save"):
        raise ApiError(422, "KIND_INVALID", "kind must be like or save")
    with tx() as conn:
        require_user(conn, actor)
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s", (video_id,)).fetchone()
        if video is None or not can_view(conn, actor, video):
            raise ApiError(404, "VIDEO_NOT_FOUND")
        conn.execute("INSERT INTO video_counters(video_id) VALUES (%s) ON CONFLICT DO NOTHING", (video_id,))
        inserted = conn.execute(
            "INSERT INTO reactions(user_id, video_id, kind) VALUES (%s,%s,%s) "
            "ON CONFLICT (user_id, video_id, kind) DO NOTHING RETURNING user_id",
            (actor, video_id, kind),
        ).fetchone()
        column = "like_count" if kind == "like" else "save_count"
        if inserted:
            conn.execute(
                "UPDATE video_counters SET %s = %s + 1 WHERE video_id=%%s" % (column, column), (video_id,)
            )
            audit_append(conn, actor, "reaction.created", "video", video_id, {"kind": kind})
        counters = conn.execute("SELECT * FROM video_counters WHERE video_id=%s", (video_id,)).fetchone()
        counters = counters or {"like_count": 0, "save_count": 0}
    return {"created": bool(inserted), "kind": kind, "like_count": counters["like_count"], "save_count": counters["save_count"]}


@app.delete("/videos/{video_id}/reactions/{kind}")
async def remove_reaction(video_id: str, kind: str, request: Request):
    actor = request.headers.get("x-user-id")
    if kind not in ("like", "save"):
        raise ApiError(422, "KIND_INVALID", "kind must be like or save")
    with tx() as conn:
        require_user(conn, actor)
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s", (video_id,)).fetchone()
        if video is None or not can_view(conn, actor, video):
            raise ApiError(404, "VIDEO_NOT_FOUND")
        removed = conn.execute(
            "DELETE FROM reactions WHERE user_id=%s AND video_id=%s AND kind=%s RETURNING user_id",
            (actor, video_id, kind),
        ).fetchone()
        column = "like_count" if kind == "like" else "save_count"
        if removed:
            conn.execute(
                "UPDATE video_counters SET %s = GREATEST(%s - 1, 0) WHERE video_id=%%s" % (column, column), (video_id,)
            )
            audit_append(conn, actor, "reaction.deleted", "video", video_id, {"kind": kind})
        counters = conn.execute("SELECT * FROM video_counters WHERE video_id=%s", (video_id,)).fetchone()
        counters = counters or {"like_count": 0, "save_count": 0}
    return {"removed": bool(removed), "kind": kind, "like_count": counters["like_count"], "save_count": counters["save_count"]}


@app.post("/videos/{video_id}/comments")
async def add_comment(video_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    body = await request.json()
    text = body.get("body")
    if not isinstance(text, str) or not text.strip():
        raise ApiError(422, "BODY_REQUIRED", "comment body is required")
    with tx() as conn:
        require_user(conn, actor)
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s", (video_id,)).fetchone()
        if video is None or not can_view(conn, actor, video):
            raise ApiError(404, "VIDEO_NOT_FOUND")
        parent_id = body.get("parent_id")
        if parent_id:
            parent = conn.execute("SELECT * FROM comments WHERE comment_id=%s FOR SHARE", (parent_id,)).fetchone()
            if parent is None or parent["video_id"] != video_id:
                raise ApiError(422, "PARENT_INVALID", "parent comment is missing or belongs to another video")
            if parent["deleted_at"] is not None:
                raise ApiError(409, "PARENT_TOMBSTONED", "cannot reply to a tombstoned comment")
        comment_id = body.get("comment_id") or ("c_" + uuid.uuid4().hex[:12])
        created = utcnow()
        inserted = conn.execute(
            "INSERT INTO comments(comment_id, video_id, author_id, parent_id, body, created_at) "
            "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (comment_id) DO NOTHING RETURNING comment_id",
            (comment_id, video_id, actor, parent_id, text, created),
        ).fetchone()
        if not inserted:
            raise ApiError(409, "COMMENT_EXISTS", "comment_id already exists")
        conn.execute("INSERT INTO video_counters(video_id) VALUES (%s) ON CONFLICT DO NOTHING", (video_id,))
        conn.execute("UPDATE video_counters SET comment_count = comment_count + 1 WHERE video_id=%s", (video_id,))
        audit_append(conn, actor, "comment.created", "comment", comment_id, {"video_id": video_id})
    return JSONResponse(
        status_code=201,
        content={
            "comment_id": comment_id,
            "video_id": video_id,
            "author_id": actor,
            "parent_id": parent_id,
            "body": text,
            "created_at": iso(created),
            "tombstone": False,
        },
    )


@app.delete("/comments/{comment_id}")
async def delete_comment(comment_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    with tx() as conn:
        require_user(conn, actor)
        comment = conn.execute("SELECT * FROM comments WHERE comment_id=%s FOR UPDATE", (comment_id,)).fetchone()
        if comment is None:
            raise ApiError(404, "COMMENT_NOT_FOUND")
        if comment["author_id"] != actor:
            raise ApiError(403, "FORBIDDEN")
        if comment["deleted_at"] is not None:
            return {"comment_id": comment_id, "tombstone": True, "already": True}
        conn.execute(
            "UPDATE comments SET deleted_at=now(), body=NULL WHERE comment_id=%s AND deleted_at IS NULL",
            (comment_id,),
        )
        conn.execute(
            "UPDATE video_counters SET comment_count=GREATEST(comment_count-1,0) WHERE video_id=%s",
            (comment["video_id"],),
        )
        audit_append(conn, actor, "comment.deleted", "comment", comment_id, {"video_id": comment["video_id"]})
    return {"comment_id": comment_id, "tombstone": True, "already": False}


@app.get("/videos/{video_id}/comments")
def list_comments(video_id: str, request: Request, limit: int = 50, cursor: str = None):
    viewer = request.headers.get("x-user-id")
    limit = max(1, min(int(limit), 200))
    with tx() as conn:
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s", (video_id,)).fetchone()
        if video is None or not can_view(conn, viewer, video):
            raise ApiError(404, "VIDEO_NOT_FOUND")
        blocked = set()
        if viewer:
            rows = conn.execute(
                "SELECT blocked_id AS uid FROM blocks WHERE blocker_id=%s UNION SELECT blocker_id AS uid FROM blocks WHERE blocked_id=%s",
                (viewer, viewer),
            ).fetchall()
            blocked = {r["uid"] for r in rows}
        rows = conn.execute(
            "SELECT * FROM comments WHERE video_id=%s ORDER BY created_at, comment_id", (video_id,)
        ).fetchall()
        by_id = {r["comment_id"]: r for r in rows}
        hidden = set()

        def _is_hidden(cid, stack=None):
            if cid in hidden:
                return True
            if stack is None:
                stack = set()
            if cid in stack:
                return False
            row = by_id.get(cid)
            if row is None:
                return False
            if row["author_id"] in blocked:
                hidden.add(cid)
                return True
            parent_id = row["parent_id"]
            if parent_id and _is_hidden(parent_id, stack | {cid}):
                hidden.add(cid)
                return True
            return False

        for r in rows:
            _is_hidden(r["comment_id"])
        visible = [r for r in rows if r["comment_id"] not in hidden]
        if cursor:
            cts, cid = _decode_cursor(cursor)
            visible = [r for r in visible if (r["created_at"], r["comment_id"]) > (cts, cid)]
        page = visible[:limit]
        has_more = len(visible) > limit
        next_cursor = _encode_cursor(page[-1]["created_at"], page[-1]["comment_id"]) if has_more and page else None
        items = [
            {
                "comment_id": r["comment_id"],
                "video_id": r["video_id"],
                "author_id": r["author_id"],
                "parent_id": r["parent_id"],
                "body": None if r["deleted_at"] is not None else r["body"],
                "tombstone": r["deleted_at"] is not None,
                "created_at": iso(r["created_at"]),
                "deleted_at": iso(r["deleted_at"]),
            }
            for r in page
        ]
        counter = conn.execute("SELECT comment_count FROM video_counters WHERE video_id=%s", (video_id,)).fetchone()
    return {
        "video_id": video_id,
        "items": items,
        "next_cursor": next_cursor,
        "has_more": has_more,
        "comment_count": counter["comment_count"] if counter else 0,
    }


@app.post("/internal/counters/reconcile")
async def reconcile_counters():
    changed = 0
    with tx() as conn:
        current = {r["video_id"]: r for r in conn.execute("SELECT * FROM video_counters").fetchall()}
        rows = conn.execute(
            "SELECT v.video_id, "
            "COALESCE((SELECT count(*) FROM reactions r WHERE r.video_id=v.video_id AND r.kind='like'),0) AS like_count, "
            "COALESCE((SELECT count(*) FROM reactions r WHERE r.video_id=v.video_id AND r.kind='save'),0) AS save_count, "
            "COALESCE((SELECT count(*) FROM comments c WHERE c.video_id=v.video_id AND c.deleted_at IS NULL),0) AS comment_count "
            "FROM videos v"
        ).fetchall()
        for r in rows:
            cur = current.get(r["video_id"])
            if cur is None:
                conn.execute(
                    "INSERT INTO video_counters(video_id, like_count, save_count, comment_count) VALUES (%s,%s,%s,%s)",
                    (r["video_id"], r["like_count"], r["save_count"], r["comment_count"]),
                )
                changed += 1
            elif (cur["like_count"], cur["save_count"], cur["comment_count"]) != (
                r["like_count"], r["save_count"], r["comment_count"]
            ):
                conn.execute(
                    "UPDATE video_counters SET like_count=%s, save_count=%s, comment_count=%s WHERE video_id=%s",
                    (r["like_count"], r["save_count"], r["comment_count"], r["video_id"]),
                )
                changed += 1
        ucur = {r["user_id"]: r for r in conn.execute("SELECT * FROM user_counters").fetchall()}
        urows = conn.execute(
            "SELECT u.user_id, "
            "COALESCE((SELECT count(*) FROM follows f WHERE f.followee_id=u.user_id),0) AS follower_count, "
            "COALESCE((SELECT count(*) FROM follows f WHERE f.follower_id=u.user_id),0) AS following_count "
            "FROM users u"
        ).fetchall()
        for r in urows:
            cur = ucur.get(r["user_id"])
            if cur is None:
                conn.execute(
                    "INSERT INTO user_counters(user_id, follower_count, following_count) VALUES (%s,%s,%s)",
                    (r["user_id"], r["follower_count"], r["following_count"]),
                )
                changed += 1
            elif (cur["follower_count"], cur["following_count"]) != (r["follower_count"], r["following_count"]):
                conn.execute(
                    "UPDATE user_counters SET follower_count=%s, following_count=%s WHERE user_id=%s",
                    (r["follower_count"], r["following_count"], r["user_id"]),
                )
                changed += 1
    return {"reconciled": True, "changed": changed}
