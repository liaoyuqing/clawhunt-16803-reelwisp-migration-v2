"""Legacy MySQL -> PostgreSQL migration: resumable backfill, freeze, catch-up, digest verify, cutover, rollback."""
import datetime
import json
import os
import uuid

import pymysql

from .common import audit_append, canonical, iso, parse_ts, sha256_hex, tx, utcnow

ORDER = ["users", "videos", "captions", "comments", "likes", "follows", "blocks"]
COMPOSITE = {"likes": ("user_id", "video_id"), "follows": ("follower_id", "followee_id"), "blocks": ("blocker_id", "blocked_id")}


class MigrationError(Exception):
    def __init__(self, status, code, detail=None):
        self.status = status
        self.code = code
        self.detail = detail or code
        super().__init__(code)


def mysql_conn():
    return pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "mysql"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        user=os.environ.get("MYSQL_USER", "root"),
        password=os.environ.get("MYSQL_PASSWORD", "reelwisp_legacy_pw"),
        database=os.environ.get("MYSQL_DB", "reelwisp_legacy"),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=False,
        connect_timeout=10,
    )


def _q(my, sql, args=None):
    cur = my.cursor()
    cur.execute(sql, args or ())
    return cur.fetchall()


VALID_VISIBILITIES = {"public", "followers", "close", "private"}
VALID_VIDEO_STATUSES = {"draft", "scheduled", "published", "withdrawn", "deleted"}


def _valid_user(row):
    return bool(row["handle"] and str(row["handle"]).strip())


def _valid_video(row, valid_users):
    return (
        row["author_id"] in valid_users
        and row["duration_ms"] is not None
        and row["duration_ms"] > 0
        and row["visibility"] in VALID_VISIBILITIES
        and row["status"] in VALID_VIDEO_STATUSES
    )


def _key(entity, row):
    if entity in COMPOSITE:
        a, b = COMPOSITE[entity]
        return row["a"] + "|" + row["b"]
    if entity == "captions":
        return str(row["caption_id"])
    return row[{"users": "user_id", "videos": "video_id", "comments": "comment_id"}[entity]]


def _fetch_batch(my, entity, last_key, batch_size):
    cur = my.cursor()
    if entity in ("users", "videos", "comments"):
        col = {"users": "user_id", "videos": "video_id", "comments": "comment_id"}[entity]
        cur.execute("SELECT * FROM %s WHERE %s > %%s ORDER BY %s LIMIT %%s" % (entity, col, col), (last_key or "", batch_size))
        rows = cur.fetchall()
        if entity != "captions":
            return rows
        return rows
    if entity == "captions":
        lk = int(last_key) if last_key not in (None, "") else 0
        cur.execute("SELECT * FROM captions WHERE caption_id > %s ORDER BY caption_id LIMIT %s", (lk, batch_size))
        candidates = cur.fetchall()
        if not candidates:
            return []
        # A caption revision group is (video_id, lang, version).  Legacy rows for
        # one group are normally contiguous, but do not rely on that: read every
        # row of every group that intersects the key window.  If reading a group
        # extends the window, keep closing over the extended window so no row is
        # skipped and no revision is migrated partially.
        rows_by_id = {}
        processed_groups = set()
        max_id = max(r["caption_id"] for r in candidates)
        while True:
            cur.execute(
                "SELECT * FROM captions WHERE caption_id > %s AND caption_id <= %s ORDER BY caption_id",
                (lk, max_id),
            )
            new_groups = []
            for r in cur.fetchall():
                group = (r["video_id"], r["lang"], r["version"])
                if group not in processed_groups and group not in new_groups:
                    new_groups.append(group)
            if not new_groups:
                break
            for video_id, lang, version in new_groups:
                processed_groups.add((video_id, lang, version))
                cur.execute(
                    "SELECT * FROM captions WHERE video_id=%s AND lang=%s AND version=%s ORDER BY caption_id",
                    (video_id, lang, version),
                )
                for r in cur.fetchall():
                    rows_by_id[r["caption_id"]] = r
                    if r["caption_id"] > max_id:
                        max_id = r["caption_id"]
        rows = sorted(rows_by_id.values(), key=lambda r: r["caption_id"])
        return rows
    a, b = COMPOSITE[entity]
    la, lb = (last_key.split("|", 1) + [""])[:2] if last_key else ("", "")
    cur.execute(
        "SELECT %s AS a, %s AS b, MIN(created_at) AS created_at FROM %s WHERE (%s, %s) > (%%s, %%s) "
        "GROUP BY %s, %s ORDER BY %s, %s LIMIT %%s" % (a, b, entity, a, b, a, b, a, b),
        (la, lb, batch_size),
    )
    return cur.fetchall()


def _legacy_index(my):
    valid_users = {r["user_id"] for r in _q(my, "SELECT * FROM users") if _valid_user(r)}
    videos = {r["video_id"]: r for r in _q(my, "SELECT * FROM videos")}
    valid_videos = {vid: v for vid, v in videos.items() if _valid_video(v, valid_users)}
    comments = {r["comment_id"]: r for r in _q(my, "SELECT * FROM comments")}
    return valid_users, videos, valid_videos, comments


def validate_caption_group(rows, valid_videos):
    """Return (cues_sorted, reason): cues_sorted is None when the group is invalid."""
    video_id = rows[0]["video_id"]
    lang = rows[0]["lang"]
    version = rows[0]["version"]
    video = valid_videos.get(video_id)
    if video is None:
        return None, "missing video"
    if not isinstance(lang, str) or not lang.strip():
        return None, "empty lang"
    if not isinstance(version, int) or version < 1:
        return None, "invalid version"
    parsed = []
    for r in rows:
        start, end, text = r["start_ms"], r["end_ms"], r["text"]
        if not isinstance(start, int) or not isinstance(end, int) or start < 0 or end <= start:
            return None, "invalid cue range"
        if end > video["duration_ms"]:
            return None, "cue beyond duration"
        if not isinstance(text, str) or not text.strip():
            return None, "empty cue text"
        parsed.append({"start_ms": start, "end_ms": end, "text": text})
    parsed.sort(key=lambda c: (c["start_ms"], c["end_ms"], c["text"]))
    for prev, cur in zip(parsed, parsed[1:]):
        if cur["start_ms"] < prev["end_ms"]:
            return None, "overlapping cues"
    for i, c in enumerate(parsed):
        c["cue_index"] = i
    return parsed, None


def _quarantine(conn, entity, key, reason):
    conn.execute(
        "INSERT INTO migration_quarantine(entity, source_key, reason) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
        (entity, key, reason),
    )


def _process_batch(conn, my, entity, rows, valid_videos, valid_users, comment_index):
    for row in rows:
        if entity == "users":
            uid = row["user_id"]
            if not row["handle"] or not str(row["handle"]).strip():
                _quarantine(conn, entity, uid, "empty handle")
                continue
            conn.execute(
                "INSERT INTO users(user_id, handle, display_name, bio, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,now()) "
                "ON CONFLICT (user_id) DO UPDATE SET handle=EXCLUDED.handle, display_name=EXCLUDED.display_name, "
                "bio=EXCLUDED.bio, created_at=EXCLUDED.created_at, updated_at=now()",
                (uid, row["handle"], row["display_name"], row["bio"], parse_ts(row["created_at"])),
            )
            conn.execute("INSERT INTO user_counters(user_id) VALUES (%s) ON CONFLICT DO NOTHING", (uid,))
        elif entity == "videos":
            vid = row["video_id"]
            if vid not in valid_videos or row["visibility"] not in ("public", "followers", "close", "private") \
                    or row["status"] not in ("draft", "scheduled", "published", "withdrawn", "deleted"):
                _quarantine(conn, entity, vid, "orphan author or invalid video fields")
                continue
            conn.execute(
                "INSERT INTO videos(video_id, author_id, title, description, visibility, status, duration_ms, publish_at, "
                "withdraw_at, published_at, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,now()) "
                "ON CONFLICT (video_id) DO UPDATE SET author_id=EXCLUDED.author_id, title=EXCLUDED.title, "
                "description=EXCLUDED.description, visibility=EXCLUDED.visibility, status=EXCLUDED.status, "
                "duration_ms=EXCLUDED.duration_ms, publish_at=EXCLUDED.publish_at, withdraw_at=EXCLUDED.withdraw_at, "
                "published_at=EXCLUDED.published_at, created_at=EXCLUDED.created_at, updated_at=now()",
                (
                    vid, row["author_id"], row["title"], row["description"], row["visibility"], row["status"],
                    row["duration_ms"], parse_ts(row["publish_at"]), parse_ts(row["withdraw_at"]),
                    parse_ts(row["published_at"]), parse_ts(row["created_at"]),
                ),
            )
            conn.execute("INSERT INTO video_counters(video_id) VALUES (%s) ON CONFLICT DO NOTHING", (vid,))
        elif entity == "captions":
            # handled as groups by caller
            pass
        elif entity == "comments":
            cid = row["comment_id"]
            ok = row["video_id"] in valid_videos and row["author_id"] in valid_users and isinstance(row["body"], str) and row["body"].strip()
            if ok and row["parent_id"]:
                parent = comment_index.get(row["parent_id"])
                ok = parent is not None and parent["video_id"] == row["video_id"]
            if not ok:
                _quarantine(conn, entity, cid, "orphan video/author, invalid parent or empty body")
                continue
            conn.execute(
                "INSERT INTO comments(comment_id, video_id, author_id, parent_id, body, created_at) VALUES (%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT (comment_id) DO UPDATE SET video_id=EXCLUDED.video_id, author_id=EXCLUDED.author_id, "
                "body=EXCLUDED.body, parent_id=EXCLUDED.parent_id, created_at=EXCLUDED.created_at",
                (cid, row["video_id"], row["author_id"], row["parent_id"], row["body"], parse_ts(row["created_at"])),
            )
        elif entity == "likes":
            if row["a"] not in valid_users or row["b"] not in valid_videos:
                _quarantine(conn, entity, row["a"] + "|" + row["b"], "orphan user or video")
                continue
            conn.execute(
                "INSERT INTO reactions(user_id, video_id, kind, created_at) VALUES (%s,%s,'like',%s) "
                "ON CONFLICT (user_id, video_id, kind) DO UPDATE SET created_at=EXCLUDED.created_at",
                (row["a"], row["b"], parse_ts(row["created_at"])),
            )
        elif entity == "follows":
            if row["a"] == row["b"] or row["a"] not in valid_users or row["b"] not in valid_users:
                _quarantine(conn, entity, row["a"] + "|" + row["b"], "self follow or orphan user")
                continue
            conn.execute(
                "INSERT INTO follows(follower_id, followee_id, created_at) VALUES (%s,%s,%s) "
                "ON CONFLICT (follower_id, followee_id) DO UPDATE SET created_at=EXCLUDED.created_at",
                (row["a"], row["b"], parse_ts(row["created_at"])),
            )
        elif entity == "blocks":
            if row["a"] not in valid_users or row["b"] not in valid_users:
                _quarantine(conn, entity, row["a"] + "|" + row["b"], "orphan user")
                continue
            conn.execute(
                "INSERT INTO blocks(blocker_id, blocked_id, created_at) VALUES (%s,%s,%s) "
                "ON CONFLICT (blocker_id, blocked_id) DO UPDATE SET created_at=EXCLUDED.created_at",
                (row["a"], row["b"], parse_ts(row["created_at"])),
            )


def _process_caption_groups(conn, rows, valid_videos):
    groups = {}
    for row in rows:
        groups.setdefault((row["video_id"], row["lang"], row["version"]), []).append(row)
    for (video_id, lang, version), group in groups.items():
        cues, reason = validate_caption_group(group, valid_videos)
        if cues is None:
            for r in group:
                _quarantine(conn, "captions", str(r["caption_id"]), reason)
            continue
        conn.execute(
            "INSERT INTO caption_versions(video_id, lang, version, created_at, created_by) VALUES (%s,%s,%s,now(),'migration') "
            "ON CONFLICT (video_id, lang, version) DO NOTHING",
            (video_id, lang, version),
        )
        conn.execute("DELETE FROM cues WHERE video_id=%s AND lang=%s AND version=%s", (video_id, lang, version))
        for cue in cues:
            conn.execute(
                "INSERT INTO cues(video_id, lang, version, cue_index, start_ms, end_ms, text) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                (video_id, lang, version, cue["cue_index"], cue["start_ms"], cue["end_ms"], cue["text"]),
            )
        conn.execute(
            "INSERT INTO caption_projection(video_id, lang, version, updated_at) VALUES (%s,%s,%s,now()) "
            "ON CONFLICT (video_id, lang) DO UPDATE SET version=GREATEST(caption_projection.version, EXCLUDED.version), updated_at=now()",
            (video_id, lang, version),
        )


def _reconcile(conn):
    conn.execute(
        "INSERT INTO video_counters(video_id, like_count, save_count, comment_count) "
        "SELECT v.video_id, "
        "COALESCE((SELECT count(*) FROM reactions r WHERE r.video_id=v.video_id AND r.kind='like'),0), "
        "COALESCE((SELECT count(*) FROM reactions r WHERE r.video_id=v.video_id AND r.kind='save'),0), "
        "COALESCE((SELECT count(*) FROM comments c WHERE c.video_id=v.video_id AND c.deleted_at IS NULL),0) "
        "FROM videos v "
        "ON CONFLICT (video_id) DO UPDATE SET like_count=EXCLUDED.like_count, "
        "save_count=EXCLUDED.save_count, comment_count=EXCLUDED.comment_count"
    )
    conn.execute(
        "INSERT INTO user_counters(user_id, follower_count, following_count) "
        "SELECT u.user_id, "
        "COALESCE((SELECT count(*) FROM follows f WHERE f.followee_id=u.user_id),0), "
        "COALESCE((SELECT count(*) FROM follows f WHERE f.follower_id=u.user_id),0) "
        "FROM users u "
        "ON CONFLICT (user_id) DO UPDATE SET follower_count=EXCLUDED.follower_count, "
        "following_count=EXCLUDED.following_count"
    )


def backfill(batch_size=50, max_batches=1000):
    try:
        batch_size = max(1, int(batch_size))
    except (TypeError, ValueError):
        batch_size = 50
    try:
        max_batches = max(0, int(max_batches))
    except (TypeError, ValueError):
        max_batches = 1000
    my = mysql_conn()
    batches = 0
    try:
        valid_users, videos, valid_videos, comment_index = _legacy_index(my)
        with tx() as conn:
            for entity in ORDER:
                conn.execute(
                    "INSERT INTO migration_checkpoints(name, last_key, rows_done, done) "
                    "VALUES (%s,'',0,false) ON CONFLICT (name) DO NOTHING",
                    (entity,),
                )
            for entity in ORDER:
                cp = conn.execute("SELECT * FROM migration_checkpoints WHERE name=%s", (entity,)).fetchone()
                if cp["done"]:
                    continue
                while batches < max_batches:
                    rows = _fetch_batch(my, entity, cp["last_key"] or "", batch_size)
                    if not rows:
                        conn.execute(
                            "UPDATE migration_checkpoints SET done=true, updated_at=now() WHERE name=%s", (entity,)
                        )
                        break
                    if entity == "captions":
                        _process_caption_groups(conn, rows, valid_videos)
                    else:
                        _process_batch(conn, my, entity, rows, valid_videos, valid_users, comment_index)
                    last_key = _key(entity, rows[-1])
                    rows_done = int(cp["rows_done"]) + len(rows)
                    complete = len(rows) < batch_size
                    conn.execute(
                        "UPDATE migration_checkpoints SET last_key=%s, rows_done=%s, done=%s, updated_at=now() "
                        "WHERE name=%s",
                        (last_key, rows_done, complete, entity),
                    )
                    cp["last_key"], cp["rows_done"], cp["done"] = last_key, rows_done, complete
                    batches += 1
                    if complete:
                        break
                if batches >= max_batches:
                    break
            all_done = conn.execute(
                "SELECT COALESCE(bool_and(done),false) AS d FROM migration_checkpoints WHERE name = ANY(%s)",
                (ORDER,),
            ).fetchone()["d"]
            if all_done:
                _reconcile(conn)
            cps = conn.execute(
                "SELECT name, last_key, rows_done, done FROM migration_checkpoints ORDER BY name"
            ).fetchall()
    finally:
        my.close()
    return {"phase": "backfill", "batches_run": batches, "done": bool(all_done), "checkpoints": cps}


def full_scan(batch_size=200):
    try:
        batch_size = max(1, int(batch_size))
    except (TypeError, ValueError):
        batch_size = 200
    my = mysql_conn()
    try:
        valid_users, videos, valid_videos, comment_index = _legacy_index(my)
        counts = {}
        with tx() as conn:
            for entity in ORDER:
                last_key = ""
                done = False
                rows_done = 0
                while not done:
                    rows = _fetch_batch(my, entity, last_key, batch_size)
                    if not rows:
                        break
                    if entity == "captions":
                        _process_caption_groups(conn, rows, valid_videos)
                    else:
                        _process_batch(conn, my, entity, rows, valid_videos, valid_users, comment_index)
                    last_key = _key(entity, rows[-1])
                    rows_done += len(rows)
                    done = len(rows) < batch_size
                counts[entity] = rows_done
            _reconcile(conn)
    finally:
        my.close()
    return counts


def _source_digests(my):
    valid_users, videos, valid_videos, comment_index = _legacy_index(my)
    out = {e: {} for e in ORDER}
    for u in _q(my, "SELECT * FROM users"):
        if not u["handle"] or not str(u["handle"]).strip():
            continue
        fields = [u["user_id"], u["handle"], u["display_name"], u["bio"], iso(u["created_at"])]
        out["users"][u["user_id"]] = sha256_hex(canonical(fields))
    for vid, v in valid_videos.items():
        fields = [
            v["video_id"], v["author_id"], v["title"], v["description"], v["visibility"], v["status"],
            v["duration_ms"], iso(v["publish_at"]), iso(v["withdraw_at"]), iso(v["published_at"]), iso(v["created_at"]),
        ]
        out["videos"][vid] = sha256_hex(canonical(fields))
    groups = {}
    for r in _q(my, "SELECT * FROM captions ORDER BY caption_id"):
        groups.setdefault((r["video_id"], r["lang"], r["version"]), []).append(r)
    for (video_id, lang, version), group in groups.items():
        cues, reason = validate_caption_group(group, valid_videos)
        if cues is None:
            continue
        for c in cues:
            key = "%s|%s|%s|%s" % (video_id, lang, version, c["cue_index"])
            out["captions"][key] = sha256_hex(
                canonical([video_id, lang, version, c["cue_index"], c["start_ms"], c["end_ms"], c["text"]])
            )
    for cid, c in comment_index.items():
        ok = c["video_id"] in valid_videos and c["author_id"] in valid_users and isinstance(c["body"], str) and c["body"].strip()
        if ok and c["parent_id"]:
            parent = comment_index.get(c["parent_id"])
            ok = parent is not None and parent["video_id"] == c["video_id"]
        if not ok:
            continue
        fields = [c["comment_id"], c["video_id"], c["author_id"], c["parent_id"], c["body"], iso(c["created_at"])]
        out["comments"][cid] = sha256_hex(canonical(fields))
    for entity in ("likes", "follows", "blocks"):
        a, b = COMPOSITE[entity]
        rows = _q(
            my,
            "SELECT %s AS a, %s AS b, MIN(created_at) AS created_at FROM %s GROUP BY %s, %s" % (a, b, entity, a, b),
        )
        for r in rows:
            if entity == "likes":
                okay = r["a"] in valid_users and r["b"] in valid_videos
            elif entity == "follows":
                okay = r["a"] != r["b"] and r["a"] in valid_users and r["b"] in valid_users
            else:
                okay = r["a"] in valid_users and r["b"] in valid_users
            if not okay:
                continue
            key = r["a"] + "|" + r["b"]
            out[entity][key] = sha256_hex(canonical([r["a"], r["b"], iso(r["created_at"])]))
    return out


def _pg_digests(conn):
    out = {e: {} for e in ORDER}
    for u in conn.execute("SELECT * FROM users WHERE user_id LIKE 'U-L-%'").fetchall():
        fields = [u["user_id"], u["handle"], u["display_name"], u["bio"], iso(u["created_at"])]
        out["users"][u["user_id"]] = sha256_hex(canonical(fields))
    for v in conn.execute("SELECT * FROM videos WHERE video_id LIKE 'V-L-%'").fetchall():
        fields = [
            v["video_id"], v["author_id"], v["title"], v["description"], v["visibility"], v["status"],
            v["duration_ms"], iso(v["publish_at"]), iso(v["withdraw_at"]), iso(v["published_at"]), iso(v["created_at"]),
        ]
        out["videos"][v["video_id"]] = sha256_hex(canonical(fields))
    for r in conn.execute(
        "SELECT c.video_id, c.lang, c.version, c.cue_index, c.start_ms, c.end_ms, c.text FROM cues c "
        "JOIN caption_versions cv ON cv.video_id=c.video_id AND cv.lang=c.lang AND cv.version=c.version "
        "WHERE c.video_id LIKE 'V-L-%'"
    ).fetchall():
        key = "%s|%s|%s|%s" % (r["video_id"], r["lang"], r["version"], r["cue_index"])
        out["captions"][key] = sha256_hex(
            canonical([r["video_id"], r["lang"], r["version"], r["cue_index"], r["start_ms"], r["end_ms"], r["text"]])
        )
    for c in conn.execute("SELECT * FROM comments WHERE comment_id LIKE 'C-L-%'").fetchall():
        fields = [c["comment_id"], c["video_id"], c["author_id"], c["parent_id"], c["body"], iso(c["created_at"])]
        out["comments"][c["comment_id"]] = sha256_hex(canonical(fields))
    for r in conn.execute(
        "SELECT user_id AS a, video_id AS b, created_at FROM reactions "
        "WHERE kind='like' AND user_id LIKE 'U-L-%' AND video_id LIKE 'V-L-%'"
    ).fetchall():
        out["likes"][r["a"] + "|" + r["b"]] = sha256_hex(canonical([r["a"], r["b"], iso(r["created_at"])]))
    for r in conn.execute(
        "SELECT follower_id AS a, followee_id AS b, created_at FROM follows WHERE follower_id LIKE 'U-L-%' AND followee_id LIKE 'U-L-%'"
    ).fetchall():
        out["follows"][r["a"] + "|" + r["b"]] = sha256_hex(canonical([r["a"], r["b"], iso(r["created_at"])]))
    for r in conn.execute(
        "SELECT blocker_id AS a, blocked_id AS b, created_at FROM blocks WHERE blocker_id LIKE 'U-L-%' AND blocked_id LIKE 'U-L-%'"
    ).fetchall():
        out["blocks"][r["a"] + "|" + r["b"]] = sha256_hex(canonical([r["a"], r["b"], iso(r["created_at"])]))
    return out


def verify():
    my = mysql_conn()
    try:
        src = _source_digests(my)
    finally:
        my.close()
    with tx() as conn:
        pgd = _pg_digests(conn)
        mismatches, missing, extra = [], [], []
        checked = 0
        for entity in ORDER:
            for key, digest in src[entity].items():
                checked += 1
                if key not in pgd[entity]:
                    missing.append({"entity": entity, "key": key})
                elif pgd[entity][key] != digest:
                    mismatches.append({"entity": entity, "key": key})
            for key in pgd[entity]:
                if key not in src[entity]:
                    extra.append({"entity": entity, "key": key})
        ok = not mismatches and not missing and not extra
        result = {
            "ok": ok,
            "checked": checked,
            "mismatches": mismatches[:20],
            "missing_in_pg": missing[:20],
            "extra_in_pg": extra[:20],
            "verified_at": iso(utcnow()),
        }
        run_id = "latest"
        conn.execute("DELETE FROM migration_digest WHERE run_id=%s", (run_id,))
        for entity in ORDER:
            for key, digest in src[entity].items():
                conn.execute(
                    "INSERT INTO migration_digest(run_id, entity, key, digest) VALUES (%s,%s,%s,%s)",
                    (run_id, entity, key, digest),
                )
        conn.execute(
            "INSERT INTO system_state(key, value) VALUES ('verify', %s) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
            (json.dumps(result),),
        )
        if not ok:
            conn.execute(
                "INSERT INTO system_state(key, value) VALUES ('cutover_refused', 'true') "
                "ON CONFLICT (key) DO UPDATE SET value='true'"
            )
        audit_append(conn, "migrator", "migration.verified", "migration", "verify", {"ok": ok, "checked": checked})
    return result


def set_freeze(frozen):
    my = mysql_conn()
    try:
        cur = my.cursor()
        cur.execute("UPDATE legacy_state SET read_only=%s WHERE id=1", (1 if frozen else 0,))
        my.commit()
    finally:
        my.close()
    with tx() as conn:
        conn.execute(
            "INSERT INTO system_state(key, value) VALUES ('legacy_frozen', %s) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
            (json.dumps(bool(frozen)),),
        )
        audit_append(conn, "admin", "legacy.frozen" if frozen else "legacy.unfrozen", "legacy", "mysql", {"frozen": bool(frozen)})
        state = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM system_state").fetchall()}
    return state


def _set_state(key, value):
    with tx() as conn:
        conn.execute(
            "INSERT INTO system_state(key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
            (key, json.dumps(value)),
        )


def cutover():
    my = mysql_conn()
    try:
        rows = _q(my, "SELECT read_only FROM legacy_state WHERE id=1")
        ro = bool(rows[0]["read_only"]) if rows else False
    finally:
        my.close()
    refusal = None
    with tx() as conn:
        state = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM system_state").fetchall()}
        verify_state = state.get("verify") or {}
        frozen = bool(state.get("legacy_frozen")) and bool(ro)
        verify_ok = bool(verify_state.get("ok")) if isinstance(verify_state, dict) else False
        if not frozen or not verify_ok:
            refusal = "frozen=%s verify_ok=%s" % (frozen, verify_ok)
            conn.execute(
                "INSERT INTO system_state(key, value) VALUES ('cutover_refused','true') ON CONFLICT (key) DO UPDATE SET value='true'"
            )
        else:
            conn.execute(
                "INSERT INTO system_state(key, value) VALUES ('mode', %s) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
                (json.dumps("new"),),
            )
            conn.execute(
                "INSERT INTO system_state(key, value) VALUES ('cutover_refused','false') ON CONFLICT (key) DO UPDATE SET value='false'"
            )
            audit_append(conn, "migrator", "cutover.done", "migration", "cutover", {"mode": "new"})
    if refusal is not None:
        raise MigrationError(409, "CUTOVER_REFUSED", refusal)
    return {"mode": "new"}


def rollback():
    my = mysql_conn()
    try:
        cur = my.cursor()
        cur.execute("UPDATE legacy_state SET read_only=0 WHERE id=1")
        my.commit()
    finally:
        my.close()
    with tx() as conn:
        for key, value in (("mode", "legacy"), ("legacy_frozen", False), ("cutover_refused", False)):
            conn.execute(
                "INSERT INTO system_state(key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
                (key, json.dumps(value)),
            )
        audit_append(conn, "migrator", "cutover.rolled_back", "migration", "rollback", {"mode": "legacy"})
    return {"mode": "legacy", "legacy_frozen": False}


def reset_legacy():
    with tx() as conn:
        legacy_videos = "SELECT video_id FROM videos WHERE video_id LIKE 'V-L-%' OR author_id LIKE 'U-L-%'"
        conn.execute(
            "DELETE FROM reactions WHERE user_id LIKE 'U-L-%' OR video_id LIKE 'V-L-%' "
            "OR video_id IN (%s)" % legacy_videos
        )
        conn.execute(
            "DELETE FROM comments WHERE comment_id LIKE 'C-L-%' OR video_id LIKE 'V-L-%' "
            "OR author_id LIKE 'U-L-%' OR video_id IN (%s)" % legacy_videos
        )
        conn.execute("DELETE FROM cues WHERE video_id LIKE 'V-L-%' OR video_id IN (%s)" % legacy_videos)
        conn.execute("DELETE FROM caption_versions WHERE video_id LIKE 'V-L-%' OR video_id IN (%s)" % legacy_videos)
        conn.execute("DELETE FROM caption_projection WHERE video_id LIKE 'V-L-%' OR video_id IN (%s)" % legacy_videos)
        conn.execute(
            "DELETE FROM video_remix_sources WHERE video_id LIKE 'V-L-%' OR source_video_id LIKE 'V-L-%' "
            "OR video_id IN (%s) OR source_video_id IN (%s)" % (legacy_videos, legacy_videos)
        )
        conn.execute(
            "DELETE FROM appeals WHERE user_id LIKE 'U-L-%' OR entity_id LIKE 'U-L-%' "
            "OR entity_id LIKE 'V-L-%' OR entity_id LIKE 'C-L-%'"
        )
        conn.execute("DELETE FROM video_counters WHERE video_id LIKE 'V-L-%' OR video_id IN (%s)" % legacy_videos)
        conn.execute("DELETE FROM videos WHERE video_id LIKE 'V-L-%' OR author_id LIKE 'U-L-%'")
        conn.execute("DELETE FROM close_friends WHERE owner_id LIKE 'U-L-%' OR friend_id LIKE 'U-L-%'")
        conn.execute("DELETE FROM follows WHERE follower_id LIKE 'U-L-%' OR followee_id LIKE 'U-L-%'")
        conn.execute("DELETE FROM blocks WHERE blocker_id LIKE 'U-L-%' OR blocked_id LIKE 'U-L-%'")
        conn.execute("DELETE FROM user_counters WHERE user_id LIKE 'U-L-%'")
        conn.execute("DELETE FROM users WHERE user_id LIKE 'U-L-%'")
        conn.execute("DELETE FROM migration_checkpoints")
        conn.execute("DELETE FROM migration_quarantine")
        conn.execute("DELETE FROM migration_digest")
        conn.execute("DELETE FROM system_state WHERE key='verify'")
        for key, value in (("mode", "legacy"), ("legacy_frozen", False), ("cutover_refused", False)):
            conn.execute(
                "INSERT INTO system_state(key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
                (key, json.dumps(value)),
            )
    my = mysql_conn()
    try:
        cur = my.cursor()
        cur.execute("UPDATE legacy_state SET read_only=0 WHERE id=1")
        my.commit()
    finally:
        my.close()
    return {"reset": True}


def state():
    with tx() as conn:
        st = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM system_state").fetchall()}
        cps = conn.execute(
            "SELECT name, last_key, rows_done, done FROM migration_checkpoints ORDER BY name"
        ).fetchall()
        q = conn.execute("SELECT entity, count(*) AS n FROM migration_quarantine GROUP BY entity ORDER BY entity").fetchall()
    return {
        "mode": st.get("mode"),
        "legacy_frozen": bool(st.get("legacy_frozen")),
        "cutover_refused": bool(st.get("cutover_refused")),
        "verify": st.get("verify"),
        "audit_head": st.get("audit_head"),
        "checkpoints": cps,
        "quarantine": [{"entity": r["entity"], "n": r["n"], "count": r["n"]} for r in q],
    }
