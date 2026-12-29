"""Single-point semantic mutations of the ReelWisp reference solution.

Each mutant replaces exactly one unique code fragment in one module. MUTANTS are
used by gates/mutate; SKELETON_IDS produce the deliberately defective starter
tree shipped in harbor/reelwisp/environment/app.
"""

MUTANTS = [
    {"id": "M01", "group": "G01", "file": "clipd.py", "desc": "remove caption cue overlap check",
     "old": '''    parsed.sort(key=lambda c: (c["start_ms"], c["end_ms"]))
    for prev, cur in zip(parsed, parsed[1:]):
        if cur["start_ms"] < prev["end_ms"]:
            raise ApiError(422, "CAPTION_OVERLAP", "caption cues must not overlap")
    return parsed''',
     "new": '''    parsed.sort(key=lambda c: (c["start_ms"], c["end_ms"]))
    return parsed'''},
    {"id": "M02", "group": "G01", "file": "clipd.py", "desc": "drop cue end<=duration bound",
     "old": '''        if start < 0 or end <= start or end > duration_ms:
            raise ApiError(422, "CAPTION_RANGE", "cue is outside [0, duration_ms] or has non-positive length")''',
     "new": '''        if start < 0 or end <= start:
            raise ApiError(422, "CAPTION_RANGE", "cue is outside [0, duration_ms] or has non-positive length")'''},
    {"id": "M03", "group": "G01", "file": "clipd.py", "desc": "allow blank cue text",
     "old": '''        if not isinstance(text, str) or not text.strip():
            raise ApiError(422, "CAPTION_TEXT", "cue text must be a non-empty string")''',
     "new": '''        if not isinstance(text, str):
            raise ApiError(422, "CAPTION_TEXT", "cue text must be a non-empty string")'''},
    {"id": "M04", "group": "G02", "file": "clipd.py", "desc": "allow stale caption revision",
     "old": '''        elif version <= current:
            raise ApiError(409, "STALE_REVISION", "caption revisions are immutable; version must increase")
        elif version > current + 1:
            raise ApiError(409, "VERSION_GAP", "caption version must be current+1")''',
     "new": '''        elif version > current + 1:
            raise ApiError(409, "VERSION_GAP", "caption version must be current+1")'''},
    {"id": "M05", "group": "G03", "file": "clipd.py", "desc": "remove remix cycle check",
     "old": '''        if src_id == video_id or _reaches(conn, src_id, video_id):
            raise ApiError(409, "REMIX_CYCLE", "remix edge would create a cycle")''',
     "new": '''        pass'''},
    {"id": "M06", "group": "G03", "file": "clipd.py", "desc": "drop remix end bound",
     "old": '''        if start < 0 or end <= start or end > src["duration_ms"]:
            raise ApiError(422, "REMIX_RANGE", "source range is outside the source duration")''',
     "new": '''        if start < 0 or end <= start:
            raise ApiError(422, "REMIX_RANGE", "source range is outside the source duration")'''},
    {"id": "M07", "group": "G03", "file": "clipd.py", "desc": "skip remix source visibility",
     "old": '''        if src is None or not can_view(conn, author_id, src):
            raise ApiError(404, "REMIX_SOURCE_NOT_FOUND", "source video is missing or not visible")''',
     "new": '''        if src is None:
            raise ApiError(404, "REMIX_SOURCE_NOT_FOUND", "source video is missing or not visible")'''},
    {"id": "M08", "group": "G03", "file": "clipd.py", "desc": "reverse cycle reachability direction",
     "old": '''        if src_id == video_id or _reaches(conn, src_id, video_id):
            raise ApiError(409, "REMIX_CYCLE", "remix edge would create a cycle")''',
     "new": '''        if src_id == video_id or _reaches(conn, video_id, src_id):
            raise ApiError(409, "REMIX_CYCLE", "remix edge would create a cycle")'''},
    {"id": "M09", "group": "G04", "file": "common.py", "desc": "ignore blocks in visibility",
     "old": '''        blocked = conn.execute(
            "SELECT 1 FROM blocks WHERE (blocker_id=%s AND blocked_id=%s) "
            "OR (blocker_id=%s AND blocked_id=%s)",
            (viewer_id, author["user_id"], author["user_id"], viewer_id),
        ).fetchone()
        if blocked:
            return False''',
     "new": '''        pass'''},
    {"id": "M10", "group": "G04", "file": "common.py", "desc": "ignore close-friend list",
     "old": '''        if video["visibility"] == "close":
            row = conn.execute(
                "SELECT 1 FROM close_friends WHERE owner_id=%s AND friend_id=%s",
                (author["user_id"], viewer_id),
            ).fetchone()
            if not row:
                return False''',
     "new": '''        pass'''},
    {"id": "M11", "group": "G04", "file": "common.py", "desc": "logged-in viewer sees private videos",
     "old": '''        if video["visibility"] == "private":
            return False''',
     "new": '''        if video["visibility"] == "private" and viewer_id is None:
            return False'''},
    {"id": "M12", "group": "G05", "file": "threadd.py", "desc": "duplicate like increments counter",
     "old": '''        if inserted:
            conn.execute(
                "UPDATE video_counters SET %s = %s + 1 WHERE video_id=%%s" % (column, column), (video_id,)
            )''',
     "new": '''        conn.execute(
            "UPDATE video_counters SET %s = %s + 1 WHERE video_id=%%s" % (column, column), (video_id,)
        )'''},
    {"id": "M13", "group": "G05", "file": "threadd.py", "desc": "save increments the like counter",
     "old": '''        column = "like_count" if kind == "like" else "save_count"
        if inserted:
            conn.execute(''',
     "new": '''        column = "like_count"
        if inserted:
            conn.execute('''},
    {"id": "M14", "group": "G05", "file": "threadd.py", "desc": "duplicate unlike decrements counter",
     "old": '''        if removed:
            conn.execute(
                "UPDATE video_counters SET %s = GREATEST(%s - 1, 0) WHERE video_id=%%s" % (column, column), (video_id,)
            )''',
     "new": '''        conn.execute(
            "UPDATE video_counters SET %s = GREATEST(%s - 1, 0) WHERE video_id=%%s" % (column, column), (video_id,)
        )'''},
    {"id": "M15", "group": "G05", "file": "threadd.py", "desc": "duplicate follow increments counters",
     "old": '''        if inserted:
            conn.execute("UPDATE user_counters SET following_count=following_count+1 WHERE user_id=%s", (actor,))
            conn.execute("UPDATE user_counters SET follower_count=follower_count+1 WHERE user_id=%s", (user_id,))''',
     "new": '''        conn.execute("UPDATE user_counters SET following_count=following_count+1 WHERE user_id=%s", (actor,))
        conn.execute("UPDATE user_counters SET follower_count=follower_count+1 WHERE user_id=%s", (user_id,))'''},
    {"id": "M16", "group": "G05", "file": "threadd.py", "desc": "reconcile leaves save_count untouched",
     "old": '''            "COALESCE((SELECT count(*) FROM reactions r WHERE r.video_id=v.video_id AND r.kind='save'),0) AS save_count, "''',
     "new": '''            "0 AS save_count, "'''},
    {"id": "M17", "group": "G06", "file": "threadd.py", "desc": "comment delete becomes hard delete",
     "old": '''        conn.execute("UPDATE comments SET body=NULL, deleted_at=now() WHERE comment_id=%s", (comment_id,))''',
     "new": '''        conn.execute("DELETE FROM comments WHERE comment_id=%s", (comment_id,))'''},
    {"id": "M18", "group": "G06", "file": "threadd.py", "desc": "keyset cursor uses >= (duplicates)",
     "old": '''            visible = [r for r in visible if (r["created_at"], r["comment_id"]) > (cts, cid)]''',
     "new": '''            visible = [r for r in visible if (r["created_at"], r["comment_id"]) >= (cts, cid)]'''},
    {"id": "M19", "group": "G07", "file": "clipd.py", "desc": "scheduler republishes published videos",
     "old": '''            "SELECT * FROM videos WHERE status='scheduled' AND publish_at IS NOT NULL AND publish_at <= %s "''',
     "new": '''            "SELECT * FROM videos WHERE status IN ('scheduled','published') AND publish_at IS NOT NULL AND publish_at <= %s "'''},
    {"id": "M20", "group": "G07", "file": "clipd.py", "desc": "scheduler re-withdraws withdrawn videos",
     "old": '''            "SELECT * FROM videos WHERE status='published' AND withdraw_at IS NOT NULL AND withdraw_at <= %s "''',
     "new": '''            "SELECT * FROM videos WHERE status IN ('published','withdrawn') AND withdraw_at IS NOT NULL AND withdraw_at <= %s "'''},
    {"id": "M21", "group": "G09", "file": "clipd.py", "desc": "publish commits before outbox insert",
     "old": '''            "UPDATE videos SET status='published', published_at=now(), updated_at=now(), revision=revision+1 WHERE video_id=%s",
            (video_id,),
        )
        if _fault(request, "after_video_update"):''',
     "new": '''            "UPDATE videos SET status='published', published_at=now(), updated_at=now(), revision=revision+1 WHERE video_id=%s",
            (video_id,),
        )
        conn.commit()
        if _fault(request, "after_video_update"):'''},
    {"id": "M22", "group": "G08", "file": "clipd.py", "desc": "consumer upserts instead of deduplicating",
     "old": '''                    "INSERT INTO processed_events(event_id, consumer, event_type, aggregate_id) VALUES (%s,'projector',%s,%s) "
                    "ON CONFLICT (event_id) DO NOTHING RETURNING event_id",''',
     "new": '''                    "INSERT INTO processed_events(event_id, consumer, event_type, aggregate_id) VALUES (%s,'projector',%s,%s) "
                    "ON CONFLICT (event_id) DO UPDATE SET processed_at=now() RETURNING event_id",'''},
    {"id": "M23", "group": "G08", "file": "clipd.py", "desc": "redelivery mints a new event id",
     "old": '''        producer.produce(KAFKA_TOPIC, key=row["event_id"].encode(), value=_message(row).encode("utf-8"))''',
     "new": '''        producer.produce(KAFKA_TOPIC, key=row["event_id"].encode(), value=_message(row).replace(row["event_id"], row["event_id"] + "-dup").encode("utf-8"))'''},
    {"id": "M24", "group": "G08", "file": "clipd.py", "desc": "dispatcher never marks outbox published",
     "old": '''                conn.execute(
                    "UPDATE outbox SET published_at=now(), attempts=attempts+1 WHERE event_id=%s", (row["event_id"],)
                )''',
     "new": '''                conn.execute("UPDATE outbox SET attempts=attempts+1 WHERE event_id=%s", (row["event_id"],))'''},
    {"id": "M25", "group": "G12", "file": "common.py", "desc": "audit hash ignores previous hash",
     "old": '''    entry_hash = sha256_hex(prev + "|" + canonical(body))''',
     "new": '''    entry_hash = sha256_hex(canonical(body))'''},
    {"id": "M26", "group": "G12", "file": "feedd.py", "desc": "export leaks every user's comments",
     "old": '''            "SELECT comment_id, video_id, parent_id, CASE WHEN deleted_at IS NULL THEN body ELSE NULL END AS body, "
            "created_at, deleted_at FROM comments WHERE author_id=%s ORDER BY created_at", (user_id,)''',
     "new": '''            "SELECT comment_id, video_id, parent_id, CASE WHEN deleted_at IS NULL THEN body ELSE NULL END AS body, "
            "created_at, deleted_at FROM comments ORDER BY created_at"'''},
    {"id": "M27", "group": "G12", "file": "feedd.py", "desc": "delete keeps display_name",
     "old": '''            "UPDATE users SET is_deleted=true, handle=%s, display_name=NULL, bio=NULL, deleted_at=now(), updated_at=now() "
            "WHERE user_id=%s",''',
     "new": '''            "UPDATE users SET is_deleted=true, handle=%s, deleted_at=now(), updated_at=now() "
            "WHERE user_id=%s",'''},
    {"id": "M28", "group": "G12", "file": "feedd.py", "desc": "delete keeps comment bodies",
     "old": '''        conn.execute("UPDATE comments SET body=NULL, deleted_at=now() WHERE author_id=%s AND deleted_at IS NULL", (user_id,))''',
     "new": '''        conn.execute("UPDATE comments SET deleted_at=now() WHERE author_id=%s AND deleted_at IS NULL", (user_id,))'''},
    {"id": "M29", "group": "G10", "file": "migrator.py", "desc": "backfill never persists checkpoint",
     "old": '''                    conn.execute(
                        "UPDATE migration_checkpoints SET last_key=%s, rows_done=%s, done=%s, updated_at=now() WHERE name=%s",
                        (last_key, cp["rows_done"], complete, entity),
                    )''',
     "new": '''                    pass'''},
    {"id": "M30", "group": "G11", "file": "migrator.py", "desc": "verify ignores digest mismatch",
     "old": '''        ok = not mismatches and not missing and not extra''',
     "new": '''        ok = not missing'''},
    {"id": "M31", "group": "G11", "file": "migrator.py", "desc": "cutover ignores verify result",
     "old": '''        if not frozen or not verify_state.get("ok"):''',
     "new": '''        if not frozen:'''},
    {"id": "M32", "group": "G11", "file": "migrator.py", "desc": "rollback leaves legacy simply MySQL read-only",
     "old": '''        cur.execute("UPDATE legacy_state SET read_only=0 WHERE id=1")
        my.commit()
    finally:
        my.close()
    with tx() as conn:
        for key, value in (("mode", "legacy"), ("legacy_frozen", False), ("cutover_refused", False)):''',
     "new": '''        cur.execute("UPDATE legacy_state SET read_only=1 WHERE id=1")
        my.commit()
    finally:
        my.close()
    with tx() as conn:
        for key, value in (("mode", "legacy"), ("legacy_frozen", False), ("cutover_refused", False)):'''},
]

SKELETON_IDS = ["M01", "M02", "M04", "M05", "M06", "M09", "M10", "M11", "M12", "M15", "M17", "M18", "M19", "M21", "M22", "M25", "M26", "M27", "M28", "M29", "M30", "M31", "M32"]

BY_ID = {m["id"]: m for m in MUTANTS}
assert len(MUTANTS) == 32 and len(BY_ID) == 32
