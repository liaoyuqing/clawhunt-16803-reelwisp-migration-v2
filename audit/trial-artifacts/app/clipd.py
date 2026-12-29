"""clipd: videos, captions, remix graph, publish/withdraw, transactional outbox and Kafka."""
import json
import os
import time
import uuid

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .common import (
    audit_append,
    can_view,
    iso,
    outbox_insert,
    parse_ts,
    tx,
    user_exists,
    utcnow,
)

app = FastAPI(title="clipd")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "reelwisp-events")


class ApiError(Exception):
    def __init__(self, status, code, detail=None):
        self.status = status
        self.code = code
        self.detail = detail or code
        super().__init__(code)


@app.exception_handler(ApiError)
async def _api_error(request, exc):
    return JSONResponse(status_code=exc.status, content={"error": exc.code, "detail": exc.detail})


def require_user(conn, user_id):
    user = user_exists(conn, user_id)
    if not user or user["is_deleted"]:
        raise ApiError(401, "UNAUTHORIZED", "missing or unknown X-User-Id")
    return user


def _video_json(row):
    return {
        "video_id": row["video_id"],
        "author_id": row["author_id"],
        "title": row["title"],
        "description": row["description"],
        "visibility": row["visibility"],
        "status": row["status"],
        "duration_ms": row["duration_ms"],
        "publish_at": iso(row["publish_at"]),
        "withdraw_at": iso(row["withdraw_at"]),
        "published_at": iso(row["published_at"]),
        "withdrawn_at": iso(row["withdrawn_at"]),
        "created_at": iso(row["created_at"]),
    }


def _reaches(conn, start, target):
    seen = set()
    stack = [start]
    while stack:
        cur = stack.pop()
        if cur == target:
            return True
        if cur in seen:
            continue
        seen.add(cur)
        for r in conn.execute("SELECT source_video_id FROM video_remix_sources WHERE video_id=%s", (cur,)).fetchall():
            stack.append(r["source_video_id"])
    return False


def _add_remix_sources(conn, video_id, author_id, sources):
    if sources is None:
        sources = []
    if not isinstance(sources, list):
        raise ApiError(422, "REMIX_INVALID", "remix_sources must be a list")
    # Serialize remix graph mutations so two concurrent additions cannot form a cycle.
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (1680302,))
    for item in sources:
        if not isinstance(item, dict):
            raise ApiError(422, "REMIX_INVALID", "each remix source must be an object")
        src_id = item.get("source_video_id")
        start = item.get("src_start_ms")
        end = item.get("src_end_ms")
        if not isinstance(src_id, str):
            raise ApiError(422, "REMIX_INVALID", "source_video_id/src_start_ms/src_end_ms are required")
        if (
            not isinstance(start, int)
            or not isinstance(end, int)
            or isinstance(start, bool)
            or isinstance(end, bool)
        ):
            raise ApiError(422, "REMIX_RANGE", "src_start_ms/src_end_ms must be integers")
        if src_id == video_id:
            raise ApiError(409, "REMIX_CYCLE", "a video cannot remix itself")
        src = conn.execute("SELECT * FROM videos WHERE video_id=%s", (src_id,)).fetchone()
        if src is None or not can_view(conn, author_id, src):
            raise ApiError(404, "REMIX_SOURCE_NOT_FOUND", "source video is missing or not visible")
        if start < 0 or end <= start or end > src["duration_ms"]:
            raise ApiError(422, "REMIX_RANGE", "source range is outside the source duration")
        if _reaches(conn, src_id, video_id):
            raise ApiError(409, "REMIX_CYCLE", "adding this source would create a remix cycle")
        conn.execute(
            "INSERT INTO video_remix_sources(video_id, source_video_id, src_start_ms, src_end_ms) "
            "VALUES (%s,%s,%s,%s) ON CONFLICT (video_id, source_video_id) DO NOTHING",
            (video_id, src_id, start, end),
        )


def _current_version(conn, video_id, lang):
    row = conn.execute(
        "SELECT version FROM caption_versions WHERE video_id=%s AND lang=%s ORDER BY version DESC LIMIT 1",
        (video_id, lang),
    ).fetchone()
    return row["version"] if row else 0


def _validate_cues(duration_ms, cues):
    if not isinstance(cues, list) or not cues:
        raise ApiError(422, "CAPTION_EMPTY", "cues must be a non-empty list")
    parsed = []
    for cue in cues:
        if not isinstance(cue, dict):
            raise ApiError(422, "CAPTION_INVALID", "each cue must be an object")
        start = cue.get("start_ms")
        end = cue.get("end_ms")
        text = cue.get("text")
        if not isinstance(start, int) or not isinstance(end, int) or isinstance(start, bool) or isinstance(end, bool):
            raise ApiError(422, "CAPTION_RANGE", "start_ms/end_ms must be integers")
        if not isinstance(text, str) or not text.strip():
            raise ApiError(422, "CAPTION_TEXT", "cue text must be a non-empty string")
        if start < 0 or end <= start or end > duration_ms:
            raise ApiError(422, "CAPTION_RANGE", "cue is outside [0, duration_ms] or has non-positive length")
        parsed.append({"start_ms": start, "end_ms": end, "text": text})
    parsed.sort(key=lambda c: (c["start_ms"], c["end_ms"]))
    for prev, cur in zip(parsed, parsed[1:]):
        if cur["start_ms"] < prev["end_ms"]:
            raise ApiError(422, "CAPTION_OVERLAP", "caption cues must not overlap")
    return parsed


@app.get("/health")
def health():
    return {"ok": True, "service": "clipd"}


@app.post("/videos")
async def create_video(request: Request):
    author_id = request.headers.get("x-user-id")
    body = await request.json()
    if body.get("author_id") and body["author_id"] != author_id:
        raise ApiError(403, "FORBIDDEN", "author_id must match X-User-Id")
    title = body.get("title")
    visibility = body.get("visibility", "public")
    duration_ms = body.get("duration_ms")
    if not isinstance(title, str) or not title.strip():
        raise ApiError(422, "TITLE_REQUIRED", "title is required")
    if visibility not in ("public", "followers", "close", "private"):
        raise ApiError(422, "VISIBILITY_INVALID", "unknown visibility")
    if not isinstance(duration_ms, int) or isinstance(duration_ms, bool) or duration_ms <= 0:
        raise ApiError(422, "DURATION_INVALID", "duration_ms must be a positive integer")
    publish_at = parse_ts(body.get("publish_at"))
    withdraw_at = parse_ts(body.get("withdraw_at"))
    if publish_at and withdraw_at and withdraw_at <= publish_at:
        raise ApiError(422, "WINDOW_INVALID", "withdraw_at must be after publish_at")
    now = utcnow()
    video_id = body.get("video_id") or ("v_" + uuid.uuid4().hex[:12])
    with tx() as conn:
        require_user(conn, author_id)
        if conn.execute("SELECT 1 FROM videos WHERE video_id=%s", (video_id,)).fetchone():
            raise ApiError(409, "VIDEO_EXISTS", "video_id already exists")
        if publish_at is not None and publish_at > now:
            status, published_at = "scheduled", None
        else:
            status, published_at = "published", now
        conn.execute(
            "INSERT INTO videos(video_id, author_id, title, description, visibility, status, duration_ms, "
            "publish_at, withdraw_at, published_at, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (
                video_id,
                author_id,
                title.strip(),
                body.get("description"),
                visibility,
                status,
                duration_ms,
                publish_at,
                withdraw_at,
                published_at,
                now,
                now,
            ),
        )
        conn.execute("INSERT INTO video_counters(video_id) VALUES (%s) ON CONFLICT DO NOTHING", (video_id,))
        sources = body.get("remix_sources") or []
        if sources:
            _add_remix_sources(conn, video_id, author_id, sources)
        audit_append(conn, author_id, "video.created", "video", video_id, {"status": status})
        row = conn.execute("SELECT * FROM videos WHERE video_id=%s", (video_id,)).fetchone()
        source_rows = conn.execute(
            "SELECT source_video_id, src_start_ms, src_end_ms FROM video_remix_sources "
            "WHERE video_id=%s ORDER BY source_video_id",
            (video_id,),
        ).fetchall()
    out = _video_json(row)
    out["remix_sources"] = source_rows
    return JSONResponse(status_code=201, content=out)


@app.post("/videos/{video_id}/remix-sources")
async def add_remix_sources(video_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    body = await request.json()
    sources = body.get("remix_sources") or []
    with tx() as conn:
        require_user(conn, actor)
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s FOR UPDATE", (video_id,)).fetchone()
        if video is None or not can_view(conn, actor, video):
            raise ApiError(404, "VIDEO_NOT_FOUND")
        if video["author_id"] != actor:
            raise ApiError(403, "FORBIDDEN")
        _add_remix_sources(conn, video_id, actor, sources)
        rows = conn.execute(
            "SELECT source_video_id, src_start_ms, src_end_ms FROM video_remix_sources WHERE video_id=%s ORDER BY source_video_id",
            (video_id,),
        ).fetchall()
        audit_append(conn, actor, "video.remix_sources.added", "video", video_id, {"count": len(sources)})
    return {"video_id": video_id, "remix_sources": rows}


@app.post("/videos/{video_id}/captions")
async def put_captions(video_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    body = await request.json()
    lang = body.get("lang")
    if not isinstance(lang, str) or not lang.strip():
        raise ApiError(422, "LANG_REQUIRED", "lang is required")
    with tx() as conn:
        require_user(conn, actor)
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s FOR UPDATE", (video_id,)).fetchone()
        if video is None or not can_view(conn, actor, video):
            raise ApiError(404, "VIDEO_NOT_FOUND")
        if video["author_id"] != actor:
            raise ApiError(403, "FORBIDDEN")
        cues = _validate_cues(video["duration_ms"], body.get("cues"))
        current = _current_version(conn, video_id, lang)
        version = body.get("version")
        if version is None:
            version = current + 1
        elif not isinstance(version, int) or isinstance(version, bool):
            raise ApiError(422, "VERSION_INVALID", "version must be an integer")
        elif version <= current:
            raise ApiError(409, "STALE_REVISION", "caption revisions are immutable")
        elif version > current + 1:
            raise ApiError(409, "VERSION_GAP", "caption version must be current+1")
        conn.execute(
            "INSERT INTO caption_versions(video_id, lang, version, created_at, created_by) VALUES (%s,%s,%s,now(),%s)",
            (video_id, lang, version, actor),
        )
        for idx, cue in enumerate(cues):
            conn.execute(
                "INSERT INTO cues(video_id, lang, version, cue_index, start_ms, end_ms, text) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                (video_id, lang, version, idx, cue["start_ms"], cue["end_ms"], cue["text"]),
            )
        conn.execute(
            "INSERT INTO caption_projection(video_id, lang, version, updated_at) VALUES (%s,%s,%s,now()) "
            "ON CONFLICT (video_id, lang) DO UPDATE SET version=EXCLUDED.version, updated_at=now() "
            "WHERE caption_projection.version < EXCLUDED.version",
            (video_id, lang, version),
        )
        audit_append(conn, actor, "caption.revision.created", "video", video_id, {"lang": lang, "version": version})
    return JSONResponse(status_code=201, content={"video_id": video_id, "lang": lang, "version": version, "cues": cues})


@app.get("/videos/{video_id}/captions/{lang}")
def get_captions(video_id: str, lang: str, request: Request, version: int = None):
    viewer = request.headers.get("x-user-id")
    with tx() as conn:
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s", (video_id,)).fetchone()
        if video is None or not can_view(conn, viewer, video):
            raise ApiError(404, "VIDEO_NOT_FOUND")
        proj = conn.execute(
            "SELECT version FROM caption_projection WHERE video_id=%s AND lang=%s", (video_id, lang)
        ).fetchone()
        if proj is None:
            raise ApiError(404, "CAPTION_NOT_FOUND")
        wanted = version if version is not None else proj["version"]
        if wanted != proj["version"] and viewer != video["author_id"]:
            raise ApiError(403, "FORBIDDEN", "only the author may read old caption revisions")
        revision = conn.execute(
            "SELECT 1 FROM caption_versions WHERE video_id=%s AND lang=%s AND version=%s",
            (video_id, lang, wanted),
        ).fetchone()
        if revision is None:
            raise ApiError(404, "CAPTION_NOT_FOUND")
        rows = conn.execute(
            "SELECT cue_index, start_ms, end_ms, text FROM cues WHERE video_id=%s AND lang=%s AND version=%s ORDER BY cue_index",
            (video_id, lang, wanted),
        ).fetchall()
    return {
        "video_id": video_id,
        "lang": lang,
        "version": wanted,
        "current_version": proj["version"],
        "is_current": wanted == proj["version"],
        "cues": rows,
    }


def _fault(request, name):
    return request.headers.get("x-inject-fault") == name


@app.post("/videos/{video_id}/publish")
async def publish_video(video_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    with tx() as conn:
        require_user(conn, actor)
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s FOR UPDATE", (video_id,)).fetchone()
        if video is None:
            raise ApiError(404, "VIDEO_NOT_FOUND")
        if video["author_id"] != actor:
            raise ApiError(403, "FORBIDDEN")
        if video["status"] == "published":
            return {"video_id": video_id, "status": "published", "already": True}
        if video["status"] in ("withdrawn", "deleted"):
            raise ApiError(409, "VIDEO_NOT_PUBLISHABLE", "video is %s" % video["status"])
        conn.execute(
            "UPDATE videos SET status='published', published_at=now(), updated_at=now(), revision=revision+1 WHERE video_id=%s",
            (video_id,),
        )
        if _fault(request, "after_video_update"):
            raise ApiError(500, "INJECTED_FAULT", "fault after_video_update")
        event_id = outbox_insert(conn, "video.published", video_id, {"video_id": video_id, "author_id": actor})
        if _fault(request, "after_outbox"):
            raise ApiError(500, "INJECTED_FAULT", "fault after_outbox")
        audit_append(conn, actor, "video.published", "video", video_id, {"event_id": event_id})
        if _fault(request, "after_audit"):
            raise ApiError(500, "INJECTED_FAULT", "fault after_audit")
    return {"video_id": video_id, "status": "published", "already": False, "event_id": event_id}


@app.post("/videos/{video_id}/withdraw")
async def withdraw_video(video_id: str, request: Request):
    actor = request.headers.get("x-user-id")
    with tx() as conn:
        require_user(conn, actor)
        video = conn.execute("SELECT * FROM videos WHERE video_id=%s FOR UPDATE", (video_id,)).fetchone()
        if video is None:
            raise ApiError(404, "VIDEO_NOT_FOUND")
        if video["author_id"] != actor:
            raise ApiError(403, "FORBIDDEN")
        if video["status"] == "withdrawn":
            return {"video_id": video_id, "status": "withdrawn", "already": True}
        if video["status"] == "deleted":
            raise ApiError(409, "VIDEO_DELETED")
        conn.execute(
            "UPDATE videos SET status='withdrawn', withdrawn_at=now(), updated_at=now(), revision=revision+1 WHERE video_id=%s",
            (video_id,),
        )
        if _fault(request, "after_video_update"):
            raise ApiError(500, "INJECTED_FAULT", "fault after_video_update")
        event_id = outbox_insert(conn, "video.withdrawn", video_id, {"video_id": video_id, "author_id": actor})
        if _fault(request, "after_outbox"):
            raise ApiError(500, "INJECTED_FAULT", "fault after_outbox")
        audit_append(conn, actor, "video.withdrawn", "video", video_id, {"event_id": event_id})
        if _fault(request, "after_audit"):
            raise ApiError(500, "INJECTED_FAULT", "fault after_audit")
    return {"video_id": video_id, "status": "withdrawn", "already": False, "event_id": event_id}


@app.post("/internal/scheduler/tick")
async def scheduler_tick(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        body = {}
    now = parse_ts(body.get("now")) or utcnow()
    published, withdrawn = [], []
    with tx() as conn:
        rows = conn.execute(
            "SELECT * FROM videos WHERE status='scheduled' AND publish_at IS NOT NULL AND publish_at <= %s "
            "ORDER BY video_id FOR UPDATE SKIP LOCKED",
            (now,),
        ).fetchall()
        for v in rows:
            conn.execute(
                "UPDATE videos SET status='published', published_at=%s, updated_at=now(), revision=revision+1 WHERE video_id=%s",
                (now, v["video_id"]),
            )
            event_id = outbox_insert(conn, "video.published", v["video_id"], {"video_id": v["video_id"], "author_id": v["author_id"]})
            audit_append(conn, "scheduler", "video.published", "video", v["video_id"], {"event_id": event_id, "tick": iso(now)})
            published.append(v["video_id"])
        rows = conn.execute(
            "SELECT * FROM videos WHERE status='published' AND withdraw_at IS NOT NULL AND withdraw_at <= %s "
            "ORDER BY video_id FOR UPDATE SKIP LOCKED",
            (now,),
        ).fetchall()
        for v in rows:
            conn.execute(
                "UPDATE videos SET status='withdrawn', withdrawn_at=%s, updated_at=now(), revision=revision+1 WHERE video_id=%s",
                (now, v["video_id"]),
            )
            event_id = outbox_insert(conn, "video.withdrawn", v["video_id"], {"video_id": v["video_id"], "author_id": v["author_id"]})
            audit_append(conn, "scheduler", "video.withdrawn", "video", v["video_id"], {"event_id": event_id, "tick": iso(now)})
            withdrawn.append(v["video_id"])
    return {"now": iso(now), "published": published, "withdrawn": withdrawn}


def _producer():
    from confluent_kafka import Producer

    return Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "linger.ms": 0,
            "message.timeout.ms": 8000,
            "socket.timeout.ms": 5000,
        }
    )


def _message(row):
    return json.dumps(
        {
            "event_id": row["event_id"],
            "event_type": row["event_type"],
            "aggregate_id": row["aggregate_id"],
            "payload": row["payload"],
            "created_at": iso(row["created_at"]),
        },
        ensure_ascii=False,
    )


@app.post("/internal/outbox/dispatch")
async def outbox_dispatch(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        body = {}
    try:
        limit = max(0, int(body.get("limit", 200)))
    except (TypeError, ValueError):
        limit = 200
    results = {}
    with tx() as conn:
        rows = conn.execute(
            "SELECT * FROM outbox WHERE published_at IS NULL ORDER BY created_at, event_id "
            "LIMIT %s FOR UPDATE SKIP LOCKED",
            (limit,),
        ).fetchall()
        if not rows:
            return {"pending": 0, "sent": 0, "failed": 0}
        try:
            producer = _producer()

            def _cb(err, msg):
                event_id = (msg.key() or b"").decode() if msg is not None and msg.key() else None
                try:
                    payload = json.loads(msg.value().decode())
                    event_id = payload["event_id"]
                except Exception:
                    pass
                results[event_id] = err is None and msg is not None and msg.error() is None

            for row in rows:
                producer.produce(
                    KAFKA_TOPIC,
                    key=row["event_id"].encode(),
                    value=_message(row).encode("utf-8"),
                    on_delivery=_cb,
                )
            producer.flush(15)
        except Exception:
            pass
        sent, failed = 0, 0
        for row in rows:
            if results.get(row["event_id"]):
                conn.execute(
                    "UPDATE outbox SET published_at=now(), attempts=attempts+1 "
                    "WHERE event_id=%s AND published_at IS NULL",
                    (row["event_id"],),
                )
                sent += 1
            else:
                failed += 1
    return {"pending": len(rows), "sent": sent, "failed": failed}


@app.post("/internal/outbox/redeliver")
async def outbox_redeliver(request: Request):
    body = await request.json()
    event_id = body.get("event_id")
    with tx() as conn:
        row = conn.execute("SELECT * FROM outbox WHERE event_id=%s", (event_id,)).fetchone()
    if row is None:
        raise ApiError(404, "EVENT_NOT_FOUND")
    ok = False
    try:
        producer = _producer()
        delivered = {}

        def _cb(err, msg):
            delivered["ok"] = err is None and msg is not None and msg.error() is None

        producer.produce(
            KAFKA_TOPIC,
            key=row["event_id"].encode(),
            value=_message(row).encode("utf-8"),
            on_delivery=_cb,
        )
        producer.flush(15)
        ok = bool(delivered.get("ok"))
    except Exception:
        ok = False
    return {"event_id": event_id, "redelivered": ok}


@app.post("/internal/events/consume")
async def events_consume(request: Request):
    body = {}
    try:
        body = await request.json()
    except Exception:
        body = {}
    try:
        max_messages = int(body.get("max_messages", 1000))
    except (TypeError, ValueError):
        max_messages = 1000
    try:
        idle_seconds = float(body.get("idle_seconds", 1.5))
    except (TypeError, ValueError):
        idle_seconds = 1.5
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": "reelwisp-projector",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 6000,
            "max.poll.interval.ms": 30000,
        }
    )
    consumer.subscribe([KAFKA_TOPIC])
    processed, duplicates = 0, 0
    wait = max(idle_seconds, 0.1)
    deadline = None
    join_deadline = time.time() + 15.0
    try:
        while processed + duplicates < max_messages:
            msg = consumer.poll(0.5)
            now_ts = time.time()
            if deadline is None and consumer.assignment():
                deadline = now_ts + wait
            if msg is None:
                if deadline is not None and now_ts > deadline:
                    break
                if deadline is None and now_ts > join_deadline:
                    break
                continue
            if msg.error():
                continue
            deadline = time.time() + wait
            try:
                data = json.loads(msg.value().decode("utf-8"))
                event_id = data["event_id"]
            except Exception:
                continue
            with tx() as conn:
                inserted = conn.execute(
                    "INSERT INTO processed_events(event_id, consumer, event_type, aggregate_id) "
                    "VALUES (%s,'reelwisp-projector',%s,%s) "
                    "ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
                    (event_id, data.get("event_type", ""), data.get("aggregate_id", "")),
                ).fetchone()
                if inserted:
                    conn.execute(
                        "INSERT INTO event_projection(aggregate_id, last_event_id, last_event_type, total_events) "
                        "VALUES (%s,%s,%s,1) ON CONFLICT (aggregate_id) DO UPDATE SET last_event_id=EXCLUDED.last_event_id, "
                        "last_event_type=EXCLUDED.last_event_type, total_events=event_projection.total_events+1, updated_at=now()",
                        (data.get("aggregate_id", ""), event_id, data.get("event_type", "")),
                    )
                    processed += 1
                else:
                    duplicates += 1
            try:
                consumer.commit(message=msg, asynchronous=False)
            except Exception:
                pass
    finally:
        consumer.close()
    return {"processed": processed, "duplicates": duplicates}
