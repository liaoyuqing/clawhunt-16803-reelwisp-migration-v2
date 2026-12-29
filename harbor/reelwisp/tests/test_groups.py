"""ReelWisp black-box grading suite: 12 acceptance groups (G01..G12).

Each test function is one group. A group passes only when every assertion holds.
Tests talk HTTP to clipd/threadd/feedd/legacy and read PostgreSQL/MySQL for
cross-checks (tamper, outbox, migration digests).
"""
import concurrent.futures
import datetime
import json
import os
import uuid

import psycopg
import pymysql
import requests
from psycopg.rows import dict_row

CLIPD = os.environ.get("CLIPD_URL", "http://127.0.0.1:18081")
THREADD = os.environ.get("THREADD_URL", "http://127.0.0.1:18082")
FEEDD = os.environ.get("FEEDD_URL", "http://127.0.0.1:18083")
LEGACY = os.environ.get("LEGACY_URL", "http://127.0.0.1:18084")
EXPECTED = os.environ.get("TEST_EXPECTED", os.path.join(os.path.dirname(os.path.abspath(__file__)), "expected.json"))
URLS = {"clipd": CLIPD, "threadd": THREADD, "feedd": FEEDD, "legacy": LEGACY}


def iso(dt):
    return dt.astimezone(datetime.timezone.utc).isoformat()


def call(method, svc, path, body=None, user=None, headers=None, params=None, timeout=40):
    h = {"Content-Type": "application/json"}
    if user:
        h["X-User-Id"] = user
    if headers:
        h.update(headers)
    return requests.request(method, URLS[svc] + path, json=body, headers=h, params=params, timeout=timeout)


def get(svc, path, user=None, params=None, headers=None):
    return call("GET", svc, path, user=user, params=params, headers=headers)


def post(svc, path, body=None, user=None, headers=None):
    return call("POST", svc, path, body=body if body is not None else {}, user=user, headers=headers)


def delete(svc, path, user=None, body=None):
    return call("DELETE", svc, path, body=body, user=user)


def pg():
    return psycopg.connect(
        host=os.environ.get("PG_HOST", "127.0.0.1"),
        port=int(os.environ.get("PG_PORT", "15432")),
        dbname=os.environ.get("PG_DB", "reelwisp"),
        user=os.environ.get("PG_USER", "reelwisp"),
        password=os.environ.get("PG_PASSWORD", "reelwisp_pw"),
        row_factory=dict_row,
        connect_timeout=10,
    )


def my():
    return pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "127.0.0.1"),
        port=int(os.environ.get("MYSQL_PORT", "13306")),
        user=os.environ.get("MYSQL_USER", "root"),
        password=os.environ.get("MYSQL_PASSWORD", "reelwisp_legacy_pw"),
        database=os.environ.get("MYSQL_DB", "reelwisp_legacy"),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
        connect_timeout=10,
    )


def q1(sql, args=()):
    conn = pg()
    try:
        if args:
            return conn.execute(sql, args).fetchone()
        return conn.execute(sql).fetchone()
    finally:
        conn.close()


def new_user(prefix="u"):
    uid = "%s-%s" % (prefix, uuid.uuid4().hex[:10])
    r = post("threadd", "/users", {"user_id": uid, "handle": uid, "display_name": "Synthetic " + uid})
    assert r.status_code == 201, r.text
    return uid


def new_video(user, **kw):
    body = {"title": "synthetic clip", "visibility": "public", "duration_ms": 5000}
    body.update(kw)
    r = post("clipd", "/videos", body, user)
    assert r.status_code == 201, r.text
    return r.json()["video_id"]


def parallel(fn, items, workers=20):
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(fn, items))


def feed_ids(viewer=None, limit=100):
    ids, cursor, cursors = [], None, set()
    for _ in range(80):
        params = {"limit": limit}
        if cursor:
            params["cursor"] = cursor
        r = get("feedd", "/feed", user=viewer, params=params)
        assert r.status_code == 200, r.text
        data = r.json()
        ids.extend(item["video_id"] for item in data["items"])
        if not data.get("has_more"):
            break
        assert data.get("next_cursor") and data["next_cursor"] not in cursors, "feed cursor repeated"
        cursors.add(data["next_cursor"])
        cursor = data["next_cursor"]
    return ids


def expected():
    with open(EXPECTED, "r", encoding="utf-8") as fh:
        return json.load(fh)


# ---------------------------------------------------------------- G01
def test_g01_caption_cue_boundaries_overlap_unicode():
    u = new_user("g01")
    v = new_video(u, duration_ms=4000)
    cues = [
        {"start_ms": 0, "end_ms": 1000, "text": "开场 🎬 中文字幕"},
        {"start_ms": 1000, "end_ms": 2500, "text": "مرحبا — تشغيل"},
        {"start_ms": 2500, "end_ms": 4000, "text": "Zażółć gęślą jaźń ✅"},
    ]
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "en", "cues": cues}, u)
    assert r.status_code == 201, r.text
    overlap = [{"start_ms": 0, "end_ms": 1000, "text": "a"}, {"start_ms": 999, "end_ms": 2000, "text": "b"}]
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "fr", "cues": overlap}, u)
    assert r.status_code == 422 and r.json()["error"] == "CAPTION_OVERLAP", r.text
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "de", "cues": [{"start_ms": 0, "end_ms": 4001, "text": "too long"}]}, u)
    assert r.status_code == 422 and r.json()["error"] == "CAPTION_RANGE", r.text
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "de", "cues": [{"start_ms": 500, "end_ms": 500, "text": "zero"}]}, u)
    assert r.status_code == 422 and r.json()["error"] == "CAPTION_RANGE", r.text
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "de", "cues": [{"start_ms": -1, "end_ms": 10, "text": "neg"}]}, u)
    assert r.status_code == 422, r.text
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "de", "cues": [{"start_ms": 0, "end_ms": 10, "text": "   "}]}, u)
    assert r.status_code == 422 and r.json()["error"] == "CAPTION_TEXT", r.text
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "de", "cues": []}, u)
    assert r.status_code == 422 and r.json()["error"] == "CAPTION_EMPTY", r.text
    touching = [{"start_ms": 0, "end_ms": 1000, "text": "ok"}, {"start_ms": 1000, "end_ms": 4000, "text": "边界"}]
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "fr", "cues": touching}, u)
    assert r.status_code == 201, r.text
    r = get("clipd", "/videos/%s/captions/en" % v)
    assert r.status_code == 200, r.text
    data = r.json()
    assert data["version"] == 1 and [c["text"] for c in data["cues"]] == [c["text"] for c in cues]
    assert data["cues"][0]["start_ms"] == 0 and data["cues"][-1]["end_ms"] == 4000


# ---------------------------------------------------------------- G02
def test_g02_caption_revisions_immutable_and_projection():
    u = new_user("g02")
    other = new_user("g02o")
    v = new_video(u, duration_ms=6000)
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "en", "version": 1, "cues": [{"start_ms": 0, "end_ms": 1000, "text": "v1 first"}]}, u)
    assert r.status_code == 201, r.text
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "en", "version": 1, "cues": [{"start_ms": 0, "end_ms": 1000, "text": "rewrite v1"}]}, u)
    assert r.status_code == 409 and r.json()["error"] == "STALE_REVISION", r.text
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "en", "version": 5, "cues": [{"start_ms": 0, "end_ms": 1000, "text": "gap"}]}, u)
    assert r.status_code == 409 and r.json()["error"] == "VERSION_GAP", r.text
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "en", "version": 2, "cues": [{"start_ms": 0, "end_ms": 1200, "text": "v2 second"}]}, u)
    assert r.status_code == 201, r.text
    r = get("clipd", "/videos/%s/captions/en" % v)
    assert r.status_code == 200 and r.json()["version"] == 2, r.text
    assert r.json()["cues"][0]["text"] == "v2 second"
    r = get("clipd", "/videos/%s/captions/en" % v, user=u, params={"version": 1})
    assert r.status_code == 200 and r.json()["version"] == 1, r.text
    assert r.json()["cues"][0]["text"] == "v1 first"
    r = get("clipd", "/videos/%s/captions/en" % v, user=other, params={"version": 1})
    assert r.status_code == 403, r.text
    r = post("clipd", "/videos/%s/captions" % v, {"lang": "en", "version": 1, "cues": [{"start_ms": 0, "end_ms": 1000, "text": "stale overwrite"}]}, u)
    assert r.status_code == 409 and r.json()["error"] == "STALE_REVISION", r.text
    proj = q1("SELECT version FROM caption_projection WHERE video_id=%s AND lang='en'", (v,))
    assert proj["version"] == 2
    old = q1("SELECT text FROM cues WHERE video_id=%s AND lang='en' AND version=1", (v,))
    assert old["text"] == "v1 first"


# ---------------------------------------------------------------- G03
def test_g03_remix_bounds_multisource_and_cycles():
    u = new_user("g03")
    a = new_video(u, duration_ms=5000, title="A")
    b = new_video(u, duration_ms=3000, title="B", remix_sources=[{"source_video_id": a, "src_start_ms": 0, "src_end_ms": 2000}])
    c = new_video(
        u, duration_ms=2000, title="C",
        remix_sources=[{"source_video_id": b, "src_start_ms": 0, "src_end_ms": 1000},
                       {"source_video_id": a, "src_start_ms": 2000, "src_end_ms": 5000}],
    )
    r = post("clipd", "/videos", {"title": "bad", "visibility": "public", "duration_ms": 2000,
                                  "remix_sources": [{"source_video_id": a, "src_start_ms": 4000, "src_end_ms": 5001}]}, u)
    assert r.status_code == 422 and r.json()["error"] == "REMIX_RANGE", r.text
    r = post("clipd", "/videos", {"title": "bad", "visibility": "public", "duration_ms": 2000,
                                  "remix_sources": [{"source_video_id": a, "src_start_ms": 1000, "src_end_ms": 1000}]}, u)
    assert r.status_code == 422 and r.json()["error"] == "REMIX_RANGE", r.text
    r = post("clipd", "/videos/%s/remix-sources" % a, {"remix_sources": [{"source_video_id": c, "src_start_ms": 0, "src_end_ms": 500}]}, u)
    assert r.status_code == 409 and r.json()["error"] == "REMIX_CYCLE", r.text
    r = post("clipd", "/videos/%s/remix-sources" % a, {"remix_sources": [{"source_video_id": a, "src_start_ms": 0, "src_end_ms": 500}]}, u)
    assert r.status_code == 409 and r.json()["error"] == "REMIX_CYCLE", r.text
    other = new_user("g03b")
    priv = new_video(other, visibility="private", duration_ms=3000)
    r = post("clipd", "/videos", {"title": "leak", "visibility": "public", "duration_ms": 2000,
                                  "remix_sources": [{"source_video_id": priv, "src_start_ms": 0, "src_end_ms": 1000}]}, u)
    assert r.status_code == 404 and r.json()["error"] == "REMIX_SOURCE_NOT_FOUND", r.text
    r = get("feedd", "/videos/%s" % b)
    assert r.status_code == 200 and len(r.json()["remix_sources"]) == 1, r.text
    r = get("feedd", "/videos/%s" % a, user=u)
    child_ids = {x["video_id"] for x in r.json()["remixes"]}
    assert {b, c} <= child_ids, r.text


# ---------------------------------------------------------------- G04
def test_g04_visibility_blocks_detail_feed_comments_remix():
    owner = new_user("g04o")
    follower = new_user("g04f")
    closef = new_user("g04c")
    stranger = new_user("g04s")
    blk = new_user("g04b")
    blker = new_user("g04k")
    assert post("threadd", "/users/%s/follow" % owner, {}, follower).status_code == 200
    assert post("threadd", "/users/%s/close-friends" % owner, {"friend_id": closef}, owner).status_code == 200
    assert post("threadd", "/users/%s/blocks" % owner, {"blocked_id": blk}, owner).status_code == 200
    assert post("threadd", "/users/%s/blocks" % blker, {"blocked_id": owner}, blker).status_code == 200
    pub = new_video(owner, visibility="public", duration_ms=3000)
    fol = new_video(owner, visibility="followers", duration_ms=3000)
    clo = new_video(owner, visibility="close", duration_ms=3000)
    priv = new_video(owner, visibility="private", duration_ms=3000)
    four = {pub, fol, clo, priv}
    expect = {
        owner: {pub, fol, clo, priv},
        follower: {pub, fol},
        closef: {pub, clo},
        stranger: {pub},
        blk: set(),
        blker: set(),
    }
    for viewer, allowed in expect.items():
        ids = set(feed_ids(viewer))
        assert allowed <= ids, (viewer, allowed - ids)
        assert not ((four - allowed) & ids), (viewer, (four - allowed) & ids)
    anon = set(feed_ids(None))
    assert pub in anon and not ({fol, clo, priv} & anon)
    for vid, viewer, code in [
        (pub, stranger, 200), (fol, follower, 200), (fol, closef, 404), (clo, closef, 200), (clo, follower, 404),
        (priv, stranger, 404), (priv, owner, 200), (pub, blk, 404), (pub, blker, 404), (pub, None, 200),
        (fol, None, 404),
    ]:
        r = get("feedd", "/videos/%s" % vid, user=viewer)
        assert r.status_code == code, (vid, viewer, r.status_code, r.text)
    # comments: blocked author's comment and its descendants are hidden
    pub2 = new_video(owner, visibility="public", duration_ms=3000)
    hx = new_user("g04x")
    r = post("threadd", "/videos/%s/comments" % pub2, {"body": "from blocked user"}, hx)
    assert r.status_code == 201, r.text
    parent_cid = r.json()["comment_id"]
    r = post("threadd", "/videos/%s/comments" % pub2, {"body": "reply under blocked parent", "parent_id": parent_cid}, closef)
    assert r.status_code == 201, r.text
    assert post("threadd", "/users/%s/blocks" % owner, {"blocked_id": hx}, owner).status_code == 200
    r = get("threadd", "/videos/%s/comments" % pub2, user=owner)
    assert r.status_code == 200, r.text
    bodies = [c["body"] for c in r.json()["items"]]
    assert "from blocked user" not in bodies and "reply under blocked parent" not in bodies
    # remix visibility: private child hidden from other viewers, visible to author
    rv = new_video(closef, visibility="private", duration_ms=2000,
                   remix_sources=[{"source_video_id": pub, "src_start_ms": 0, "src_end_ms": 1000}])
    r = get("feedd", "/videos/%s/remixes" % pub, user=stranger)
    assert rv not in {x["video_id"] for x in r.json()["remixes"]}
    r = get("feedd", "/videos/%s/remixes" % pub, user=closef)
    assert rv in {x["video_id"] for x in r.json()["remixes"]}
    r = post("clipd", "/videos", {"title": "bad remix", "visibility": "public", "duration_ms": 2000,
                                  "remix_sources": [{"source_video_id": fol, "src_start_ms": 0, "src_end_ms": 1000}]}, closef)
    assert r.status_code == 404 and r.json()["error"] == "REMIX_SOURCE_NOT_FOUND", r.text


# ---------------------------------------------------------------- G05
def test_g05_reactions_follows_concurrency_and_counter_reconcile():
    owner = new_user("g05o")
    v = new_video(owner, duration_ms=3000)
    fan = new_user("g05fan")
    rs = parallel(lambda _: post("threadd", "/videos/%s/reactions" % v, {"kind": "like"}, fan), range(20), workers=20)
    assert all(r.status_code in (200, 201) for r in rs), [r.text for r in rs][:3]
    assert q1("SELECT count(*) AS n FROM reactions WHERE video_id=%s AND kind='like'", (v,))["n"] == 1
    assert q1("SELECT like_count FROM video_counters WHERE video_id=%s", (v,))["like_count"] == 1
    users = [new_user("g05u") for _ in range(20)]
    rs = parallel(lambda u: post("threadd", "/videos/%s/reactions" % v, {"kind": "like"}, u), users, workers=20)
    assert all(r.status_code in (200, 201) for r in rs)
    assert q1("SELECT count(*) AS n FROM reactions WHERE video_id=%s AND kind='like'", (v,))["n"] == 21
    assert q1("SELECT like_count, save_count FROM video_counters WHERE video_id=%s", (v,))["like_count"] == 21
    savers = users[:10]
    rs = parallel(lambda u: post("threadd", "/videos/%s/reactions" % v, {"kind": "save"}, u), savers, workers=10)
    assert all(r.status_code in (200, 201) for r in rs)
    c = q1("SELECT like_count, save_count FROM video_counters WHERE video_id=%s", (v,))
    assert c["save_count"] == 10 and c["like_count"] == 21
    rs = parallel(lambda _: delete("threadd", "/videos/%s/reactions/like" % v, user=fan), range(5), workers=5)
    assert all(r.status_code == 200 for r in rs), [r.text for r in rs][:3]
    assert q1("SELECT count(*) AS n FROM reactions WHERE video_id=%s AND user_id=%s AND kind='like'", (v, fan))["n"] == 0
    assert q1("SELECT like_count FROM video_counters WHERE video_id=%s", (v,))["like_count"] == 20
    r = delete("threadd", "/videos/%s/reactions/like" % v, user=fan)
    assert r.status_code == 200 and r.json()["like_count"] == 20
    conn = pg()
    try:
        conn.execute("UPDATE video_counters SET like_count=like_count+7, save_count=0 WHERE video_id=%s", (v,))
        conn.commit()
    finally:
        conn.close()
    r = post("threadd", "/internal/counters/reconcile")
    assert r.status_code == 200, r.text
    c = q1("SELECT like_count, save_count, comment_count FROM video_counters WHERE video_id=%s", (v,))
    assert (c["like_count"], c["save_count"]) == (20, 10)
    target = new_user("g05t")
    rs = parallel(lambda _: post("threadd", "/users/%s/follow" % target, {}, fan), range(20), workers=20)
    assert all(r.status_code == 200 for r in rs)
    assert q1("SELECT count(*) AS n FROM follows WHERE followee_id=%s", (target,))["n"] == 1
    assert q1("SELECT follower_count FROM user_counters WHERE user_id=%s", (target,))["follower_count"] == 1
    followers = [new_user("g05fol") for _ in range(15)]
    rs = parallel(lambda u: post("threadd", "/users/%s/follow" % target, {}, u), followers, workers=15)
    assert all(r.status_code == 200 for r in rs)
    assert q1("SELECT follower_count FROM user_counters WHERE user_id=%s", (target,))["follower_count"] == 16
    conn = pg()
    try:
        conn.execute("UPDATE user_counters SET follower_count=follower_count+5 WHERE user_id=%s", (target,))
        conn.commit()
    finally:
        conn.close()
    assert post("threadd", "/internal/counters/reconcile").status_code == 200
    assert q1("SELECT follower_count FROM user_counters WHERE user_id=%s", (target,))["follower_count"] == 16


# ---------------------------------------------------------------- G06
def test_g06_comments_tombstone_hidden_parent_and_keyset():
    owner = new_user("g06o")
    author = new_user("g06a")
    replier = new_user("g06r")
    viewer = new_user("g06v")
    v = new_video(owner, visibility="public", duration_ms=3000)
    r = post("threadd", "/videos/%s/comments" % v, {"body": "root visible"}, author)
    assert r.status_code == 201, r.text
    root = r.json()["comment_id"]
    r = post("threadd", "/videos/%s/comments" % v, {"body": "reply still visible", "parent_id": root}, replier)
    assert r.status_code == 201, r.text
    reply = r.json()["comment_id"]
    r = delete("threadd", "/comments/%s" % root, user=author)
    assert r.status_code == 200 and r.json()["tombstone"] is True, r.text
    r = delete("threadd", "/comments/%s" % root, user=author)
    assert r.status_code == 200 and r.json().get("already") is True, r.text
    r = get("threadd", "/videos/%s/comments" % v, user=viewer)
    items = {c["comment_id"]: c for c in r.json()["items"]}
    assert items[root]["tombstone"] is True and items[root]["body"] is None
    assert items[reply]["body"] == "reply still visible"
    assert r.json()["comment_count"] == 1
    r = post("threadd", "/videos/%s/comments" % v, {"body": "reply to tombstone", "parent_id": root}, replier)
    assert r.status_code == 409 and r.json()["error"] == "PARENT_TOMBSTONED", r.text
    # hidden parent subtree
    hx = new_user("g06x")
    hy = new_user("g06y")
    v2 = new_video(owner, visibility="public", duration_ms=3000)
    r = post("threadd", "/videos/%s/comments" % v2, {"body": "hidden parent"}, hx)
    hroot = r.json()["comment_id"]
    r = post("threadd", "/videos/%s/comments" % v2, {"body": "child of hidden"}, hy)
    assert r.status_code == 201
    r = post("threadd", "/videos/%s/comments" % v2, {"body": "reply to hidden parent", "parent_id": hroot}, hy)
    assert r.status_code == 201
    assert post("threadd", "/users/%s/blocks" % owner, {"blocked_id": hx}, owner).status_code == 200
    r = get("threadd", "/videos/%s/comments" % v2, user=owner)
    bodies = [c["body"] for c in r.json()["items"]]
    assert "hidden parent" not in bodies and "reply to hidden parent" not in bodies
    # keyset pagination
    v3 = new_video(owner, visibility="public", duration_ms=3000)
    created = []
    for i in range(25):
        r = post("threadd", "/videos/%s/comments" % v3, {"body": "page comment %02d" % i}, author)
        assert r.status_code == 201, r.text
        created.append(r.json()["comment_id"])
    collected, cursor, pages = [], None, 0
    while True:
        params = {"limit": 7}
        if cursor:
            params["cursor"] = cursor
        r = get("threadd", "/videos/%s/comments" % v3, user=viewer, params=params)
        assert r.status_code == 200, r.text
        data = r.json()
        collected.extend(c["comment_id"] for c in data["items"])
        pages += 1
        if not data["has_more"]:
            break
        cursor = data["next_cursor"]
        assert pages < 10
    assert pages == 4 and len(collected) == 25 and len(set(collected)) == 25
    assert set(collected) == set(created)


# ---------------------------------------------------------------- G07
def test_g07_scheduled_publish_withdraw_idempotent():
    u = new_user("g07")
    p = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
    w = p + datetime.timedelta(hours=1)
    v = new_video(u, duration_ms=3000, publish_at=iso(p), withdraw_at=iso(w))
    assert q1("SELECT status FROM videos WHERE video_id=%s", (v,))["status"] == "scheduled"
    r = post("clipd", "/internal/scheduler/tick", {"now": iso(p)})
    assert r.status_code == 200 and v in r.json()["published"], r.text
    r = post("clipd", "/internal/scheduler/tick", {"now": iso(p)})
    assert v not in r.json()["published"]
    assert q1("SELECT status, published_at FROM videos WHERE video_id=%s", (v,))["status"] == "published"
    assert q1("SELECT count(*) AS n FROM outbox WHERE aggregate_id=%s AND event_type='video.published'", (v,))["n"] == 1
    r = post("clipd", "/internal/scheduler/tick", {"now": iso(w)})
    assert v in r.json()["withdrawn"], r.text
    r = post("clipd", "/internal/scheduler/tick", {"now": iso(w)})
    assert v not in r.json()["withdrawn"]
    assert q1("SELECT status FROM videos WHERE video_id=%s", (v,))["status"] == "withdrawn"
    assert q1("SELECT count(*) AS n FROM outbox WHERE aggregate_id=%s AND event_type='video.withdrawn'", (v,))["n"] == 1
    r = post("clipd", "/videos/%s/withdraw" % v, {}, u)
    assert r.status_code == 200 and r.json()["already"] is True, r.text
    assert q1("SELECT count(*) AS n FROM outbox WHERE aggregate_id=%s AND event_type='video.withdrawn'", (v,))["n"] == 1


# ---------------------------------------------------------------- G08
def test_g08_outbox_same_tx_kafka_redelivery_dedupe():
    u = new_user("g08")
    future = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
    v = new_video(u, duration_ms=3000, publish_at=iso(future))
    r = post("clipd", "/videos/%s/publish" % v, {}, u)
    assert r.status_code == 200, r.text
    event_id = r.json()["event_id"]
    row = q1("SELECT event_type, aggregate_id, published_at, topic FROM outbox WHERE event_id=%s", (event_id,))
    assert row and row["event_type"] == "video.published" and row["aggregate_id"] == v
    r = post("clipd", "/internal/outbox/dispatch", {"limit": 500})
    assert r.status_code == 200 and r.json()["failed"] == 0 and r.json()["sent"] >= 1, r.text
    assert q1("SELECT published_at FROM outbox WHERE event_id=%s", (event_id,))["published_at"] is not None
    r = post("clipd", "/internal/events/consume", {"max_messages": 2000, "idle_seconds": 1.5})
    assert r.status_code == 200, r.text
    assert q1("SELECT count(*) AS n FROM processed_events WHERE event_id=%s", (event_id,))["n"] == 1
    before = q1("SELECT total_events FROM event_projection WHERE aggregate_id=%s", (v,))
    assert before["total_events"] == 1
    r = post("clipd", "/internal/outbox/redeliver", {"event_id": event_id})
    assert r.status_code == 200 and r.json()["redelivered"] is True, r.text
    r = post("clipd", "/internal/events/consume", {"max_messages": 2000, "idle_seconds": 1.5})
    assert r.status_code == 200 and r.json()["duplicates"] >= 1, r.text
    assert q1("SELECT count(*) AS n FROM processed_events WHERE event_id=%s", (event_id,))["n"] == 1
    after = q1("SELECT total_events FROM event_projection WHERE aggregate_id=%s", (v,))
    assert after["total_events"] == 1
    r = post("clipd", "/internal/outbox/dispatch", {"limit": 500})
    assert r.status_code == 200 and r.json()["pending"] == 0, r.text


# ---------------------------------------------------------------- G09
def test_g09_fault_injection_all_or_nothing():
    u = new_user("g09")
    future = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
    for fault in ("after_video_update", "after_outbox", "after_audit"):
        v = new_video(u, duration_ms=3000, publish_at=iso(future))
        r = post("clipd", "/videos/%s/publish" % v, {}, u, headers={"X-Inject-Fault": fault})
        assert r.status_code == 500 and r.json()["error"] == "INJECTED_FAULT", (fault, r.text)
        assert q1("SELECT status FROM videos WHERE video_id=%s", (v,))["status"] == "scheduled", fault
        assert q1("SELECT count(*) AS n FROM outbox WHERE aggregate_id=%s", (v,))["n"] == 0, fault
        assert q1("SELECT count(*) AS n FROM audit_log WHERE entity_id=%s AND action='video.published'", (v,))["n"] == 0, fault
        r = post("clipd", "/videos/%s/publish" % v, {}, u)
        assert r.status_code == 200, r.text
        assert q1("SELECT count(*) AS n FROM outbox WHERE aggregate_id=%s AND event_type='video.published'", (v,))["n"] == 1
    v = new_video(u, duration_ms=3000)
    r = post("clipd", "/videos/%s/withdraw" % v, {}, u, headers={"X-Inject-Fault": "after_outbox"})
    assert r.status_code == 500, r.text
    assert q1("SELECT status FROM videos WHERE video_id=%s", (v,))["status"] == "published"
    assert q1("SELECT count(*) AS n FROM outbox WHERE aggregate_id=%s", (v,))["n"] == 0
    r = post("clipd", "/videos/%s/withdraw" % v, {}, u)
    assert r.status_code == 200 and q1("SELECT status FROM videos WHERE video_id=%s", (v,))["status"] == "withdrawn"


# ---------------------------------------------------------------- G10
def _cleanup_extra_legacy():
    conn = my()
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM videos WHERE video_id IN ('V-L-093','V-L-094')")
    finally:
        conn.close()


def _backfill_all(batch_size=7, max_batches=3):
    for _ in range(120):
        r = post("feedd", "/admin/migrate", {"phase": "backfill", "batch_size": batch_size, "max_batches": max_batches})
        assert r.status_code == 200, r.text
        if r.json()["done"]:
            return r.json()
    raise AssertionError("backfill did not finish")


def test_g10_legacy_mysql_backfill_resume():
    exp = expected()
    _cleanup_extra_legacy()
    r = post("feedd", "/admin/migrate", {"phase": "reset"})
    assert r.status_code == 200, r.text
    r = post("feedd", "/admin/migrate", {"phase": "backfill", "batch_size": 7, "max_batches": 2})
    assert r.status_code == 200, r.text
    d = r.json()
    assert d["batches_run"] == 2 and d["done"] is False, d
    cp = q1("SELECT last_key, rows_done, done FROM migration_checkpoints WHERE name='users'")
    assert cp["rows_done"] == 14 and cp["last_key"] == "U-L-014" and cp["done"] is False, cp
    assert q1("SELECT count(*) AS n FROM users WHERE user_id LIKE 'U-L-%'")["n"] == 14
    final = _backfill_all()
    assert final["done"] is True and final["batches_run"] in (0, 1, 2, 3), final
    cp = {c["name"]: c for c in final["checkpoints"]}
    for entity, rows in exp["backfill_rows"].items():
        assert cp[entity]["rows_done"] == rows and cp[entity]["done"], (entity, cp.get(entity))
    counts = {
        "users": q1("SELECT count(*) AS n FROM users WHERE user_id LIKE 'U-L-%'")["n"],
        "videos": q1("SELECT count(*) AS n FROM videos WHERE video_id LIKE 'V-L-%'")["n"],
        "caption_versions": q1("SELECT count(*) AS n FROM caption_versions WHERE created_by='migration'")["n"],
        "captions": q1("SELECT count(*) AS n FROM cues WHERE video_id LIKE 'V-L-%'")["n"],
        "comments": q1("SELECT count(*) AS n FROM comments WHERE comment_id LIKE 'C-L-%'")["n"],
        "likes": q1("SELECT count(*) AS n FROM reactions WHERE user_id LIKE 'U-L-%' AND kind='like'")["n"],
        "follows": q1("SELECT count(*) AS n FROM follows WHERE follower_id LIKE 'U-L-%'")["n"],
        "blocks": q1("SELECT count(*) AS n FROM blocks WHERE blocker_id LIKE 'U-L-%'")["n"],
    }
    assert counts == {
        "users": exp["users"], "videos": exp["videos"], "caption_versions": exp["captions_versions"],
        "captions": exp["captions_rows"], "comments": exp["comments"], "likes": exp["likes"],
        "follows": exp["follows"], "blocks": exp["blocks"],
    }, counts
    conn = pg()
    try:
        quar = {r["entity"]: r["n"] for r in conn.execute("SELECT entity, count(*) AS n FROM migration_quarantine GROUP BY entity").fetchall()}
    finally:
        conn.close()
    assert quar == {"videos": exp["videos_quarantine"], "captions": exp["captions_quarantine"],
                    "comments": exp["comments_quarantine"], "likes": exp["likes_quarantine"],
                    "follows": exp["follows_quarantine"]}, quar
    proj2 = q1("SELECT version FROM caption_projection WHERE video_id='V-L-002' AND lang='en'")
    proj3 = q1("SELECT version FROM caption_projection WHERE video_id='V-L-003' AND lang='en'")
    proj31 = q1("SELECT version FROM caption_projection WHERE video_id='V-L-031' AND lang='en'")
    assert (proj2["version"], proj3["version"], proj31["version"]) == (1, 1, 2)
    v = post("feedd", "/admin/migrate", {"phase": "verify"})
    assert v.status_code == 200, v.text
    body = v.json()
    assert body["ok"] is True and body["checked"] == 890, body


# ---------------------------------------------------------------- G11
def test_g11_freeze_catchup_digest_cutover_rollback():
    _cleanup_extra_legacy()
    assert post("feedd", "/admin/migrate", {"phase": "reset"}).status_code == 200
    _backfill_all(batch_size=50, max_batches=5)
    late = post("legacy", "/legacy/v1/videos",
                {"video_id": "V-L-093", "author_id": "U-L-001", "title": "Late legacy clip", "duration_ms": 4200, "visibility": "public"})
    assert late.status_code == 201, late.text
    assert get("legacy", "/legacy/v1/state").json()["read_only"] is False
    r = post("feedd", "/admin/freeze", {"frozen": True})
    assert r.status_code == 200 and r.json()["legacy_frozen"] is True, r.text
    assert get("legacy", "/legacy/v1/state").json()["read_only"] is True
    blocked = post("legacy", "/legacy/v1/videos",
                   {"video_id": "V-L-094", "author_id": "U-L-001", "title": "Should be rejected", "duration_ms": 4200, "visibility": "public"})
    assert blocked.status_code == 503 and blocked.json()["error"] == "LEGACY_READ_ONLY", blocked.text
    r = post("feedd", "/admin/migrate", {"phase": "catchup"})
    assert r.status_code == 200, r.text
    d = r.json()
    assert d["verify"]["ok"] is True and d["verify"]["checked"] == 891, d
    assert q1("SELECT count(*) AS n FROM videos WHERE video_id='V-L-093'")["n"] == 1
    assert q1("SELECT count(*) AS n FROM videos WHERE video_id='V-L-094'")["n"] == 0
    r = post("feedd", "/admin/migrate", {"phase": "cutover"})
    assert r.status_code == 200 and r.json()["mode"] == "new", r.text
    assert get("feedd", "/admin/state").json()["mode"] == "new"
    r = post("feedd", "/admin/migrate", {"phase": "rollback"})
    assert r.status_code == 200 and r.json()["mode"] == "legacy" and r.json()["legacy_frozen"] is False, r.text
    assert get("legacy", "/legacy/v1/state").json()["read_only"] is False
    again = post("legacy", "/legacy/v1/videos",
                 {"video_id": "V-L-094", "author_id": "U-L-001", "title": "Written after rollback", "duration_ms": 4200, "visibility": "public"})
    assert again.status_code == 201, again.text
    orig = q1("SELECT title FROM videos WHERE video_id='V-L-001'")["title"]
    conn = pg()
    try:
        conn.execute("UPDATE videos SET title='TAMPERED TITLE' WHERE video_id='V-L-001'")
        conn.commit()
    finally:
        conn.close()
    v = post("feedd", "/admin/migrate", {"phase": "verify"})
    assert v.status_code == 200 and v.json()["ok"] is False, v.text
    assert any(m["entity"] == "videos" and m["key"] == "V-L-001" for m in v.json()["mismatches"]), v.json()
    r = post("feedd", "/admin/migrate", {"phase": "cutover"})
    assert r.status_code == 409 and r.json()["error"] == "CUTOVER_REFUSED", r.text
    st = get("feedd", "/admin/state").json()
    assert st["mode"] == "legacy" and st["cutover_refused"] is True
    conn = pg()
    try:
        conn.execute("UPDATE videos SET title=%s WHERE video_id='V-L-001'", (orig,))
        conn.commit()
    finally:
        conn.close()
    r = post("feedd", "/admin/migrate", {"phase": "catchup"})
    assert r.status_code == 200 and r.json()["verify"]["ok"] is True, r.text
    assert q1("SELECT count(*) AS n FROM videos WHERE video_id='V-L-094'")["n"] == 1
    _cleanup_extra_legacy()


# ---------------------------------------------------------------- G12
def test_g12_export_delete_appeals_and_audit_chain():
    a = new_user("g12a")
    b = new_user("g12b")
    c = new_user("g12c")
    v = new_video(a, title="A public clip", description="a-owned")
    marker = "B-ONLY-COMMENT-" + uuid.uuid4().hex[:8]
    r = post("threadd", "/videos/%s/comments" % v, {"body": marker}, b)
    assert r.status_code == 201, r.text
    r = post("threadd", "/videos/%s/comments" % v, {"body": "A-OWN-comment"}, a)
    assert r.status_code == 201, r.text
    assert post("threadd", "/videos/%s/reactions" % v, {"kind": "like"}, b).status_code in (200, 201)
    r = get("feedd", "/users/%s/export" % a, user=a)
    assert r.status_code == 200, r.text
    body = r.json()
    text = json.dumps(body, ensure_ascii=False)
    assert body["redacted"] is True and marker not in text and "A-OWN-comment" in text
    assert "password" not in text.lower() and "email" not in text.lower()
    r = get("feedd", "/users/%s/export" % a, user=b)
    assert r.status_code == 403, r.text
    r = post("feedd", "/users/%s/delete" % a, {}, a)
    assert r.status_code == 200 and r.json()["anonymized"] is True, r.text
    urow = q1("SELECT handle, display_name, is_deleted FROM users WHERE user_id=%s", (a,))
    assert urow["is_deleted"] is True and urow["display_name"] is None and urow["handle"].startswith("deleted_"), urow
    assert q1("SELECT status FROM videos WHERE video_id=%s", (v,))["status"] == "withdrawn"
    crow = q1("SELECT body, deleted_at FROM comments WHERE author_id=%s", (a,))
    assert crow["body"] is None and crow["deleted_at"] is not None
    r = get("feedd", "/videos/%s" % v, user=b)
    assert r.status_code == 404, r.text
    r = get("feedd", "/users/%s/export" % a, user=a)
    assert r.status_code == 410, r.text
    r = post("feedd", "/audit/verify")
    assert r.status_code == 200 and r.json()["ok"] is True, r.text
    base_entries = r.json()["entries"]
    r = post("feedd", "/appeals", {"entity_type": "comment", "entity_id": "synthetic-1", "reason": "moderation review"}, b)
    assert r.status_code == 201, r.text
    appeal_id = r.json()["appeal_id"]
    r = post("feedd", "/appeals/%s/resolve" % appeal_id, {"resolution": "upheld"}, c)
    assert r.status_code == 200 and r.json()["status"] == "resolved", r.text
    r = post("feedd", "/audit/verify")
    assert r.status_code == 200 and r.json()["ok"] is True and r.json()["entries"] == base_entries + 2, r.text
    last = q1("SELECT seq, detail::text AS detail FROM audit_log ORDER BY seq DESC LIMIT 1")
    conn = pg()
    try:
        conn.execute("UPDATE audit_log SET detail=%s::jsonb WHERE seq=%s", ('{"tampered": true}', last["seq"]))
        conn.commit()
    finally:
        conn.close()
    r = post("feedd", "/audit/verify")
    assert r.status_code == 200 and r.json()["ok"] is False, r.text
    conn = pg()
    try:
        conn.execute("UPDATE audit_log SET detail=%s::jsonb WHERE seq=%s", (last["detail"], last["seq"]))
        conn.commit()
    finally:
        conn.close()
    r = post("feedd", "/audit/verify")
    assert r.status_code == 200 and r.json()["ok"] is True, r.text
