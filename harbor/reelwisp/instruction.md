# ReelWisp: short-video community migration and upgrade

ReelWisp is a fictional short-video community. The legacy site (Node/Express + MySQL 8) must be migrated, feature by feature, to three new services (clipd, threadd, feedd) on PostgreSQL 18, with a Kafka 3.9 transactional outbox and a resumable MySQL -> PostgreSQL migration. The repository under `environment/` compiles and boots, but the new services are a **defective skeleton**: validation, visibility, counters, idempotency, outbox atomicity, migration checkpoints, digest verification and audit chaining are wrong or missing.

Your job: make the new stack pass the hidden black-box acceptance suite (12 groups). Only edit the Python sources in `environment/app/`. The grader starts the compose stack with **no external network**, rebuilds nothing (images are prebuilt), and runs HTTP/SQL checks against clipd, threadd, feedd, legacy and the databases. Do not modify compose, Dockerfiles, SQL seed, tests or documentation.

## Stack and addresses (inside compose project reelwisp16803, network internal)

- clipd  http://clipd:8001   (videos, captions, remix graph, publish/withdraw, scheduler, outbox, Kafka consumer)
- threadd http://threadd:8002 (users, follows, close friends, blocks, reactions, comments, counter reconcile)
- feedd  http://feedd:8003   (detail, feed, remix listing, export/delete, appeals, audit verify, admin/migration)
- legacy http://legacy:8080  (Node/Express site; `/legacy/v1/*`; write endpoints return 503 `LEGACY_READ_ONLY` when frozen)
- PostgreSQL 18 database `reelwisp` (user `reelwisp`), MySQL 8 database `reelwisp_legacy` (user root), Kafka `kafka:9092`, topic `reelwisp-events`.

Auth is a plain header `X-User-Id: <user_id>` (anonymous = no header). Errors are JSON `{"error":"CODE","detail":"..."}` with the HTTP status stated below. Timestamps are ISO-8601 UTC. `now` in scheduler/tick is supplied by the caller.

The PostgreSQL schema is created by `python -m app.initdb` (`schema.py`; do not change table names). Existing modules: `common.py` (DB helpers, visibility closure `can_view`, audit chain, outbox), `clipd.py`, `threadd.py`, `feedd.py`, `migrator.py`.

## Domain rules

### Users and visibility (applies to detail, feed, comments, remix create/list)
- A video is visible to viewer V iff: status is `published` (or V is its author and status is not `deleted`); author is not deleted (unless V is author); V is not blocked by the author and does not block the author; and
  - `public`: everyone (anonymous included); `followers`: V follows the author (accepted follows are immediate); `close`: V is in the author's close friends; `private`: only the author.
- Invisible videos must answer **404 VIDEO_NOT_FOUND** on detail, comments list, captions, remixes, reactions and remix creation (no existence leak). Blocked users see nothing, in either direction. Feed only contains visible published videos.
- Remix sources must be visible to the author of the child video.

### Captions
- `POST /videos/{id}/captions` (author only) body `{lang, cues:[{start_ms,end_ms,text}], version?}`.
- Cues: non-empty list; integer `start_ms >= 0`; `end_ms > start_ms`; `end_ms <= duration_ms`; non-empty (non-whitespace) text; sorted by start; **touching allowed, overlapping rejected** `422 CAPTION_OVERLAP`; range errors `422 CAPTION_RANGE`; bad/blank text `422 CAPTION_TEXT`; empty cues `422 CAPTION_EMPTY`. Unicode is preserved byte-for-byte (CJK, emoji, RTL, accents).
- Revisions are **immutable and append-only**: `version` defaults to current+1; explicit `version <= current` -> `409 STALE_REVISION`; `version > current+1` -> `409 VERSION_GAP`. Old version rows stay intact.
- `caption_projection` always points at the newest version and must never be overwritten by an older revision (compare-and-set on version).
- `GET /videos/{id}/captions/{lang}[?version=N]` returns projection by default; non-current versions are readable only by the author (`403` otherwise); missing projection `404 CAPTION_NOT_FOUND`.

### Remixes
- `POST /videos` accepts `remix_sources:[{source_video_id,src_start_ms,src_end_ms}]`; `POST /videos/{id}/remix-sources` adds sources to an existing (author-owned) video.
- Bounds: `0 <= start < end <= source.duration_ms` -> otherwise `422 REMIX_RANGE`. Missing/invisible source -> `404 REMIX_SOURCE_NOT_FOUND`. A multi-source graph is a DAG: adding an edge creates a cycle if the new source already reaches the video (or is the video itself) -> `409 REMIX_CYCLE`.

### Videos, publishing, scheduling
- `POST /videos` body `{title, visibility, duration_ms, description?, video_id?, publish_at?, withdraw_at?, remix_sources?}`, author from `X-User-Id`. `publish_at` in the future -> `scheduled`, otherwise immediately `published` (`published_at=now`). `withdraw_at` must be after `publish_at` when both are given (`422 WINDOW_INVALID`). Creates `video_counters` row. Audit `video.created`.
- `POST /videos/{id}/publish` (author): idempotent; publishing an already published video returns `{already:true}` and **must not** add an outbox event; in the **same transaction** update video, insert outbox `video.published`, append audit `video.published`. An injected failure header `X-Inject-Fault` with value `after_video_update`, `after_outbox` or `after_audit` must cause HTTP 500 `INJECTED_FAULT` and roll back **everything** (video still scheduled/draft, no outbox row, no audit entry).
- `POST /videos/{id}/withdraw` (author): same atomic outbox+audit rules, idempotent (`{already:true}`, exactly one `video.withdrawn` outbox row per effective transition), statuses `withdrawn`/`deleted` cannot be published.
- `POST /internal/scheduler/tick` body `{now?}`: publish all `scheduled` videos with `publish_at <= now` and withdraw all `published` videos with `withdraw_at <= now`, each transition writing its outbox event and audit entry. Repeating the same/earlier tick is a no-op (idempotent, exact boundary inclusive).
- Outbox: `POST /internal/outbox/dispatch {limit?}` sends pending rows (published_at IS NULL) to Kafka as JSON `{event_id,event_type,aggregate_id,payload,created_at}`, sets `published_at` and increments attempts only after broker ack; `POST /internal/outbox/redeliver {event_id}` re-sends the same event id. `POST /internal/events/consume {max_messages?, idle_seconds?}` consumes with group `reelwisp-projector`; it inserts `processed_events` exactly once per event id and increments `event_projection.total_events` only for a first delivery. Redelivered events must be counted as duplicates, never re-applied; consumer offsets are committed.

### Reactions, follows and counters
- `POST /videos/{id}/reactions {kind: like|save}` (visible video): unique per (user,video,kind), `ON CONFLICT DO NOTHING`; increment the matching `video_counters` column **only when inserted**; concurrent duplicates increment once. `DELETE /videos/{id}/reactions/{kind}` decrements only when a row was actually deleted; duplicate delete is a no-op.
- `POST /users/{id}/follow`: no self-follow (`422 SELF_FOLLOW`); unique; increment both users' `user_counters` only when inserted (concurrency safe). `DELETE` removes only once. `POST/DELETE /users/{id}/close-friends`, `POST/DELETE /users/{id}/blocks` are owner-only.
- `POST /internal/counters/reconcile` recomputes **all** video counters (likes, saves, non-deleted comments) and user counters (followers/following) from source rows and repairs drift; returns `{reconciled:true, changed:N}`.

### Comments
- `POST /videos/{id}/comments {body, parent_id?, comment_id?}` (visible video): body non-empty; parent must exist on the same video (`422 PARENT_INVALID`) and not be tombstoned (`409 PARENT_TOMBSTONED`). Increments `comment_count`.
- `DELETE /comments/{id}` (author): **soft delete** -> `deleted_at` set, body nulled, row kept; idempotent (second delete `{already:true}`, counter not decremented twice); replies remain. Tombstoned comments are returned in lists as `{tombstone:true, body:null}`.
- `GET /videos/{id}/comments?limit=&cursor=`: visible video only. Comments authored by a viewer-blocked user (either direction) and **their whole descendant subtree** are omitted. Order `(created_at, comment_id)` ascending; cursor is opaque base64 of `"<created_at iso>|<comment_id>"`; keyset must be strict (`>`) so pages have no duplicate and no gap. Response `{items, next_cursor, has_more, comment_count}`. Invalid cursor `422 CURSOR_INVALID`.

### Feed and detail
- `GET /feed?limit=&cursor=` returns visible published videos ordered by `(published_at DESC, video_id DESC)`, opaque base64 cursor `"<published_at iso>|<video_id>"`, strict keyset, no duplicates/gaps; `{items, next_cursor, has_more}`.
- `GET /videos/{id}` returns video fields, author (user_id, handle, display_name), counters, current captions with cues, remix_sources and visible remixes.
- `GET /videos/{id}/remixes` lists visible remix children only.

### Export, deletion, appeals, audit
- `GET /users/{id}/export` only self (`403` otherwise): returns `{export_version:1, redacted:true, user, videos, comments, reactions, follows, close_friends, blocks, audit}` containing **only the requester's own rows**; deleted comment bodies are null; no other user's comment bodies or private data; no credential/email fields. Deleted account -> `410 USER_DELETED`.
- `POST /users/{id}/delete` only self: anonymize (is_deleted, handle `deleted_<12 hex>`, display_name/bio null), withdraw own active videos (outbox for published ones), tombstone own comments (body null), refresh affected `comment_count`, append audit `user.deleted`; idempotent.
- `POST /appeals {entity_type, entity_id, reason}` appends audit `appeal.created`; `POST /appeals/{appeal_id}/resolve {resolution}` marks resolved and appends audit `appeal.resolved`. Both require an existing non-deleted actor.
- Audit chain: every `audit_log` row has `prev_hash` and `entry_hash = sha256(prev_hash + "|" + canonical_json({actor_id, action, entity_type, entity_id, detail, created_at:iso}))` with `canonical_json = json.dumps(sort_keys=True, separators=(",",":"), ensure_ascii=False)`; genesis prev = 64 zeros. Appends are serialized (advisory xact lock) and update `system_state['audit_head'] = {seq, entry_hash, count}`. `POST /audit/verify` recomputes the whole chain and checks the head -> `{ok, entries, head_hash, broken_seq}`; any tampered or removed row must yield `ok:false`. (All other state-changing actions should append audit entries too, as the reference does.)

### MySQL -> PostgreSQL migration (feedd + migrator.py)
Legacy schema/seed is in `environment/sql` (30 synthetic users, 92 videos with 2 orphan orphans, 83 caption rows with 3 invalid, 133 comments with 3 invalid, 403 distinct likes rows with 3 invalid, 155 follows rows with 5 invalid, 10 blocks). Counts are in the hidden test's expected.json; do not hardcode seed ids in business logic.
- `POST /admin/migrate {phase}`:
  - `reset`: delete all `U-L-% / V-L-% / C-L-%` PG rows and their child rows, truncate migration_checkpoints/quarantine/digest, clear `verify`, set mode `legacy`, unfreeze MySQL.
  - `backfill` body `{batch_size?, max_batches?}`: resumable, ordered entities `users, videos, captions, comments, likes, follows, blocks`. Each batch reads legacy rows strictly after the stored key, upserts/quarantines them into PG, and **persists** `migration_checkpoints(name=entity, last_key, rows_done, done)` in the same transaction. Invalid rows go to `migration_quarantine(entity, source_key, reason)`: orphan videos/authors, caption groups (whole `(video_id,lang,version)` group) with cue beyond duration/zero length/overlap/blank text, comments with orphan video/author/parent or blank body, likes with orphan user/video, follows with self/missing user, blocks with missing user. Legacy likes/follows/blocks contain duplicates: migrate distinct pairs once (min created_at). At completion recompute counters. Return `{phase:"backfill", batches_run, done, checkpoints}`; when nothing is left `batches_run:0, done:true`.
  - `catchup`: re-scan all entities (after freeze) upserting valid rows, then compute the digest verification; returns `{counts, verify}`.
  - `verify`: per-key SHA-256 digests of every valid legacy row vs its migrated PG row, all entities, including orphans/quarantine excluded from both sides; mismatches, missing and extra L- keys make `ok:false`. Store result in `system_state['verify']`, set `cutover_refused` when failing; audit `migration.verified`; returns `{ok, checked, mismatches, missing_in_pg, extra_in_pg}`.
  - `cutover`: requires `legacy_frozen` both in PG state and MySQL `legacy_state.read_only=1` AND the last verify ok; otherwise `409 CUTOVER_REFUSED` and set `cutover_refused=true`. On success mode `new`, audit `cutover.done`.
  - `rollback`: mode `legacy`, MySQL `read_only=0`, PG `legacy_frozen=false`, `cutover_refused=false`, audit `cutover.rolled_back`.
  - `state`: same as `GET /admin/state` -> `{mode, legacy_frozen, cutover_refused, verify, audit_head, checkpoints, quarantine}`.
- `POST /admin/freeze {frozen}` writes MySQL `legacy_state.read_only` and PG `legacy_frozen`, audits `legacy.frozen/legacy.unfrozen`; legacy write endpoints return `503 {"error":"LEGACY_READ_ONLY"}` while frozen.

## Verification
`docker compose --profile test run --rm grader pytest -q /tests` (grader image prebuilt; tests are hidden from the agent at solve time). The 12 groups: caption cues; caption revisions; remix bounds/cycles; visibility+blocks across detail/feed/comments/remix; reaction/follow concurrency+counter reconcile; comment tombstone/hidden-parent/keyset; scheduled publish+withdraw idempotency; outbox same-tx + Kafka redelivery dedupe; fault injection all-or-nothing; MySQL backfill resume; freeze/catchup/digest/cutover/rollback; export/delete/appeals/audit chain.
