# ReelWisp — short-video community large-scale migration (Harbor task, pid 16803)

Fictional, fully synthetic benchmark environment: a legacy **Node/Express + MySQL 8**
short-video community is migrated to **clipd / threadd / feedd** on **PostgreSQL 18**
with a **Kafka 3.9** transactional outbox, and a resumable frozen-cutover migration.
Everything runs offline on an internal Docker network; no real users, media, captions,
comments or credentials exist.

## Layout

```
harbor/reelwisp/
  task.toml, instruction.md        # Harbor task metadata + full contract for the solver
  environment/
    compose.yaml                   # mysql, postgres, kafka, legacy, dbinit, clipd, threadd, feedd, grader
    app.Dockerfile, grader.Dockerfile, legacy/
    app/                           # DEFECTIVE skeleton the solver must fix (20+ semantic defects)
    legacy/server.js, package.json # fictional legacy Express site (MySQL 8)
    sql/mysql_schema.sql, mysql_seed.sql   # generated, seed=16803
    seed/gen_seed.py               # deterministic synthetic data generator
    ops/boot_probe.py              # offline cold-start probe (digest + egress check)
  solution/app/                    # reference implementation (overlay onto environment/app)
  tests/test_groups.py             # 12 black-box grading groups (pytest)
  tests/expected.json              # expected migration row counts
gates/                             # coldstart, oracle, mutate, plan-gate, rights, stacklib, mutants.py
audit/                             # trial (blind run + 9 probes), verify_trace.py, trial-artifacts/
plan/                              # dag.json, breakdown.md, checkpoints.jsonl
proof/                             # A1..A6 evidence (JSON/logs/patches/kill matrix)
milestones.md, LICENSE, NOTICE, THIRD_PARTY.md, SBOM.json
```

## Stack (what actually runs in the evidence)

```
services (compose project reelwisp16803, network internal: true, no egress)
  mysql      mysql:8.0                    legacy source DB (synthetic seed, read-only switch)
  legacy     node:18-bookworm-slim        Express 4.21 + mysql2 3.11 fictional legacy site :8080
  postgres   postgres:18-alpine           new system of record (users/videos/captions/remix/
                                          comments/reactions/outbox/audit/migration state)
  kafka      kithbloom/kafka39:1.0.0      Kafka 3.9 KRaft broker, topic reelwisp-events
  dbinit     reelwisp-app:16803           python -m app.initdb (idempotent schema)
  clipd      reelwisp-app:16803           Python 3.11 / FastAPI / uvicorn :8001
  threadd    reelwisp-app:16803           Python 3.11 / FastAPI / uvicorn :8002
  feedd      reelwisp-app:16803           Python 3.11 / FastAPI / uvicorn :8003
  grader     reelwisp-grader:16803        pytest 8.3 suite (profile test)
```

**Note on implementation language (honest deviation from the bid):** the bid sketched
Rust/Axum for the new services. The reference implementation here uses Python 3.11 +
FastAPI (with psycopg 3, PyMySQL and confluent-kafka), because 32 source-level mutants
must each be rebuilt/restarted and re-graded offline in seconds, and the whole six-gate
evidence must be reproducible on a laptop. The client acceptance criteria do not mandate
a language; the three service names, PostgreSQL 18, Kafka 3.9, MySQL 8, the legacy
Node/Express site and all 12 domain groups are implemented as promised.

## Reproduce (Windows 11 + Docker Desktop, Python 3.11 on host for the gate scripts)

One-time image build (needs registry access once; pinned tags):

```powershell
cd harbor/reelwisp/environment
docker compose --profile test build
```

Then, from the repository root (each gate brings up its own stack; run them serially):

```powershell
python gates/coldstart   # -> ENV_READY runs=3 net=off digest=stable
python gates/oracle      # -> ORACLE_OK suites=12 oracle=12/12 blank=0/12
python gates/mutate      # -> MUTANTS valid=32 killed=32 survived=0 timeouts=0
python gates/record_plan.py; python gates/plan-gate   # -> CHECKPOINTS_OK rows=9; PLAN_OK nodes=9 checkpoints=9/9 cycles=0
python audit/trial       # -> TRIAL_OK runs=1 probes=9 denied=9 leak=0 trace=sealed
python gates/rights      # -> RIGHTS_OK syn=all unknown=0 ai_train=yes
```

The six gates were run in that order on the authoring machine and again in a fresh LF clone
(see `proof/A4/plan.json` and `work/16803/REVIEW.md`); their JSON/log outputs are committed
under `proof/A1..A6` and hashed in `plan/checkpoints.jsonl`. Checkpoint hashes are SHA-256
over **CRLF->LF normalized** bytes so `gates/plan-gate` gives the same result on Windows and
on an LF clone.

## Grading groups (tests/test_groups.py)

1. G01 caption cue millisecond boundaries / overlap / Unicode  
2. G02 caption revisions immutable + projection CAS  
3. G03 remix bounds + multi-source DAG cycle  
4. G04 public/followers/close/private + bidirectional blocks across detail/feed/comments/remix  
5. G05 like/save/follow concurrency uniqueness + counter reconcile  
6. G06 comment tombstone + hidden-parent subtree + keyset pagination  
7. G07 scheduled publish/withdraw idempotency (inclusive boundary)  
8. G08 publish+outbox same transaction / Kafka redelivery dedupe  
9. G09 fault injection all-or-nothing (video/outbox/audit points)  
10. G10 legacy MySQL backfill resume (checkpoints) + quarantine + digest verify  
11. G11 freeze / catch-up / digest mismatch refuses cutover / rollback unfreezes legacy  
12. G12 export redaction / account deletion / appeals + audit hash chain tamper detection

## Synthetic data & rights

All rows are generated by `environment/seed/gen_seed.py` with `random.Random(16803)`
and written to `sql/mysql_seed.sql`; every id is `U-L-*`, `V-L-*` or `C-L-*`.
No real personal data, no production dumps, no third-party media. First-party content is
Apache-2.0 with explicit AI training/evaluation/modification/redistribution permission;
third-party packages/images are listed in `THIRD_PARTY.md` and `SBOM.json`. See
`gates/rights` and `proof/A6/rights.json`.

## Known boundaries

- The blind trial (AC5) is a single real model attempt on a snapshot of the skeleton with
  only `instruction.md`; its artifacts and score are preserved (not tuned to pass).
- The cold-start gate proves offline operation with **prebuilt local images**; a fresh
  machine needs one online build to fetch base images and pip/npm packages.
- Mutation testing targets the reference Python modules (source-level single-point
  mutations); 32/32 are killed by the same 12-group suite (full-suite run, fail-fast).
