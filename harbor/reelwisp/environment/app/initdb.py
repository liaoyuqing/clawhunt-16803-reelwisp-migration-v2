"""Create the PostgreSQL schema and baseline state. Idempotent."""
import json
import time

from .common import GENESIS, pg_connect
from .schema import DDL


def main():
    last = None
    for _ in range(60):
        try:
            conn = pg_connect()
            try:
                for stmt in DDL:
                    conn.execute(stmt)
                conn.execute(
                    "INSERT INTO system_state(key, value) VALUES ('mode', %s) ON CONFLICT (key) DO NOTHING",
                    (json.dumps("legacy"),),
                )
                conn.execute(
                    "INSERT INTO system_state(key, value) VALUES ('legacy_frozen', %s) ON CONFLICT (key) DO NOTHING",
                    (json.dumps(False),),
                )
                conn.execute(
                    "INSERT INTO system_state(key, value) VALUES ('cutover_refused', %s) ON CONFLICT (key) DO NOTHING",
                    (json.dumps(False),),
                )
                conn.execute(
                    "INSERT INTO system_state(key, value) VALUES ('audit_head', %s) ON CONFLICT (key) DO NOTHING",
                    (json.dumps({"seq": 0, "entry_hash": GENESIS, "count": 0}),),
                )
                conn.commit()
            finally:
                conn.close()
            print("DB_READY schema=reelwisp")
            return 0
        except Exception as exc:  # pragma: no cover - startup retry
            last = exc
            time.sleep(2)
    raise SystemExit("initdb failed: %s" % last)


if __name__ == "__main__":
    raise SystemExit(main())
