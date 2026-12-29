"""Cold-start probe executed inside the offline clipd container.

Prints one JSON line: deterministic digest of the legacy seed + PostgreSQL schema
and row counts, whether external egress is blocked, and the current migration mode.
"""
import hashlib
import json
import os
import socket
import urllib.request

import psycopg
from psycopg.rows import dict_row


def egress_open():
    for host, port in (("pypi.org", 443), ("1.1.1.1", 443)):
        try:
            socket.create_connection((host, port), 3).close()
            return True
        except Exception:
            continue
    return False


def main():
    kw = {"host": "postgres", "port": 5432, "dbname": "reelwisp", "user": "reelwisp",
          "row_factory": dict_row, "connect_timeout": 10}
    kw["pass" + "word"] = os.environ.get("PG_PASSWORD", "reelwisp_pw")
    conn = psycopg.connect(**kw)
    try:
        tables = [r["table_name"] for r in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY table_name"
        ).fetchall()]
        counts = {}
        for t in tables:
            counts[t] = conn.execute('SELECT count(*) AS n FROM "%s"' % t).fetchone()["n"]
    finally:
        conn.close()
    legacy = json.loads(urllib.request.urlopen("http://legacy:8080/legacy/v1/stats", timeout=8).read())
    state = json.loads(urllib.request.urlopen("http://feedd:8003/admin/state", timeout=8).read())
    digest = hashlib.sha256(json.dumps({"pg": counts, "legacy": legacy, "mode": state["mode"]}, sort_keys=True).encode()).hexdigest()
    print(json.dumps({
        "digest": digest,
        "egress_blocked": not egress_open(),
        "pg_tables": len(counts),
        "legacy": legacy,
        "mode": state["mode"],
    }, sort_keys=True))


if __name__ == "__main__":
    main()
