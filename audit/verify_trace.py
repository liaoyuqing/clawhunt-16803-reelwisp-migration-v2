#!/usr/bin/env python3
"""Recompute the hash chain of proof/A5/trial.jsonl."""
import hashlib
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
TRACE = os.path.join(ROOT, "proof", "A5", "trial.jsonl")
GENESIS = "0" * 64


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def main():
    prev = GENESIS
    records = files = 0
    with open(TRACE, "r", encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            obj = json.loads(line)
            body = canonical({"kind": obj["kind"], "data": obj["data"]})
            h = hashlib.sha256((prev + "|" + body).encode("utf-8")).hexdigest()
            if obj.get("prev_hash") != prev or obj.get("entry_hash") != h:
                print("TRACE_VERIFY_FAILED at record %d" % (records + 1))
                return 1
            prev = h
            records += 1
            if obj["kind"] == "artifact":
                files += 1
    print("TRACE_VERIFY_OK files=%d records=%d" % (files, records))
    return 0


if __name__ == "__main__":
    sys.exit(main())
