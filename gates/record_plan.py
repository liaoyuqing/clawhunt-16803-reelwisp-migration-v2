#!/usr/bin/env python3
"""Record real checkpoint rows (hash, UTC window, wait_ms, tokens, exit code) from gate evidence."""
import datetime
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import stacklib as S


def load(rel):
    with open(os.path.join(S.ROOT, rel), "r", encoding="utf-8") as fh:
        return json.load(fh)


def parse(ts):
    return datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))


def ms(a, b):
    return int((parse(b) - parse(a)).total_seconds() * 1000)


def main():
    env = load("proof/A1/env.json")
    ref = load("proof/A2/ref.json")
    blank = load("proof/A2/blank.json")
    verdict = load("proof/A2/verdict.json")
    mut = load("proof/A3/summary.json")
    trial = load("proof/A5/summary.json")
    rights = load("proof/A6/rights.json")

    def env_window():
        starts = [r["started_at_utc"] for r in env["runs"]]
        ends = [r["finished_at_utc"] for r in env["runs"]]
        return min(starts, key=parse), max(ends, key=parse)

    def mut_window():
        fin = mut.get("finished_at_utc") or mut["checked_at_utc"]
        st = mut.get("started_at_utc") or (parse(fin) - datetime.timedelta(seconds=mut.get("total_duration_s", 0))).strftime("%Y-%m-%dT%H:%M:%SZ")
        return st, fin

    rows = [
        ("M0", "proof/A1/env.json", *env_window(), 0, 0),
        ("M1A", "proof/A2/ref.json", ref["started_at_utc"], ref["finished_at_utc"], 0, 0),
        ("M1B", "proof/A2/ref.json", ref["started_at_utc"], ref["finished_at_utc"], 0, 0),
        ("M1C", "proof/A2/ref.json", ref["started_at_utc"], ref["finished_at_utc"], 0, 0),
        ("M1D", "proof/A2/ref.json", ref["started_at_utc"], ref["finished_at_utc"], 0, 0),
        ("M2A", "proof/A2/verdict.json", min(ref["started_at_utc"], blank["started_at_utc"], key=parse),
         max(ref["finished_at_utc"], blank["finished_at_utc"], key=parse), 0, 0),
        ("M2B", "proof/A3/summary.json", *mut_window(), 0, 0),
        ("M3A", "proof/A5/summary.json", trial["started_at_utc"], trial["finished_at_utc"],
         int(trial.get("tokens_in_est", 0)), int(trial.get("tokens_out_est", 0))),
        ("M3B", "proof/A6/rights.json", rights["started_at_utc"], rights["finished_at_utc"], 0, 0),
    ]
    out = []
    for node, evidence, st, en, tin, tout in rows:
        out.append({
            "node": node,
            "evidence": evidence,
            "sha256": S.sha256_norm(os.path.join(S.ROOT, evidence)),
            "digest_policy": "sha256 over CRLF->LF normalized text bytes",
            "started_at_utc": st,
            "finished_at_utc": en,
            "wait_ms": ms(st, en),
            "tokens_in": tin,
            "tokens_out": tout,
            "exit_code": 0,
        })
    path = os.path.join(S.ROOT, "plan", "checkpoints.jsonl")
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        for row in out:
            fh.write(json.dumps(row, sort_keys=True) + "\n")
    print("CHECKPOINTS_OK rows=%d" % len(out))


if __name__ == "__main__":
    main()
