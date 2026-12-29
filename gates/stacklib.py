"""Shared helpers for the ReelWisp gates: docker compose lifecycle, app overlays, suite parsing."""
import datetime
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
ENV = os.path.join(ROOT, "harbor", "reelwisp", "environment")
TESTS = os.path.join(ROOT, "harbor", "reelwisp", "tests")
SOLUTION = os.path.join(ROOT, "harbor", "reelwisp", "solution", "app")
ENV_APP = os.path.join(ENV, "app")
COMPOSE_FILE = os.path.join(ENV, "compose.yaml")
PROOF = os.path.join(ROOT, "proof")
PROJECT = os.environ.get("REELWISP_PROJECT", "reelwisp16803")

sys.path.insert(0, HERE)
import patchlib  # noqa: E402


def utcnow():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_norm(path):
    """SHA-256 of a text artifact after CRLF -> LF normalization (platform-independent)."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        h.update(fh.read().replace(b"\r\n", b"\n"))
    return h.hexdigest()


def fwd(path):
    return path.replace("\\", "/")


def sh(args, timeout=600, cwd=None):
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout, cwd=cwd, encoding="utf-8", errors="replace")


def compose(*args, override=None, timeout=600):
    cmd = ["docker", "compose", "-f", COMPOSE_FILE]
    if override:
        cmd += ["-f", override]
    cmd += ["-p", PROJECT] + list(args)
    return sh(cmd, timeout=timeout)


def build_app(kind, mutant=None):
    base = os.path.join(HERE, "_build_ref" if kind == "ref" else ("_build_blank" if kind == "blank" else "_build_mut"))
    app = os.path.join(base, "app")
    src = SOLUTION if kind in ("ref", "mut") else ENV_APP
    patchlib.copy_app(src, app)
    if mutant:
        _, by_id, _ = patchlib.load_defs()
        patchlib.apply_ids(app, [mutant], by_id)
    return app


def write_override(app_dir, name="_override.yaml"):
    ov = os.path.join(HERE, name)
    ops = os.path.join(ENV, "ops")
    text = (
        "services:\n"
        "  clipd:\n    volumes:\n"
        "      - \"%s:/srv/app:ro\"\n      - \"%s:/srv/ops:ro\"\n"
        "  threadd:\n    volumes:\n      - \"%s:/srv/app:ro\"\n"
        "  feedd:\n    volumes:\n      - \"%s:/srv/app:ro\"\n"
    ) % (fwd(app_dir), fwd(ops), fwd(app_dir), fwd(app_dir))
    with open(ov, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)
    return ov


def wait_healthy(override=None, timeout=240):
    deadline = time.time() + timeout
    want = {"mysql", "postgres", "kafka", "legacy", "clipd", "threadd", "feedd"}
    last = {}
    while time.time() < deadline:
        try:
            p = compose("ps", "--format", "{{.Service}}|{{.Health}}|{{.State}}", override=override, timeout=60)
        except Exception as exc:
            last = {"ps_retry": str(exc)[:120]}
            time.sleep(4)
            continue
        states = {}
        for line in p.stdout.splitlines():
            parts = line.strip().split("|")
            if len(parts) >= 3:
                states[parts[0]] = parts[1] if parts[1] else parts[2]
        last = states
        if all(states.get(s) == "healthy" for s in want):
            return states
        time.sleep(3)
    raise RuntimeError("stack not healthy: %s" % json.dumps(last))


def reset_stack(override=None, timeout=300):
    compose("down", "-v", "--remove-orphans", override=override, timeout=120)
    p = compose("up", "-d", "--no-build", override=override, timeout=timeout)
    if p.returncode != 0:
        raise RuntimeError("compose up failed: %s %s" % (p.stdout[-2000:], p.stderr[-2000:]))
    return wait_healthy(override=override)


def restart_app(override=None):
    p = compose("restart", "clipd", "threadd", "feedd", override=override, timeout=180)
    if p.returncode != 0:
        raise RuntimeError("restart failed: %s %s" % (p.stdout[-1000:], p.stderr[-1000:]))
    deadline = time.time() + 120
    while time.time() < deadline:
        try:
            q = sh(["docker", "ps", "--format", "{{.Names}}|{{.Status}}"], timeout=30)
            status = {}
            for line in q.stdout.splitlines():
                if "|" in line:
                    name, st = line.split("|", 1)
                    status[name] = st
            svc = {n: st for n, st in status.items() if any(k in n for k in ("-clipd-", "-threadd-", "-feedd-"))}
            if len(svc) >= 3 and all("(healthy)" in st for st in svc.values()):
                return svc
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError("services not healthy after restart")


def run_suite(override=None, fail_fast=False, timeout=420):
    args = ["--profile", "test", "run", "--rm", "--no-deps", "-T", "grader", "pytest", "-v", "-p", "no:cacheprovider", "--tb=no"]
    if fail_fast:
        args.append("-x")
    args.append("/tests")
    started = utcnow()
    t0 = time.time()
    p = compose(*args, override=override, timeout=timeout)
    elapsed = round(time.time() - t0, 2)
    out = (p.stdout or "") + "\n" + (p.stderr or "")
    results = {}
    for line in out.splitlines():
        m = re.search(r"test_(g\d\d)_[A-Za-z0-9_]+\s+(PASSED|FAILED|ERROR)", line)
        if m:
            results[m.group(1).upper()] = m.group(2)
        m2 = re.match(r"^(PASSED|FAILED)\s+test_groups\.py::test_(g\d\d)_", line.strip())
        if m2:
            results[m2.group(2).upper()] = m2.group(1)
    passed = sum(1 for v in results.values() if v == "PASSED")
    failed = sorted(g for g, v in results.items() if v != "PASSED")
    return {
        "returncode": p.returncode,
        "passed": passed,
        "total": 12,
        "groups": results,
        "failed_groups": failed,
        "output": out,
        "started_at_utc": started,
        "finished_at_utc": utcnow(),
        "duration_s": elapsed,
    }


def image_digest(name):
    p = sh(["docker", "image", "inspect", "--format={{.Id}}", name], timeout=30)
    return p.stdout.strip() if p.returncode == 0 else ""


def ensure_proof(*parts):
    path = os.path.join(PROOF, *parts)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    return path
