"""Apply single-point mutations to a copy of the reference app."""
import importlib.util
import os
import py_compile
import shutil

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
SOLUTION = os.path.join(ROOT, "harbor", "reelwisp", "solution", "app")
ENV_APP = os.path.join(ROOT, "harbor", "reelwisp", "environment", "app")


def load_defs():
    spec = importlib.util.spec_from_file_location("reelwisp_mutants", os.path.join(HERE, "mutants.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.MUTANTS, mod.BY_ID, mod.SKELETON_IDS


def copy_app(src, dst):
    if os.path.exists(dst):
        shutil.rmtree(dst)
    os.makedirs(dst)
    for name in sorted(os.listdir(src)):
        if name.endswith(".py"):
            shutil.copy2(os.path.join(src, name), os.path.join(dst, name))
    py_compile.compile(os.path.join(dst, "common.py"), doraise=True)


def compile_dir(app_dir):
    for name in sorted(os.listdir(app_dir)):
        if name.endswith(".py"):
            py_compile.compile(os.path.join(app_dir, name), doraise=True)


def apply_ids(app_dir, ids, by_id):
    applied = []
    for mid in ids:
        m = by_id[mid]
        path = os.path.join(app_dir, m["file"])
        with open(path, "r", encoding="utf-8") as fh:
            text = fh.read()
        count = text.count(m["old"])
        if count != 1:
            raise RuntimeError("mutation %s matched %d times in %s" % (mid, count, m["file"]))
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text.replace(m["old"], m["new"], 1))
        applied.append(mid)
    compile_dir(app_dir)
    return applied
