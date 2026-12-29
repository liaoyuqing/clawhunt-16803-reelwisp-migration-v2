import os, sys, tempfile, shutil, hashlib
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import patchlib
MUTANTS, BY_ID, SKELETON_IDS = patchlib.load_defs()
ok = 0
for m in MUTANTS:
    with tempfile.TemporaryDirectory() as td:
        patchlib.copy_app(patchlib.SOLUTION, td)
        patchlib.apply_ids(td, [m["id"]], BY_ID)
        ok += 1
print("MUTANT_DEFS_OK", ok)
