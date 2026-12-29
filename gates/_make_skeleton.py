"""Regenerate harbor/reelwisp/environment/app from the reference solution plus the skeleton defects."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import patchlib

MUTANTS, BY_ID, SKELETON_IDS = patchlib.load_defs()
patchlib.copy_app(patchlib.SOLUTION, patchlib.ENV_APP)
applied = patchlib.apply_ids(patchlib.ENV_APP, SKELETON_IDS, BY_ID)
print("SKELETON_OK defects=%d" % len(applied))
