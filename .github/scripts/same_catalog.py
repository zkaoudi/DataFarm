"""CI check: two dataset folders have the same catalog.json, apart from where and when it was measured.
With --structure, the statistics (rows, selectivities, distinct values, header lines) are not compared either."""
import json
import os
import sys

structure = "--structure" in sys.argv
a, b = [x for x in sys.argv[1:] if x != "--structure"]


def catalog(folder):
    with open(os.path.join(folder, "catalog.json"), encoding="utf-8") as fh:
        c = json.load(fh)
    c.pop("measuredOn", None)
    c.pop("name", None)
    if structure:
        for t in c["tables"]:
            t["rows"] = t["header"] = None
            for f in t["filters"]:
                f["selectivity"] = None
            for g in t["groupFields"]:
                g["distinct"] = None
    return c


if catalog(a) != catalog(b):
    sys.exit(f"{a} vs {b}: catalog.json differs (run python -m datafarm.dataset_setup.add_dataset and commit the result)")
print(f"{a}: catalog.json is up to date")
