"""Require the exact test inventory and prove the policy binary detects a bad answer."""
import json
import xml.etree.ElementTree as ET
from pathlib import Path
import subprocess as sp
import sys

build = Path(sys.argv[1]).resolve()
ctest = ["ctest", "--test-dir", str(build)]
inventory = json.loads(sp.check_output(ctest + ["--show-only=json-v1"]))["tests"]
expected = {"scheduler_policy_test", "model", "redis_integration", "redis_faults", "fencing", "workers"}
if len(inventory) != len(expected) or {t["name"] for t in inventory} != expected:
    sys.exit("Unexpected CTest inventory: " + str(inventory))
report = build / "results.xml"
sp.run(ctest + ["--output-on-failure", "--no-tests=error", "--output-junit", str(report)],
       check=True)
cases = ET.parse(report).findall(".//testcase")
if (len(cases) != len(expected) or {c.get("name") for c in cases} != expected
        or any(c.get("status") != "run" or c.find("skipped") is not None
               or c.find("failure") is not None or c.find("error") is not None for c in cases)):
    sys.exit("Missing, skipped or failed tests in " + str(report))
bad = sp.run([build / "policy_mutant"], capture_output=True, text=True, timeout=5)
print("intentional wrong percentage", bad.returncode, bad.stderr)
if bad.returncode != 1 or "failed:" not in bad.stderr:
    sys.exit("negative control did not detect wrong recovery percentage")
