#!/usr/bin/env python3
"""Run the test suite. No pytest, no dev dependencies — `python3 tests/run.py`.

Each test file stubs every upstream HTTP call, so nothing here talks to Sonarr, qB or
Prowlarr; they are safe to run against a live deployment's checkout.
"""
import pathlib, subprocess, sys

HERE = pathlib.Path(__file__).resolve().parent
failed = []
for path in sorted(HERE.glob("test_*.py")):
    print(f"== {path.name}")
    if subprocess.run([sys.executable, str(path)]).returncode:
        failed.append(path.name)

print(("FAILED: " + ", ".join(failed)) if failed else "all tests passed")
sys.exit(1 if failed else 0)
