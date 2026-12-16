"""Count requests, errors, retries and waits from logs/pipeline.log (numbers for REPORT.md).

Usage:  python src/log_stats.py
Only GET lines are counted as requests, so a retried error is not counted twice
(each retried error also writes a RETRY line with the same status).
"""
import re
from collections import Counter

from extract import LOG_FILE

gets, retries, waits = Counter(), 0, []
give_ups = extract_done = 0
for line in LOG_FILE.read_text(encoding="utf-8").splitlines():
    if "GET date=" in line:
        m = re.search(r"status=(\w+)", line)
        gets[m.group(1) if m else "?"] += 1
    elif "RETRY" in line:
        retries += 1
        w = re.search(r"wait=([0-9.]+)s", line)
        if w:
            waits.append((float(w.group(1)), line))
    elif "GIVE_UP" in line:
        give_ups += 1
    elif "EXTRACT_DONE" in line:
        extract_done += 1

total = sum(gets.values())
errors = total - gets["200"]
print(f"log file              : {LOG_FILE}")
print(f"total requests (GET)  : {total}")
for status, n in sorted(gets.items()):
    print(f"  status {status:<5}       : {n}")
print(f"failed requests       : {errors} ({100 * errors / total:.1f}%)" if total else "failed requests: 0")
print(f"retries (RETRY lines) : {retries}")
print(f"errors not retried    : {errors - retries}  (runs before retry was added, or GIVE_UP)")
print(f"GIVE_UP               : {give_ups}")
print(f"successful extracts   : {extract_done}")
if waits:
    w, line = max(waits)
    print(f"longest wait          : {w:.2f} s")
    print(f"  line: {line}")
