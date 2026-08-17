#!/bin/bash
# Reference (Oracle) solution. The evaluation harness mounts solution/ at
# /solution and runs this.
# Reconstructs the final pipeline/job states from /app/data and writes the report
# to /app/report.json by genuine computation (see solution/replay.py).
set -euo pipefail

python3 /solution/replay.py /app/data /app/report.json
