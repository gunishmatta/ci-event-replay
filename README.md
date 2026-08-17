# ci-event-replay

Reconstruct the final state of a CI system from its runners' append-only event
log after the dashboard database was lost.

## Overview

The agent is given, under `/app/data`:

- `pipelines/*.yaml`: one config per pipeline (stages; per-job `stage`, `needs`,
  `allow_failure`, `retry`).
- `events.jsonl`: the append-only runner event log in arrival order
  (`pipeline_created`, `job_started`, `job_finished`, `jobs_rerun`,
  `pipeline_canceled`).
- `runners.json`: each runner's billing `class`.
- `invoices.json`: authoritative total billed minutes for a set of already-closed
  pipelines (the reference set the pricing rule is recovered from).
- `dashboard_snapshot.json`: a **stale** cache of the old dashboard, truthful as
  of an earlier cut but predating the log's later re-runs and cancellations.

It must write `/app/report.json`: for every pipeline, its final status and
billable minutes, and for every job its final status and completed-attempt count.

## Why it's hard

The status reconstruction is disclosed and only moderately hard: resolve each
pipeline over its whole history (a job's final outcome is its **highest-numbered
attempt**, not the latest by clock-skewed timestamp or arrival order; a
`jobs_rerun` revives previously-skipped jobs; a failed `allow_failure` job still
**blocks its dependents**; cancellation spares already-running jobs; status
follows `canceled > failed > success`), deduplicating events on `(runner, seq)`
even when later redeliveries carry stale payload fields.
A stale dashboard snapshot lures a solver that validates against it.

The real crux is **billing**, and neither the duration bands nor the numeric
rate card are disclosed. The per-attempt price is not the obvious "one minute per
started minute": the old provider charged from a hidden table keyed by runner
class and contiguous duration bands whose boundaries fall on 30-second metering
marks. The agent must **reverse-engineer** both the banding and the table from
`invoices.json`. The reference invoices are deliberately mixed: each closed
pipeline combines several classes and duration bands, so no invoice isolates one
table entry. A hasty solver can fit simpler linear, started-minute, or fixed-band
rules to many examples, but the full invoice set only balances under the real
non-linear banded rate card. Reconciling the full system of invoice totals
determines the billable totals for the held-out pipelines under that model.
Grading is exact-match over ~170 pipelines, so any single mishandled pipeline
fails.

## Environment

Single image (`task/environment/Dockerfile`) from the pinned `python:3.13-slim`
base, with `PyYAML`, `pytest`, and `pytest-json-ctrf` baked in. Input data is
copied to `/app/data`; the agent writes `/app/report.json`.

## Solution & provenance

- `task/solution/gen_data.py` deterministically generates the fixtures
  (`environment/data/*`) and derives the ground truth by running the reference
  replay over them, so no expected value is hand-entered. Re-run with
  `python3 task/solution/gen_data.py --out task/environment/data --expected task/tests/expected_report.json`.
- `task/solution/replay.py` is the reference (oracle) implementation, driven by
  `task/solution/solve.sh`.

## Verification

`task/tests/test_outputs.py` compares the agent's `/app/report.json` against the
protected ground truth (`tests/expected_report.json`, supplied only at verify
time) with atomic, per-requirement tests: schema/enums/integer types, pipeline
and job set membership, and exact-match on job status, attempt counts, pipeline
status, and billable minutes. Every graded value is an enum string or an exact
integer, so there are no tolerances. Verified locally: oracle scores `1.0`, nop
scores `0.0`.
