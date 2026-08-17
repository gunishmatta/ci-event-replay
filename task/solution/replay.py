#!/usr/bin/env python3
"""Reconstruct final CI pipeline state from the runner event log.

Reads the pipeline configs and the append-only event log, resolves every
pipeline and job to its final state, and writes the report. This is the
reference (oracle) implementation: it derives every value by computation from
the shipped inputs, never from any stored answer.

Two things a naive pass gets wrong:
  * a job's final outcome is its highest-numbered *attempt*, resolved over the
    whole history (a late manual re-run revives earlier-skipped jobs), and a
    failed job blocks its dependents even when allow_failure is set;
  * billing does NOT follow the obvious "one minute per started minute" rule.
    The provider's per-attempt price is a hidden rate card keyed by runner class
    and a duration band; the band boundaries and exact card are recovered here
    from the reference invoices, then applied to every pipeline.
"""
import glob
import json
import math
import os
import sys
from itertools import combinations

import yaml

DATA_DIR = "/app/data"
OUT_PATH = "/app/report.json"

BLOCKING = {"failed", "skipped", "canceled"}


def load_pipelines(data_dir):
    """Return {pipeline_id: config dict} from data/pipelines/*.yaml."""
    pipelines = {}
    for path in sorted(glob.glob(os.path.join(data_dir, "pipelines", "*.yaml"))):
        with open(path) as fh:
            cfg = yaml.safe_load(fh)
        pipelines[cfg["pipeline"]] = cfg
    return pipelines


def load_events(data_dir):
    """Read events.jsonl in arrival order, deduped on (runner, seq).

    The first arrival of a (runner, seq) pair wins; later duplicates are dropped.
    """
    seen = set()
    events = []
    with open(os.path.join(data_dir, "events.jsonl")) as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            ev = json.loads(line)
            key = (ev["runner"], ev["seq"])
            if key in seen:
                continue
            seen.add(key)
            events.append(ev)
    return events


def load_runner_class(data_dir):
    """Return {runner_id: class_label} from data/runners.json."""
    with open(os.path.join(data_dir, "runners.json")) as fh:
        reg = json.load(fh)
    return {r: info["class"] for r, info in reg.items()}


def load_invoices(data_dir):
    """Return {pipeline_id: authoritative billed minutes} from data/invoices.json."""
    with open(os.path.join(data_dir, "invoices.json")) as fh:
        return json.load(fh)["invoices"]


def topo_order(jobs):
    """Job names ordered so every job follows the jobs it needs."""
    order = []
    placed = set()

    def visit(name, stack):
        if name in placed or name in stack:
            return
        stack.add(name)
        for dep in jobs[name].get("needs") or []:
            if dep in jobs:
                visit(dep, stack)
        stack.discard(name)
        placed.add(name)
        order.append(name)

    for name in jobs:
        visit(name, set())
    return order


def resolve_pipeline(cfg, events):
    """Return (pipeline_status, {job: {status, attempts}}, completed_attempts).

    completed_attempts is a list of (duration_sec, runner) over every completed
    attempt of every job in the pipeline, used later for billing.
    """
    jobs = cfg["jobs"]

    # Completed attempts per job: {job: {attempt: (outcome, duration, runner)}}.
    completed = {name: {} for name in jobs}
    canceled = False
    for ev in events:
        t = ev["type"]
        if t == "job_finished":
            job = ev["job"]
            if job in completed:
                completed[job][ev["attempt"]] = (
                    ev["outcome"], ev["duration_sec"], ev["runner"])
        elif t == "pipeline_canceled":
            canceled = True

    job_status = {}
    job_attempts = {}
    billable_attempts = []

    for name in topo_order(jobs):
        attempts = completed[name]
        if attempts:
            last = max(attempts)
            job_status[name] = attempts[last][0]
            job_attempts[name] = len(attempts)
            for _outcome, dur, runner in attempts.values():
                billable_attempts.append((dur, runner))
        else:
            needs = jobs[name].get("needs") or []
            if any(job_status.get(dep) in BLOCKING for dep in needs):
                job_status[name] = "skipped"
            elif canceled:
                job_status[name] = "canceled"
            else:
                job_status[name] = "skipped"
            job_attempts[name] = 0

    if any(s == "canceled" for s in job_status.values()):
        pipeline_status = "canceled"
    elif any(
        job_status[name] == "failed" and not jobs[name].get("allow_failure", False)
        for name in jobs
    ):
        pipeline_status = "failed"
    else:
        pipeline_status = "success"

    jobs_out = {
        name: {"status": job_status[name], "attempts": job_attempts[name]}
        for name in jobs
    }
    return pipeline_status, jobs_out, billable_attempts


METERING_STEP_SECONDS = 30
MIN_BANDS = 4
MAX_BANDS = 8


def bucket_for_edges(dur, edges):
    for bucket, max_seconds in enumerate(edges, start=1):
        if dur <= max_seconds:
            return bucket
    raise ValueError(f"duration {dur} exceeds candidate billing bands {edges}")


def billing_key(dur, runner, runner_class, edges):
    """Billing dimensions under a candidate duration-band model."""
    return (runner_class[runner], bucket_for_edges(dur, edges))


def solve_linear_system(rows, totals, variables):
    """Return the unique integer solution for rows * variables = totals."""
    width = len(variables)
    matrix = [
        [float(v) for v in row] + [float(total)]
        for row, total in zip(rows, totals)
    ]

    pivot_cols = []
    pivot_row = 0
    eps = 1e-9
    for col in range(width):
        found = None
        for r in range(pivot_row, len(matrix)):
            if abs(matrix[r][col]) > eps:
                found = r
                break
        if found is None:
            continue

        matrix[pivot_row], matrix[found] = matrix[found], matrix[pivot_row]
        scale = matrix[pivot_row][col]
        matrix[pivot_row] = [v / scale for v in matrix[pivot_row]]

        for r in range(len(matrix)):
            if r == pivot_row or abs(matrix[r][col]) <= eps:
                continue
            factor = matrix[r][col]
            matrix[r] = [
                cur - factor * piv
                for cur, piv in zip(matrix[r], matrix[pivot_row])
            ]

        pivot_cols.append(col)
        pivot_row += 1
        if pivot_row == len(matrix):
            break

    for row in matrix:
        if all(abs(v) <= eps for v in row[:width]) and abs(row[-1]) > eps:
            raise AssertionError("reference invoices are inconsistent")
    assert len(pivot_cols) == width, (
        f"pricing rate card is underdetermined: rank {len(pivot_cols)} "
        f"for {width} buckets")

    solution = [None] * width
    for r, col in enumerate(pivot_cols):
        value = matrix[r][-1]
        rounded = round(value)
        assert abs(value - rounded) <= 1e-7 and rounded > 0, (
            f"non-integer or non-positive rate for {variables[col]}: {value}")
        solution[col] = int(rounded)

    card = dict(zip(variables, solution))
    assert all(
        sum(row[i] * solution[i] for i in range(width)) == total
        for row, total in zip(rows, totals)
    ), "rounded rate card does not exactly reproduce invoices"
    return card


def candidate_edges(max_duration):
    max_edge = int(math.ceil(max_duration / METERING_STEP_SECONDS) * METERING_STEP_SECONDS)
    possible = list(range(METERING_STEP_SECONDS, max_edge, METERING_STEP_SECONDS))
    for bands in range(MIN_BANDS, MAX_BANDS + 1):
        for cuts in combinations(possible, bands - 1):
            yield tuple(cuts + (max_edge,))


def bill_with_candidate(pid, attempts_by_pid, runner_class, edges, rate_card):
    return sum(
        rate_card[billing_key(dur, runner, runner_class, edges)]
        for dur, runner in attempts_by_pid[pid]
    )


def recover_pricing(invoices, attempts_by_pid, runner_class):
    """Recover the hidden duration-band boundaries and class-specific rate card."""
    classes = sorted(set(runner_class.values()))
    max_duration = max(dur for attempts in attempts_by_pid.values() for dur, _ in attempts)
    candidates = []

    for edges in candidate_edges(max_duration):
        variables = [(cls, bucket) for cls in classes for bucket in range(1, len(edges) + 1)]
        idx = {key: i for i, key in enumerate(variables)}
        invoiced_variables = set()
        rows = []
        totals = []

        for pid, total in sorted(invoices.items()):
            row = [0] * len(variables)
            for dur, runner in attempts_by_pid[pid]:
                key = billing_key(dur, runner, runner_class, edges)
                row[idx[key]] += 1
                invoiced_variables.add(key)
            rows.append(row)
            totals.append(total)

        if set(variables) - invoiced_variables:
            continue

        try:
            card = solve_linear_system(rows, totals, variables)
        except AssertionError:
            continue

        if any(
            card[(cls, bucket)] >= card[(cls, bucket + 1)]
            for cls in classes
            for bucket in range(1, len(edges))
        ):
            continue

        bill_vector = tuple(
            bill_with_candidate(pid, attempts_by_pid, runner_class, edges, card)
            for pid in sorted(attempts_by_pid)
        )
        candidates.append((edges, card, bill_vector))

    assert candidates, "no duration-band rate card reproduces the invoices"
    bill_vectors = {candidate[2] for candidate in candidates}
    assert len(bill_vectors) == 1, (
        f"pricing model is ambiguous across shipped pipelines: "
        f"{len(bill_vectors)} distinct bill vectors")
    return candidates[0][0], candidates[0][1]


def bill_pipeline(attempts, pricing, runner_class):
    edges, rate_card = pricing
    return sum(
        rate_card[billing_key(dur, runner, runner_class, edges)]
        for dur, runner in attempts
    )


def build_report(data_dir):
    pipelines = load_pipelines(data_dir)
    events = load_events(data_dir)
    runner_class = load_runner_class(data_dir)
    invoices = load_invoices(data_dir)

    by_pipeline = {pid: [] for pid in pipelines}
    for ev in events:
        pid = ev.get("pipeline")
        if pid in by_pipeline:
            by_pipeline[pid].append(ev)

    status = {}
    jobs_out = {}
    attempts_by_pid = {}
    for pid, cfg in pipelines.items():
        s, jo, atts = resolve_pipeline(cfg, by_pipeline[pid])
        status[pid] = s
        jobs_out[pid] = jo
        attempts_by_pid[pid] = atts

    pricing = recover_pricing(invoices, attempts_by_pid, runner_class)

    report = {"pipelines": {}}
    for pid in pipelines:
        report["pipelines"][pid] = {
            "status": status[pid],
            "billable_minutes": bill_pipeline(
                attempts_by_pid[pid], pricing, runner_class),
            "jobs": jobs_out[pid],
        }
    return report


def main():
    data_dir = sys.argv[1] if len(sys.argv) > 1 else DATA_DIR
    out_path = sys.argv[2] if len(sys.argv) > 2 else OUT_PATH
    report = build_report(data_dir)
    with open(out_path, "w") as fh:
        json.dump(report, fh, indent=2, sort_keys=True)
        fh.write("\n")


if __name__ == "__main__":
    main()
