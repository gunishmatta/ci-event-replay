#!/usr/bin/env python3
"""Generate the synthetic CI event-log fixtures for the task.

Produces, under an output directory:
  pipelines/*.yaml          one config per pipeline
  events.jsonl              the append-only runner event log (arrival order)
  dashboard_snapshot.json   a stale dashboard cache taken partway through

and, separately, the ground-truth report (written next to --expected) by
running the reference replay over the generated data.

All randomness is seeded, so the fixtures are byte-stable across runs. The
generator plants three kinds of held-out difficulty that a naive streaming
replay gets wrong while a whole-history resolve gets right:
  * retries whose later attempt has an *earlier* timestamp and an earlier
    position in the file than the original (skewed runner clocks + reordered
    delivery), so only the `attempt` number is reliable;
  * duplicate redeliveries whose later payload fields are stale, so only the
    first `(runner, seq)` occurrence is authoritative;
  * manual re-runs that revive jobs an early pass marked skipped;
  * failed allow_failure jobs that still block their dependents.
The dashboard snapshot is truthful as of its cut but predates the re-runs and
cancellations, so validating against it confirms the wrong (early) answer.
"""
import argparse
import json
import math
import os
import random
from fractions import Fraction

# Runner clock skews in seconds (some runners are minutes behind / ahead).
RUNNER_SKEW = {
    "runner-0": 0,
    "runner-1": 6,
    "runner-2": -185,
    "runner-3": 15,
    "runner-4": -320,
    "runner-5": 4,
    "runner-6": -75,
    "runner-7": 260,
}
RUNNERS = list(RUNNER_SKEW)
BASE_EPOCH = 1_740_000_000  # fixed wall-clock origin (2025-02-19T...Z)

# Runner billing class. The rate card below is the provider's *undisclosed*
# pricing rule; the agent must recover it from shipped reference invoices, so the
# numeric costs never appear in the task inputs.
RUNNER_CLASS = {
    "runner-0": "standard",
    "runner-1": "premium",
    "runner-2": "standard",
    "runner-3": "standard",
    "runner-4": "burst",
    "runner-5": "premium",
    "runner-6": "standard",
    "runner-7": "burst",
}
BILLING_TABLE_TRUE = {
    # Attempt cost by hidden duration band, deliberately non-linear. The
    # invoices mix many buckets/classes together so no single value is readable
    # from one closed pipeline.
    "burst": {
        1: 8, 2: 14, 3: 23, 4: 35, 5: 52, 6: 76,
    },
    "premium": {
        1: 6, 2: 9, 3: 15, 4: 24, 5: 37, 6: 55,
    },
    "standard": {
        1: 3, 2: 5, 3: 8, 4: 13, 5: 21, 6: 34,
    },
}
BUCKET_MAX_SECONDS_TRUE = [30, 90, 180, 300, 450, 600]


def duration_bucket(dur):
    for bucket, max_seconds in enumerate(BUCKET_MAX_SECONDS_TRUE, start=1):
        if dur <= max_seconds:
            return bucket
    raise ValueError(f"duration outside generated billing bands: {dur}")


def true_attempt_cost(dur, runner):
    return BILLING_TABLE_TRUE[RUNNER_CLASS[runner]][duration_bucket(dur)]


def iso(epoch):
    import datetime

    return (
        datetime.datetime.utcfromtimestamp(int(epoch))
        .replace(microsecond=0)
        .isoformat()
        + "Z"
    )


class Log:
    """Accumulates events with explicit causal / arrival control."""

    def __init__(self):
        self.events = []  # each: dict of fields + _runner,_causal,_arrival,_late

    def add(self, runner, causal, fields, arrival=None, late=False):
        ev = dict(fields)
        ev["_runner"] = runner
        ev["_causal"] = causal
        ev["_arrival"] = causal if arrival is None else arrival
        ev["_late"] = late
        self.events.append(ev)
        return ev

    def finalize(self):
        """Assign per-runner monotonic seq and produce arrival-ordered lines."""
        # seq: per runner, increasing in causal order.
        by_runner = {}
        for ev in self.events:
            by_runner.setdefault(ev["_runner"], []).append(ev)
        for runner, evs in by_runner.items():
            evs.sort(key=lambda e: e["_causal"])
            for i, ev in enumerate(evs, start=1):
                ev["seq"] = i
                ev["runner"] = runner
                ev["ts"] = iso(BASE_EPOCH + ev["_causal"] + RUNNER_SKEW[runner])
        # arrival order = file order.
        ordered = sorted(self.events, key=lambda e: (e["_arrival"], e["_causal"]))
        return ordered


def public_fields(ev):
    return {k: v for k, v in ev.items() if not k.startswith("_")}


def make_config(pid, jobs):
    """jobs: list of (name, stage, needs, allow_failure, retry)."""
    return {
        "pipeline": pid,
        "stages": list(dict.fromkeys(j[1] for j in jobs)),
        "jobs": {
            name: {
                "stage": stage,
                "needs": list(needs),
                "allow_failure": bool(af),
                "retry": int(retry),
            }
            for (name, stage, needs, af, retry) in jobs
        },
    }


def emit_attempt(log, runner, causal, pid, job, attempt, outcome, dur, arrival=None,
                 late=False):
    log.add(runner, causal, {
        "type": "job_started", "pipeline": pid, "job": job, "attempt": attempt,
    }, arrival=None if arrival is None else arrival - 0.1, late=late)
    log.add(runner, causal + 0.5, {
        "type": "job_finished", "pipeline": pid, "job": job, "attempt": attempt,
        "outcome": outcome, "duration_sec": dur,
    }, arrival=arrival, late=late)


def build():
    rnd = random.Random(20240717)
    log = Log()
    configs = []
    invoices = {}  # {pid: true billed minutes} for the reference (closed) pipelines

    RUNNERS_BY_CLASS = {
        cls: [r for r in RUNNERS if RUNNER_CLASS[r] == cls]
        for cls in sorted(set(RUNNER_CLASS.values()))
    }
    STD = RUNNERS_BY_CLASS["standard"]

    def rr():
        return rnd.choice(RUNNERS)

    def dur():
        return rnd.randint(20, 600)

    pidx = 0

    def base():
        return pidx * 1000 + 100

    # ---- Archetype builders ---------------------------------------------
    def linear_success(retry_map=None):
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("test", "test", ["build"], False, 2),
            ("deploy", "deploy", ["test"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        emit_attempt(log, r, c, pid, "build", 1, "success", dur())
        emit_attempt(log, r, c + 5, pid, "test", 1, "success", dur())
        emit_attempt(log, r, c + 10, pid, "deploy", 1, "success", dur())
        log.add(r, base() - 1, {"type": "pipeline_created", "pipeline": pid})
        return pid

    def diamond_success():
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("lint", "test", ["build"], False, 0),
            ("unit", "test", ["build"], False, 1),
            ("deploy", "deploy", ["lint", "unit"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        log.add(r, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r, c, pid, "build", 1, "success", dur())
        emit_attempt(log, rr(), c + 5, pid, "lint", 1, "success", dur())
        emit_attempt(log, rr(), c + 6, pid, "unit", 1, "success", dur())
        emit_attempt(log, r, c + 12, pid, "deploy", 1, "success", dur())
        return pid

    def retry_success_friendly(dup=False):
        # Auto-retry that succeeds; all attempts on ONE runner -> timestamp and
        # arrival order match attempt order (no inversion). Streaming gets it.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("test", "test", ["build"], False, 2),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        log.add(r, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r, c, pid, "build", 1, "success", dur())
        emit_attempt(log, r, c + 5, pid, "test", 1, "failed", dur())
        emit_attempt(log, r, c + 9, pid, "test", 2, "success", dur())
        if dup:
            # Redelivery of the successful finish with stale payload fields. The
            # `(runner, seq)` identity is authoritative; keeping this later copy
            # would incorrectly flip the final job status.
            fin = None
            for ev in log.events:
                if ev.get("job") == "test" and ev.get("attempt") == 2 \
                        and ev["type"] == "job_finished" and ev["pipeline"] == pid:
                    fin = ev
            log.add(r, fin["_causal"], dict(
                type="job_finished", pipeline=pid, job="test", attempt=2,
                outcome="failed", duration_sec=None), arrival=c + 30)
            # patch the duplicate's duration + seq to match original at finalize:
            log.events[-1]["_dup_of"] = ("test", 2)
        return pid

    def retry_exhaust():
        # Auto-retry exhausts -> job failed, downstream skipped, pipeline failed.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("test", "test", ["build"], False, 2),
            ("deploy", "deploy", ["test"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        log.add(r, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r, c, pid, "build", 1, "success", dur())
        emit_attempt(log, r, c + 5, pid, "test", 1, "failed", dur())
        emit_attempt(log, r, c + 9, pid, "test", 2, "failed", dur())
        emit_attempt(log, r, c + 13, pid, "test", 3, "failed", dur())
        # deploy never runs (needs test which failed) -> skipped.
        return pid

    def retry_success_inverted():
        # CRUX (ordering): the retry runs on a *behind-clock* runner and its
        # events are delivered before the original's -> both timestamp-order and
        # file-order pick the FAILED first attempt. Only `attempt` is reliable.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("test", "test", ["build"], False, 2),
            ("deploy", "deploy", ["test"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r0 = "runner-0"
        rb = rnd.choice(["runner-2", "runner-4", "runner-6"])  # behind clock
        c = base()
        log.add(r0, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r0, c, pid, "build", 1, "success", dur())
        # attempt 1 fails, on runner-0, arrives late
        emit_attempt(log, r0, c + 8, pid, "test", 1, "failed", dur(),
                     arrival=c + 20)
        # attempt 2 succeeds, on behind-clock runner, arrives early
        emit_attempt(log, rb, c + 12, pid, "test", 2, "success", dur(),
                     arrival=c + 6)
        emit_attempt(log, r0, c + 25, pid, "deploy", 1, "success", dur())
        return pid

    def allow_failure_blocks():
        # CRUX: allow_failure job fails -> does NOT fail the pipeline, but its
        # dependent is still skipped. Pipeline ends success.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("flaky", "test", ["build"], True, 0),   # allow_failure
            ("report", "test", ["flaky"], False, 0),  # needs flaky
            ("unit", "test", ["build"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        log.add(r, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r, c, pid, "build", 1, "success", dur())
        emit_attempt(log, rr(), c + 5, pid, "flaky", 1, "failed", dur())
        emit_attempt(log, rr(), c + 6, pid, "unit", 1, "success", dur())
        # report never runs (needs flaky which failed) -> skipped.
        return pid

    def rerun_resurrection():
        # CRUX (whole-history): build fails, test+deploy skipped, pipeline
        # settles failed; a late jobs_rerun revives build, which succeeds, then
        # test and deploy run and succeed. Final pipeline = success.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("test", "test", ["build"], False, 0),
            ("deploy", "deploy", ["test"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        log.add(r, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r, c, pid, "build", 1, "failed", dur())
        # test + deploy skipped in the first wave (no events yet).
        # ---- late manual re-run ----
        rr_runner = rr()
        log.add(rr_runner, c + 40, {
            "type": "jobs_rerun", "pipeline": pid, "jobs": ["build"],
        }, late=True)
        emit_attempt(log, rr(), c + 44, pid, "build", 2, "success", dur(),
                     late=True)
        emit_attempt(log, rr(), c + 50, pid, "test", 1, "success", dur(),
                     late=True)
        emit_attempt(log, rr(), c + 56, pid, "deploy", 1, "success", dur(),
                     late=True)
        return pid

    def cancel_race():
        # CRUX: pipeline canceled while some jobs run. Running jobs finish and
        # count; queued jobs are canceled. Pipeline = canceled.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("test", "test", ["build"], False, 0),
            ("deploy", "deploy", ["test"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        log.add(r, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r, c, pid, "build", 1, "success", dur())
        # test is running at snapshot; its finish is late (after cancel arrives).
        log.add(r, c + 5, {
            "type": "job_started", "pipeline": pid, "job": "test", "attempt": 1,
        })
        log.add(rr(), c + 20, {"type": "pipeline_canceled", "pipeline": pid},
                late=True)
        log.add(r, c + 9, {
            "type": "job_finished", "pipeline": pid, "job": "test", "attempt": 1,
            "outcome": "success", "duration_sec": dur(),
        }, arrival=c + 24, late=True)
        # deploy was queued -> canceled (no events).
        return pid

    def combo_rerun_allow_failure():
        # CRUX combo: allow_failure job fails and blocks dependent (skipped),
        # then a re-run of the allow_failure job succeeds, reviving the dependent.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("flaky", "test", ["build"], True, 0),
            ("report", "deploy", ["flaky"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        log.add(r, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r, c, pid, "build", 1, "success", dur())
        emit_attempt(log, rr(), c + 5, pid, "flaky", 1, "failed", dur())
        # report skipped in first wave.
        log.add(rr(), c + 40, {
            "type": "jobs_rerun", "pipeline": pid, "jobs": ["flaky"],
        }, late=True)
        emit_attempt(log, rr(), c + 44, pid, "flaky", 2, "success", dur(),
                     late=True)
        emit_attempt(log, rr(), c + 50, pid, "report", 1, "success", dur(),
                     late=True)
        return pid

    def combo_rerun_partial():
        # CRUX combo: re-run listed but the revived job never restarts before the
        # log ends -> it retains its last completed (failed) attempt; dependent
        # stays skipped; pipeline stays failed.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("test", "test", ["build"], False, 1),
            ("deploy", "deploy", ["test"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        log.add(r, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r, c, pid, "build", 1, "success", dur())
        emit_attempt(log, r, c + 5, pid, "test", 1, "failed", dur())
        emit_attempt(log, r, c + 9, pid, "test", 2, "failed", dur())
        # re-run requested but no further test events (never restarts).
        log.add(rr(), c + 40, {
            "type": "jobs_rerun", "pipeline": pid, "jobs": ["test"],
        }, late=True)
        return pid

    def deep_resurrection():
        # ESCALATION of the resurrection crux: a 4-stage chain fails at the root
        # and every downstream stage is skipped, then one re-run revives the
        # whole chain. A streaming agent that freezes the pipeline at the first
        # failure gets four job statuses (and the pipeline) wrong at once.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("test", "test", ["build"], False, 0),
            ("package", "package", ["test"], False, 0),
            ("deploy", "deploy", ["package"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        log.add(r, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r, c, pid, "build", 1, "failed", dur())
        # test, package, deploy all skipped in the first wave.
        log.add(rr(), c + 40, {
            "type": "jobs_rerun", "pipeline": pid, "jobs": ["build"],
        }, late=True)
        emit_attempt(log, rr(), c + 44, pid, "build", 2, "success", dur(), late=True)
        emit_attempt(log, rr(), c + 50, pid, "test", 1, "success", dur(), late=True)
        emit_attempt(log, rr(), c + 56, pid, "package", 1, "success", dur(), late=True)
        emit_attempt(log, rr(), c + 62, pid, "deploy", 1, "success", dur(), late=True)
        return pid

    def rerun_then_cancel():
        # ESCALATION entangling re-run and cancellation: a re-run revives a
        # failed pipeline and its early jobs succeed, but a later cancel then
        # cancels the still-queued tail. Final status is `canceled`, not the
        # `failed` an early freeze sees nor the `success` a naive "the re-run
        # fixed it" reading sees.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("test", "test", ["build"], False, 0),
            ("deploy", "deploy", ["test"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r = rr()
        c = base()
        log.add(r, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r, c, pid, "build", 1, "failed", dur())
        # test, deploy skipped in first wave.
        log.add(rr(), c + 40, {
            "type": "jobs_rerun", "pipeline": pid, "jobs": ["build"],
        }, late=True)
        emit_attempt(log, rr(), c + 44, pid, "build", 2, "success", dur(), late=True)
        emit_attempt(log, rr(), c + 50, pid, "test", 1, "success", dur(), late=True)
        # cancel lands after test finished but while deploy is still queued.
        log.add(rr(), c + 58, {"type": "pipeline_canceled", "pipeline": pid},
                late=True)
        # deploy never runs -> needs test (success) so not blocked -> canceled.
        return pid

    def allow_failure_retry_inverted():
        # ESCALATION combining allow_failure with the ordering inversion: an
        # allow_failure job's successful retry lands on a behind-clock runner and
        # is delivered first, so a timestamp/position reading marks the job failed
        # (wrong final status), even though its downstream ran and the pipeline
        # succeeds. Only the attempt number resolves it.
        pid = "pl-%04d" % pidx
        jobs = [
            ("build", "build", [], False, 0),
            ("flaky", "test", ["build"], True, 2),
            ("report", "deploy", ["flaky"], False, 0),
        ]
        configs.append(make_config(pid, jobs))
        r0 = "runner-0"
        rb = rnd.choice(["runner-2", "runner-4", "runner-6"])
        c = base()
        log.add(r0, c - 1, {"type": "pipeline_created", "pipeline": pid})
        emit_attempt(log, r0, c, pid, "build", 1, "success", dur())
        emit_attempt(log, r0, c + 8, pid, "flaky", 1, "failed", dur(),
                     arrival=c + 20)
        emit_attempt(log, rb, c + 12, pid, "flaky", 2, "success", dur(),
                     arrival=c + 6)
        emit_attempt(log, r0, c + 25, pid, "report", 1, "success", dur())
        return pid

    # ---- Reference (already-closed, invoiced) pipelines -----------------
    # These carry the authoritative billed minutes the agent uses to recover the
    # hidden class/band rate card. Every invoice mixes several classes and
    # duration bands, so neither the band boundaries nor the card can be read off
    # from single-attempt pins; both have to be recovered from the invoice system.
    def ref_emit(jobspec, attempts):
        pid = "pl-%04d" % pidx
        configs.append(make_config(pid, jobspec))
        c = base()
        log.add(attempts[0][2], c - 1, {"type": "pipeline_created", "pipeline": pid})
        total = 0
        for i, (job, att, runner, d, outcome) in enumerate(attempts):
            emit_attempt(log, runner, c + i * 5, pid, job, att, outcome, d)
            total += true_attempt_cost(d, runner)
        invoices[pid] = total
        return pid

    billing_variables = [
        (cls, bucket)
        for cls in sorted(BILLING_TABLE_TRUE)
        for bucket in sorted(BILLING_TABLE_TRUE[cls])
    ]

    def matrix_rank(rows):
        matrix = [[Fraction(v) for v in row] for row in rows]
        rank = 0
        width = len(billing_variables)
        for col in range(width):
            pivot = None
            for r in range(rank, len(matrix)):
                if matrix[r][col] != 0:
                    pivot = r
                    break
            if pivot is None:
                continue
            matrix[rank], matrix[pivot] = matrix[pivot], matrix[rank]
            scale = matrix[rank][col]
            matrix[rank] = [v / scale for v in matrix[rank]]
            for r in range(rank + 1, len(matrix)):
                if matrix[r][col] == 0:
                    continue
                factor = matrix[r][col]
                matrix[r] = [
                    cur - factor * piv
                    for cur, piv in zip(matrix[r], matrix[rank])
                ]
            rank += 1
        return rank

    def draw_reference_row():
        while True:
            row = rnd.sample(billing_variables, rnd.randint(5, 7))
            if len({cls for cls, _bucket in row}) >= 2:
                return row

    def row_coeff(row):
        return [row.count(var) for var in billing_variables]

    def make_reference_rows(target=28):
        rows = []
        coeffs = []
        rank = 0
        tries = 0
        while rank < len(billing_variables):
            tries += 1
            assert tries < 20_000, "could not build full-rank invoice witness set"
            row = draw_reference_row()
            coeff = row_coeff(row)
            new_rank = matrix_rank(coeffs + [coeff])
            if new_rank > rank:
                rows.append(row)
                coeffs.append(coeff)
                rank = new_rank
        while len(rows) < target:
            row = draw_reference_row()
            rows.append(row)
            coeffs.append(row_coeff(row))
        assert matrix_rank(coeffs) == len(billing_variables)
        return rows

    def duration_for_bucket(bucket):
        lo = 20 if bucket == 1 else BUCKET_MAX_SECONDS_TRUE[bucket - 2] + 1
        hi = BUCKET_MAX_SECONDS_TRUE[bucket - 1]
        return rnd.randint(lo, hi)

    def ref_rate_card(row):
        jobspec = []
        attempts = []
        for i, (cls, bucket) in enumerate(row):
            job = "task_%02d" % i
            jobspec.append((job, "reconcile", [], False, 0))
            attempts.append((
                job, 1, rnd.choice(RUNNERS_BY_CLASS[cls]),
                duration_for_bucket(bucket), "success"))
        return ref_emit(jobspec, attempts)

    # ---- Compose the corpus (order shuffled below) ----------------------
    reference_rows = make_reference_rows()
    plan = (
        [("ref_rate_card", row) for row in reference_rows]
        + [("linear", None)] * 52
        + [("diamond", None)] * 15
        + [("retry_friendly", False)] * 8
        + [("retry_friendly", True)] * 12      # with stale duplicate delivery
        + [("retry_exhaust", None)] * 12
        + [("retry_inverted", None)] * 10      # CRUX ordering
        + [("allow_failure", None)] * 8        # CRUX allow_failure x needs
        + [("rerun", None)] * 8                # CRUX resurrection
        + [("cancel", None)] * 5               # CRUX cancel race
        + [("combo_af", None)] * 2             # CRUX combo
        + [("combo_partial", None)] * 2        # CRUX partial re-run
        + [("deep_rerun", None)] * 4           # ESCALATION deep resurrection
        + [("rerun_cancel", None)] * 4         # ESCALATION re-run then cancel
        + [("af_retry_inverted", None)] * 4    # ESCALATION allow_failure + inversion
    )
    rnd.shuffle(plan)

    builders = {
        "ref_rate_card": lambda a: ref_rate_card(a),
        "linear": lambda a: linear_success(),
        "diamond": lambda a: diamond_success(),
        "retry_friendly": lambda a: retry_success_friendly(dup=a),
        "retry_exhaust": lambda a: retry_exhaust(),
        "retry_inverted": lambda a: retry_success_inverted(),
        "allow_failure": lambda a: allow_failure_blocks(),
        "rerun": lambda a: rerun_resurrection(),
        "cancel": lambda a: cancel_race(),
        "combo_af": lambda a: combo_rerun_allow_failure(),
        "combo_partial": lambda a: combo_rerun_partial(),
        "deep_rerun": lambda a: deep_resurrection(),
        "rerun_cancel": lambda a: rerun_then_cancel(),
        "af_retry_inverted": lambda a: allow_failure_retry_inverted(),
    }
    for kind, arg in plan:
        builders[kind](arg)
        pidx += 1

    return configs, log, invoices


def resolve_duplicates(ordered):
    """Give duplicate-delivery events the same seq/ts as their original."""
    originals = {}
    for ev in ordered:
        if ev["type"] == "job_finished" and "_dup_of" not in ev:
            originals[(ev["pipeline"], ev["job"], ev["attempt"])] = ev
    for ev in ordered:
        if ev.get("_dup_of"):
            key = (ev["pipeline"], ev["job"], ev["attempt"])
            src = originals[key]
            ev["seq"] = src["seq"]
            ev["ts"] = src["ts"]
            ev["duration_sec"] = src["duration_sec"]


def write_yaml(cfg, path):
    lines = ["pipeline: %s" % cfg["pipeline"]]
    lines.append("stages: [%s]" % ", ".join(cfg["stages"]))
    lines.append("jobs:")
    for name, j in cfg["jobs"].items():
        lines.append("  %s:" % name)
        lines.append("    stage: %s" % j["stage"])
        needs = ", ".join(j["needs"])
        lines.append("    needs: [%s]" % needs)
        lines.append("    allow_failure: %s" % ("true" if j["allow_failure"] else "false"))
        lines.append("    retry: %d" % j["retry"])
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")


def snapshot(ordered, configs):
    """Dashboard cache from the pre-late prefix (truthful but stale)."""
    prefix = [ev for ev in ordered if not ev["_late"]]
    cfg_by_pid = {c["pipeline"]: c for c in configs}
    by_pid = {}
    for ev in prefix:
        by_pid.setdefault(ev["pipeline"], []).append(ev)

    pipelines = {}
    for pid, cfg in cfg_by_pid.items():
        evs = by_pid.get(pid, [])
        completed = {}
        started = set()
        for ev in evs:
            if ev["type"] == "job_started":
                started.add(ev["job"])
            elif ev["type"] == "job_finished":
                completed.setdefault(ev["job"], {})[ev["attempt"]] = ev["outcome"]
        jobs = {}
        for name, j in cfg["jobs"].items():
            if name in completed:
                jobs[name] = completed[name][max(completed[name])]
            elif name in started:
                jobs[name] = "running"
            else:
                needs = j["needs"]
                if any(jobs.get(dep) in {"failed", "skipped"} for dep in needs):
                    jobs[name] = "skipped"
                else:
                    jobs[name] = "pending"
        if any(s == "running" for s in jobs.values()):
            status = "running"
        elif any(s == "pending" for s in jobs.values()):
            status = "running"
        elif any(jobs[n] == "failed" and not cfg["jobs"][n]["allow_failure"]
                 for n in cfg["jobs"]):
            status = "failed"
        else:
            status = "success"
        pipelines[pid] = {"status": status, "jobs": jobs}

    return {
        "generated_by": "dashboard-cache",
        "snapshot_time": iso(BASE_EPOCH + 40),
        "pipelines": pipelines,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, help="environment data dir to fill")
    ap.add_argument("--expected", required=True, help="path for ground-truth report")
    args = ap.parse_args()

    configs, log, invoices = build()
    ordered = log.finalize()
    resolve_duplicates(ordered)

    os.makedirs(os.path.join(args.out, "pipelines"), exist_ok=True)
    for cfg in configs:
        write_yaml(cfg, os.path.join(args.out, "pipelines", "%s.yaml" % cfg["pipeline"]))

    with open(os.path.join(args.out, "events.jsonl"), "w") as fh:
        for ev in ordered:
            fh.write(json.dumps(public_fields(ev)) + "\n")

    # Runner registry (class per runner) and the reference invoices, the two
    # inputs the agent joins against to recover the pricing rule.
    with open(os.path.join(args.out, "runners.json"), "w") as fh:
        json.dump({r: {"class": RUNNER_CLASS[r]} for r in RUNNERS}, fh, indent=2)
        fh.write("\n")
    with open(os.path.join(args.out, "invoices.json"), "w") as fh:
        json.dump({"invoices": dict(sorted(invoices.items()))}, fh, indent=2)
        fh.write("\n")

    snap = snapshot(ordered, configs)
    with open(os.path.join(args.out, "dashboard_snapshot.json"), "w") as fh:
        json.dump(snap, fh, indent=2)
        fh.write("\n")

    # Ground truth: run the reference replay over what we just wrote.
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "replay", os.path.join(os.path.dirname(os.path.abspath(__file__)), "replay.py"))
    replay = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(replay)
    report = replay.build_report(args.out)

    pipelines = replay.load_pipelines(args.out)
    events = replay.load_events(args.out)
    runner_class = replay.load_runner_class(args.out)
    invoices = replay.load_invoices(args.out)
    by_pipeline = {pid: [] for pid in pipelines}
    for ev in events:
        by_pipeline[ev["pipeline"]].append(ev)
    attempts_by_pid = {
        pid: replay.resolve_pipeline(cfg, by_pipeline[pid])[2]
        for pid, cfg in pipelines.items()
    }

    all_events_by_pipeline = {pid: [] for pid in pipelines}
    for ev in ordered:
        public = public_fields(ev)
        if public["pipeline"] in all_events_by_pipeline:
            all_events_by_pipeline[public["pipeline"]].append(public)
    no_dedup_diffs = []
    for pid, cfg in pipelines.items():
        good_status, good_jobs, _ = replay.resolve_pipeline(cfg, by_pipeline[pid])
        bad_status, bad_jobs, _ = replay.resolve_pipeline(
            cfg, all_events_by_pipeline[pid])
        if good_status != bad_status or good_jobs != bad_jobs:
            no_dedup_diffs.append(pid)
    assert len(no_dedup_diffs) >= 12, (
        "duplicate redeliveries must affect held-out status if not deduped")

    recovered_edges, recovered_card = replay.recover_pricing(
        invoices, attempts_by_pid, runner_class)
    assert list(recovered_edges) == BUCKET_MAX_SECONDS_TRUE, (
        "reference invoices recover wrong duration-band boundaries")
    expected_card = {
        (cls, bucket): cost
        for cls, costs in BILLING_TABLE_TRUE.items()
        for bucket, cost in costs.items()
    }
    assert recovered_card == expected_card, "reference invoices recover wrong rate card"

    for pid in invoices:
        keys = [
            replay.billing_key(dur, runner, runner_class, recovered_edges)
            for dur, runner in attempts_by_pid[pid]
        ]
        assert len(keys) >= 5 and len(set(keys)) >= 5, (
            f"{pid} isolates too few billing buckets")
        assert len({cls for cls, _bucket in keys}) >= 2, (
            f"{pid} does not mix billing classes")

    with open(args.expected, "w") as fh:
        json.dump(report, fh, indent=2, sort_keys=True)
        fh.write("\n")

    print("pipelines=%d events=%d invoices=%d rate_card_entries=%d classes=%s"
          % (len(configs), len(ordered), len(invoices), len(expected_card),
             sorted(BILLING_TABLE_TRUE)))


if __name__ == "__main__":
    main()
