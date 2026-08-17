"""Verifier for the CI event-log replay task.

Grades the agent's /app/report.json against the protected ground truth
(tests/expected_report.json, overlaid only at verify time). The ground truth is
derived by the reference replay in solution/replay.py from the shipped data, so
no expected value is hand-entered. Each test maps to one requirement stated in
instruction.md; a wrong reconstruction of any pipeline fails the relevant test.
"""
import json
import os

ARTIFACT = "/app/report.json"
EXPECTED = "/tests/expected_report.json"

VALID_PIPELINE_STATUS = {"success", "failed", "canceled"}
VALID_JOB_STATUS = {"success", "failed", "canceled", "skipped"}


def _load_expected():
    with open(EXPECTED) as fh:
        return json.load(fh)["pipelines"]


def _load_report():
    assert os.path.exists(ARTIFACT), f"{ARTIFACT} was not created"
    assert not os.path.islink(ARTIFACT), f"{ARTIFACT} must be a regular file, not a symlink"
    assert os.path.isfile(ARTIFACT), f"{ARTIFACT} is not a regular file"
    with open(ARTIFACT) as fh:
        data = json.load(fh)
    assert isinstance(data, dict), "report.json must be a JSON object"
    assert "pipelines" in data, "report.json must have a top-level 'pipelines' key"
    assert isinstance(data["pipelines"], dict), "'pipelines' must be a JSON object"
    return data["pipelines"]


def test_report_is_valid_json_object():
    """report.json exists as a regular file and is a JSON object with 'pipelines'."""
    _load_report()


def test_all_pipelines_present_and_no_extras():
    """Every configured pipeline appears exactly once; no unknown pipelines added."""
    got = _load_report()
    exp = _load_expected()
    missing = sorted(set(exp) - set(got))
    extra = sorted(set(got) - set(exp))
    assert not missing, f"missing pipelines in report: {missing[:10]}"
    assert not extra, f"unknown pipelines in report: {extra[:10]}"


def test_entry_schema_and_enums():
    """Each pipeline entry has the required keys, integer counts, and valid enums.

    Traces to the instruction's output schema (status/billable_minutes/jobs, with
    each job carrying status/attempts) and the two enum vocabularies it lists.
    """
    got = _load_report()
    exp = _load_expected()
    bad = []
    for pid in exp:
        entry = got.get(pid)
        if not isinstance(entry, dict):
            # Missing / malformed entries are reported by presence & set tests.
            continue
        if not {"status", "billable_minutes", "jobs"} <= set(entry.keys()):
            bad.append(f"{pid}: missing required keys, got {sorted(entry.keys())}")
            continue
        if entry["status"] not in VALID_PIPELINE_STATUS:
            bad.append(f"{pid}: invalid pipeline status {entry['status']!r}")
        bm = entry["billable_minutes"]
        if not (isinstance(bm, int) and not isinstance(bm, bool)):
            bad.append(f"{pid}: billable_minutes must be an integer, got {bm!r}")
        if not isinstance(entry["jobs"], dict):
            bad.append(f"{pid}: 'jobs' must be an object")
            continue
        for jname, jinfo in entry["jobs"].items():
            if not (isinstance(jinfo, dict) and {"status", "attempts"} <= set(jinfo)):
                bad.append(f"{pid}.{jname}: job entry needs 'status' and 'attempts'")
                continue
            if jinfo["status"] not in VALID_JOB_STATUS:
                bad.append(f"{pid}.{jname}: invalid job status {jinfo['status']!r}")
            at = jinfo["attempts"]
            if not (isinstance(at, int) and not isinstance(at, bool)):
                bad.append(f"{pid}.{jname}: attempts must be an integer, got {at!r}")
    assert not bad, "schema/enum problems (first 10): " + "; ".join(bad[:10])


def test_job_sets_match():
    """Each pipeline reports exactly the jobs declared in its config.

    Traces to "within each every job declared in its config"; extra or missing
    job keys both fail.
    """
    got = _load_report()
    exp = _load_expected()
    bad = []
    for pid in exp:
        exp_jobs = set(exp[pid]["jobs"])
        got_jobs = set(got.get(pid, {}).get("jobs", {}))
        if got_jobs != exp_jobs:
            bad.append(f"{pid}: missing {sorted(exp_jobs - got_jobs)}, "
                       f"extra {sorted(got_jobs - exp_jobs)}")
    assert not bad, "job set mismatches (first 10): " + "; ".join(bad[:10])


def test_job_final_status():
    """Each job's final status reflects its latest attempt / revival / skip / cancel.

    Traces to the per-job status rules (highest attempt outcome; never-completed
    jobs skipped by a blocking need or canceled by a pipeline cancel).
    """
    got = _load_report()
    exp = _load_expected()
    bad = []
    for pid in exp:
        for jname, jinfo in exp[pid]["jobs"].items():
            g = got.get(pid, {}).get("jobs", {}).get(jname, {}).get("status")
            if g != jinfo["status"]:
                bad.append(f"{pid}.{jname}: got {g!r}, expected {jinfo['status']!r}")
    assert not bad, "job status mismatches (first 10): " + "; ".join(bad[:10])


def test_job_attempt_counts():
    """Each job's attempt count equals the number of attempts that ran to completion.

    Traces to "attempts is the number of attempts that ran to completion (0 if it
    never ran)", which requires deduping redelivered events first.
    """
    got = _load_report()
    exp = _load_expected()
    bad = []
    for pid in exp:
        for jname, jinfo in exp[pid]["jobs"].items():
            g = got.get(pid, {}).get("jobs", {}).get(jname, {}).get("attempts")
            if g != jinfo["attempts"]:
                bad.append(f"{pid}.{jname}: got {g!r}, expected {jinfo['attempts']}")
    assert not bad, "attempt-count mismatches (first 10): " + "; ".join(bad[:10])


def test_pipeline_status():
    """Each pipeline's status follows the canceled>failed>success precedence.

    Traces to the pipeline-status rule, including that a failed allow_failure job
    does not make the pipeline failed.
    """
    got = _load_report()
    exp = _load_expected()
    bad = []
    for pid in exp:
        g = got.get(pid, {}).get("status")
        if g != exp[pid]["status"]:
            bad.append(f"{pid}: got {g!r}, expected {exp[pid]['status']!r}")
    assert not bad, "pipeline status mismatches (first 10): " + "; ".join(bad[:10])


def test_billable_minutes():
    """Each pipeline's billable minutes match the provider's pricing over all attempts.

    Traces to the billing requirement: sum the cost of every completed attempt
    (including failed ones) under the pricing rule recovered from the reference
    invoices; never-run jobs cost nothing.
    """
    got = _load_report()
    exp = _load_expected()
    bad = []
    for pid in exp:
        g = got.get(pid, {}).get("billable_minutes")
        if g != exp[pid]["billable_minutes"]:
            bad.append(f"{pid}: got {g!r}, expected {exp[pid]['billable_minutes']}")
    assert not bad, "billable-minutes mismatches (first 10): " + "; ".join(bad[:10])
