Our CI system's dashboard database was lost. Rebuild the final state of every pipeline from the runner event log and the pipeline configs, and write it to `/app/report.json`.

Inputs, all under `/app/data`:

- `/app/data/pipelines/` holds one YAML file per pipeline, with the pipeline id, its `stages`, and a `jobs` map. Each job lists its `stage`, its `needs` (jobs that must finish before it can run), `allow_failure` (boolean), and `retry` (the maximum number of automatic retries).
- `/app/data/events.jsonl` is the append-only event log from all runners, one JSON object per line, in the order events arrived. Every event has `type`, `runner`, `seq` (a per-runner counter that increments on each event a runner emits), `ts`, and `pipeline`. Event types: `pipeline_created`; `job_started` and `job_finished` (both carry `job` and `attempt`; `job_finished` also carries `outcome`, either `success` or `failed`, and `duration_sec`); `jobs_rerun` (carries a `jobs` list); `pipeline_canceled`. Runner clocks are not synchronized and arrival order need not match the order events were produced, so neither `ts` nor line position reliably tells you which attempt is newer. The `attempt` number does.
- `/app/data/runners.json` maps each runner id to its billing `class`.
- `/app/data/invoices.json` lists, under `invoices`, the authoritative total billed minutes for a set of already-closed pipelines (a subset of the pipelines in the log). These are the finalized charges the old billing system produced for those pipelines.
- `/app/data/dashboard_snapshot.json` is a cache of the old dashboard taken partway through the log, provided for reference only. The log continues past it, and it does not reflect the final state.

The log may redeliver an event. Deduplicate on `(runner, seq)`: keep the first occurrence in arrival order and discard later copies, even if a later copy carries stale payload fields.

Resolve each job declared in a pipeline's config to one final status:

- If the job ran at least one attempt to completion (a `job_finished` event), its status is the `outcome` of its highest-numbered `attempt`. Earlier attempts do not affect the status but still count toward billing and the attempt count.
- If the job never completed an attempt, it is `skipped` when any job in its `needs` ended `failed`, `skipped`, or `canceled`. A failed `allow_failure` job still blocks its dependents this way, since the artifact they needed was never produced. Otherwise, if the pipeline received a `pipeline_canceled` event, the job is `canceled`. (`pipeline_canceled` cancels only jobs still queued; a job that had already started runs to completion and its result counts.)

A `jobs_rerun` event re-runs the listed jobs after a pipeline had already settled; jobs downstream of them that were skipped become eligible and run again. Those later attempts are in the log, so a job that looked skipped early can end `success`, and a pipeline that looked failed can end `success`. Judge every state from the whole log, not from the first moment the pipeline appeared finished.

Each pipeline's status is `canceled` if any of its jobs ended `canceled`; otherwise `failed` if any job ended `failed` and that job is not `allow_failure`; otherwise `success`.

Billing is per attempt: a pipeline's `billable_minutes` is the sum of the cost of every completed attempt of all its jobs, including failed attempts and every retry; jobs that never ran cost nothing. The old provider charged each single attempt from a rate card keyed by the runner's `class` and a duration band. Duration bands are contiguous ranges whose boundaries fall on 30-second metering marks; within each class, longer bands never cost less. The number of bands, the band boundaries, and the numeric rates are not written down here: recover them from `/app/data/invoices.json`, whose totals your billing must reproduce exactly, then apply the same rate card to bill every pipeline. Your `billable_minutes` for each pipeline must match what the old billing system would charge.

Write `/app/report.json` as a single JSON object with this structure:

```
{
  "pipelines": {
    "<pipeline id>": {
      "status": "success" | "failed" | "canceled",
      "billable_minutes": <integer>,
      "jobs": {
        "<job name>": {
          "status": "success" | "failed" | "canceled" | "skipped",
          "attempts": <integer>
        }
      }
    }
  }
}
```

`attempts` is the number of attempts that ran to completion for that job (0 if it never ran). Include every pipeline, and within each every job declared in its config. Key order does not matter.
