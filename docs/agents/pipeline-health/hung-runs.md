# Hung Dagster runs and queue slots

Part of [pipeline-health.md](../pipeline-health.md). Start at [AGENTS.md](../../../AGENTS.md).

## A hung run holds a queue slot

Eight slots is one bad deploy away from starving the five-minute syncs. At 14:00Z on
2026-09-09, right after a deploy, seven short jobs
(gmail, contacts, plaid, drive, `pipeline_health`, slack coverage, whatsapp) started
together and hung in their step subprocess without logging a line for 3.5 hours, until the
next deploy cancelled them. `max_concurrent_runs` was 8, so the five-minute Slack freshness
and timeline syncs were created on schedule and then sat `QUEUED` for up to 46 minutes each
(create 14:20, start 14:58) — a DM landing-latency spike with every Slack health number
green, and the second such spike that day after an earlier change-feed episode. Two things
now hold it: the frequent jobs carry `dagster/max_runtime` tags well under the global
four-hour run-monitoring cap (`tests/test_dagster_job_runtime_caps.py`; the cap itself
stays for the WhatsApp windows and the multi-hour user sync), and the queue allows 12
concurrent runs on a 28-core host at load 2. Diagnose this shape from the Dagster
Postgres, not from `marts_ops.*`: `runs.create_timestamp` far behind `to_timestamp(start_time)`
is a starved queue, and a run whose event log stops at `STEP_WORKER_STARTED` is a hung
step, not a slow one.
