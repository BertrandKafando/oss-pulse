# OSS Pulse

Hourly analytics warehouse on public GitHub event data ([GH Archive](https://www.gharchive.org/)).
Raw events land in a Databricks lakehouse (bronze), then dbt builds a tested
star schema that measures open-source project health: active contributors,
PR merge time, contributor retention, star growth.

![Architecture](docs/architecture.svg)

## Architecture

```
GH Archive (hourly .json.gz)
  └─ Job `ingest_gharchive` (hourly)
       download → UC volume /Volumes/<catalog>/<env>_landing/gharchive/
       load     → Auto Loader → <env>_bronze.gh_events (Delta, deduped on event_id)
  └─ Job `transform_marts` (trigger: table update on bronze)
       dbt_build → dbt Core (dbt_task) <env>_staging → <env>_intermediate → <env>_marts
       validate  → dbt source freshness (warn 2 h, error 6 h)
```

Environments are isolated by schema prefix (`dev_*` / `prod_*`) inside one catalog.

## Data model

| Layer | Model | Grain | Notes |
|---|---|---|---|
| staging | `stg_gharchive__events` | event | Deduped on `event_id`, bot flag, raw JSON `payload` |
| intermediate | `int_pull_request_events` | PR event | Incremental merge, 3 h lookback |
| intermediate | `int_pull_request_reviews` | submitted review | Incremental merge, 3 h lookback |
| intermediate | `int_contributions` | contribution | PR opened, review, issue opened, comment |
| intermediate | `snap_repo` | repo version | SCD2 snapshot (check on name, org) |
| marts | `dim_repo` | repo version | SCD2, `is_current`, surrogate `repo_sk` |
| marts | `dim_actor` | user / bot | Latest login, `is_bot` |
| marts | `fct_pull_requests` | pull request | Accumulating snapshot: opened → first review → approval → merged/closed |
| marts | `fct_repo_daily_activity` | repo × UTC day | Stars, forks, PR/issue flow, active human contributors |
| marts | `fct_contributor_retention` | repo × week (Monday, UTC) | New / retained / reactivated contributors, weekly retention rate |

Marts have enforced contracts. Facts use the durable key `repo_id`; join
`dim_repo` on `is_current` for current names.

**What GH Archive data allows (measured on the dev sample):**
- `PushEvent`, `CreateEvent` and `DeleteEvent` are absent, so commits are not
  counted: contributors are measured through PRs, reviews, issues and comments.
- Pull request payloads only carry `id`, `number`, `base`, `head`. Lifecycle
  timestamps come from event times of the `opened`, `merged`, `closed` and
  `reopened` actions, so durations are computed only for PRs whose `opened`
  event is inside the history (`is_opened_in_history`).
- About 30 % of events come from `[bot]` accounts; they are excluded from
  contributor counts and review milestones.

## Repository layout

| Path | Content |
|---|---|
| `src/oss_pulse/` | Python package: ingestion entry points, pure PySpark transforms, utils |
| `dbt/` | dbt project (staging → intermediate → marts, snapshots): Fusion locally, Core in the job |
| `resources/` | Databricks job definitions (Declarative Automation Bundles) |
| `infra/` | Terraform: schemas, volumes, grants |
| `tests/` | `unit/` (local Spark) and `integration/` (dev target only) |
| `benchmarks/` | Benchmark scripts and raw CSV results |

## Local development

Requires Python 3.12 (pinned in `.python-version`), Java 17, the Databricks CLI
and the dbt Fusion CLI.

```bash
uv sync --extra dev
uv run ruff check . && uv run pytest tests/unit
cd dbt && dbt parse
databricks bundle validate -t dev && databricks bundle deploy -t dev
```

## Running the pipeline

Job schedules are deployed **paused** on every target to stay inside the
Databricks Free Edition quotas, so runs are triggered manually:

```bash
# last 3 complete hours (default window); re-running is idempotent
databricks bundle run ingest_gharchive -t dev
# dbt build + freshness check (also triggered by bronze updates when unpaused)
databricks bundle run transform_marts -t dev
```

Re-running never duplicates data: existing files are skipped, Auto Loader
remembers processed files, and the bronze MERGE ignores already-loaded `event_id`s.

## Deployment

| Target | Schemas | Deployed by | Trigger |
|---|---|---|---|
| dev | `dev_*` | developer laptop | `databricks bundle deploy -t dev` |
| prod | `prod_*` | GitHub Actions ([deploy.yml](.github/workflows/deploy.yml)) | version tag on `main` |

Merging to `main` does not deploy. To release:

```bash
git checkout main && git pull
git tag v0.1.0 && git push origin v0.1.0
```

The workflow checks that the tag is on `main`, runs lint and unit tests, then
runs `databricks bundle deploy -t prod`. It needs the GitHub environment `prod`
with secrets `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`
(service principal OAuth secret with the **All APIs** scope; the host comes from
`databricks.yml`). The service principal's
Unity Catalog grants (`USE_CATALOG` + `ALL_PRIVILEGES` on `prod_*` schemas only)
are managed in Terraform via the `deployers` variable.

Infrastructure (schemas, volumes) is managed with Terraform in [infra/](infra/)
and is currently applied from a laptop; it moves to CD once state is in a
remote backend.

## Benchmarks

Every number below is measured; `[X]` means not run yet.

| Benchmark | Result |
|---|---|
| dbt Fusion vs dbt Core — parse + compile time | [X] |
| Incremental vs full refresh — duration / warehouse time | [X] |
| Liquid clustering — main mart query time | [X] |
| Total events ingested / events per hour | [X] |
