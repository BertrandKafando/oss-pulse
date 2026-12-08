# OSS Pulse

Hourly analytics warehouse on public GitHub event data ([GH Archive](https://www.gharchive.org/)).
Raw events land in a Databricks lakehouse (bronze), then dbt Fusion builds a tested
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
       dbt_build → <env>_staging → <env>_intermediate → <env>_marts
       validate  → post-build checks
```

Environments are isolated by schema prefix (`dev_*` / `prod_*`) inside one catalog.

## Repository layout

| Path | Content |
|---|---|
| `src/oss_pulse/` | Python package: ingestion entry points, pure PySpark transforms, utils |
| `dbt/` | dbt Fusion project (staging → intermediate → marts, snapshots) |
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
