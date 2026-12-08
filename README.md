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

```bash
uv sync --extra dev
uv run ruff check . && uv run pytest tests/unit
cd dbt && dbt parse
databricks bundle validate -t dev && databricks bundle deploy -t dev
```

## Benchmarks

Every number below is measured; `[X]` means not run yet.

| Benchmark | Result |
|---|---|
| dbt Fusion vs dbt Core — parse + compile time | [X] |
| Incremental vs full refresh — duration / warehouse time | [X] |
| Liquid clustering — main mart query time | [X] |
| Total events ingested / events per hour | [X] |
