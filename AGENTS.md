# AGENTS.md — OSS Pulse

Instructions for AI coding assistants working in this repository.
Read this file fully before making changes.

## 1. Project in one paragraph

OSS Pulse is an hourly analytics warehouse built on public GitHub event data
(GH Archive). It ingests raw events into a Databricks lakehouse (bronze), then
uses dbt Fusion to build a tested star schema (staging → intermediate → marts)
that measures open-source project health: active contributors, PR merge time,
contributor retention, star growth. It is a portfolio project: it must look and
behave like a production data platform (environments, CI/CD, tests, IaC), and
every number claimed in the README must be measured, not estimated.

## 2. Goals and non-goals

Goals
- Production-grade patterns at small scale: dev/prod isolation, CI on every PR,
  deployment with Declarative Automation Bundles (DABs), infra with Terraform.
- Strong data modeling: star schema, SCD2 dimension, accumulating-snapshot fact.
- Idempotent incremental loads that handle late-arriving and duplicate events.
- Measured benchmarks (see §10).

Non-goals
- Huge data volumes. Keep 2–3 months of history to stay inside free quotas.
- Real-time streaming. Hourly batch is the target.
- ML / GenAI features.

## 3. Platform constraints (Databricks Free Edition)

- Serverless compute only. No classic clusters, no init scripts.
- Python and SQL only. **No Scala, no R.**
- At most 5 concurrent job tasks and one active pipeline of each type:
  keep jobs small and do not fan out.
- Quota-limited: never schedule anything more often than hourly; pause jobs
  when not in use.
- Environments are isolated by **schema prefix inside one catalog**
  (`dev_*` / `prod_*`), not by separate workspaces.
- Outbound internet from serverless is not guaranteed. If downloading from
  `data.gharchive.org` fails inside Databricks, ingestion download runs in
  GitHub Actions and uploads files to the UC volume with the Databricks CLI.

## 4. Architecture

```
GH Archive (hourly .json.gz)
  └─ Job 1 `ingest_gharchive` (hourly)
       task download  → UC volume  /Volumes/<catalog>/<env>_landing/gharchive/
       task load      → Auto Loader → <env>_bronze.gh_events (Delta)
  └─ Job 2 `transform_marts` (trigger: table update on <env>_bronze.gh_events)
       task dbt_build → dbt Core (dbt-databricks, `dbt_task`) on SQL warehouse
                        <env>_staging → <env>_intermediate → <env>_marts
       task validate  → post-build checks (row counts, freshness)
  └─ Gold marts → AI/BI dashboard; dbt docs published to GitHub Pages
```

Source URL pattern: `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`
(hour is 0–23, **not zero-padded**).

## 5. Repository layout

```
oss-pulse/
├── AGENTS.md
├── README.md                    # architecture, modeling choices, benchmarks
├── databricks.yml               # bundle: targets dev/prod, variables
├── resources/
│   ├── ingest_gharchive.job.yml
│   └── transform_marts.job.yml
├── src/oss_pulse/
│   ├── ingestion/
│   │   ├── download.py          # fetch hourly files → volume (idempotent)
│   │   └── load_bronze.py       # Auto Loader entry point
│   ├── transforms/              # pure PySpark functions (no I/O)
│   └── utils/                   # config, logging, paths
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml.example     # never commit real profiles.yml
│   ├── models/{staging,intermediate,marts}/
│   ├── snapshots/
│   ├── macros/
│   └── tests/
├── infra/                       # Terraform: schemas, volumes, grants
├── tests/
│   ├── unit/                    # pytest, local SparkSession
│   └── integration/             # run against dev target only
├── benchmarks/                  # scripts + raw results (CSV) for §10
└── .github/workflows/
    ├── ci.yml                   # PR checks
    └── deploy.yml               # main → prod
```

## 6. Coding conventions

Python / PySpark
- Python 3.11+. Formatting and linting with `ruff`. Type hints on public functions.
- **Separate logic from I/O.** Every transformation is a pure function
  `def f(df: DataFrame, ...) -> DataFrame` in `src/oss_pulse/transforms/`.
  Reading and writing happen only in entry points. This is what makes unit
  tests possible.
- No hardcoded catalog/schema/paths: read them from config or job parameters
  (`--env dev|prod`).
- Idempotency is mandatory: re-running any hour must not create duplicates.
  Download skips files already present; loads dedupe on `event_id`.

dbt
- Naming: `stg_<source>__<entity>`, `int_<concept>`, `fct_<process>`,
  `dim_<entity>`. One model per file. CTE style with `import` CTEs at top.
- Every model has a YAML entry with description and tests. Primary keys get
  `unique` + `not_null`. Foreign keys get `relationships`.
- Marts have **model contracts** (`contract: enforced: true`).
- Incremental models use `incremental_strategy: merge` with a **3-hour
  lookback window** on the load time `ingested_at` (macro `incremental_lookback`),
  not on `created_at`: late-arriving and backfilled events are always picked up.
  Facts store their own watermark column `last_ingested_at`.
- `dim_repo` history comes from a snapshot (SCD2, `check` strategy).
- Lint SQL with `sqlfluff` (dialect `databricks`).
- Two engines run the same project: **dbt Fusion** locally (fast parse/compile)
  and **dbt Core** (`dbt-databricks`) in the `transform_marts` job. Keep the
  project compatible with both: e.g. no macro calls in source YAML (Core cannot
  render them), use `var('env')` instead. Before merging dbt changes, run
  `dbt build` with Fusion and at least `dbt parse` with Core.
- The job's generated profile has a target name that is not dev/prod, so
  commands pass `--vars '{env: <env>}'`; `generate_schema_name` relies on it.

## 7. Testing strategy (testing pyramid)

1. **Unit tests (many, fast, local)** — pytest + local SparkSession, compare
   with `pyspark.testing.assertDataFrameEqual`. Cover every function in
   `transforms/`. dbt unit tests for non-trivial SQL logic (PR lifecycle,
   retention).
2. **Data tests (every build)** — dbt generic and singular tests, contracts,
   source freshness (warn 2h, error 6h).
3. **Integration tests (fewer, on dev only)** — run the deployed jobs on the
   `dev` target for a fixed sample hour and assert row counts and idempotency
   (run twice → same result).

Never run integration tests or writes against `prod` from a local machine.

## 8. Environments and deployment

| Target | Schemas | Who deploys | How |
|---|---|---|---|
| dev | `dev_*` | developer, from laptop | `databricks bundle deploy -t dev` |
| prod | `prod_*` | GitHub Actions only | on a version tag `vX.Y.Z` pushed on `main` |

Branching: short-lived feature branches → PR → `main`. Squash merge.
Commit messages: Conventional Commits (`feat:`, `fix:`, `test:`, `ci:`…).
Release: merging to `main` does **not** deploy. Tag a commit on `main`
(`git tag v0.2.0 && git push origin v0.2.0`) to deploy it to prod; the workflow
rejects tags that are not on `main`.

Job schedules are deployed **PAUSED** on both targets (quota, §3). Runs are
triggered manually (`databricks bundle run ingest_gharchive -t dev`) until
we decide to keep a schedule on.

CI (`ci.yml`, on PR): ruff → pytest unit → sqlfluff → `dbt build` slim CI
(`state:modified+ --defer` against prod manifest) on dev →
`databricks bundle validate`.

CD (`deploy.yml`, on tag `v*.*.*`): tag-on-main check → ruff + sqlfluff +
pytest unit → `databricks bundle deploy -t prod` (GitHub environment `prod`,
service-principal OAuth secrets `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`;
the secret needs the **All APIs** scope; host comes from `databricks.yml`).
Planned: `terraform apply` (needs a remote state backend first; until then infra
is applied from a laptop) → `dbt build` on prod → `dbt docs generate` → Pages.

## 9. Local development

```bash
# setup
uv venv && source .venv/bin/activate      # or python -m venv
uv pip install -e ".[dev]"                # pyspark, pytest, ruff, sqlfluff
# dbt Fusion CLI installed separately (see dbt docs)
databricks auth login                     # OAuth to the Free Edition workspace

# daily loop
ruff check . && pytest tests/unit
cd dbt && dbt build --target dev --select state:modified+
databricks bundle validate && databricks bundle deploy -t dev
databricks bundle run ingest_gharchive -t dev
```

Secrets: Databricks host/token come from `databricks auth` or environment
variables. **Never commit tokens, `.databrickscfg`, `profiles.yml`, or
`terraform.tfstate`.** GitHub Actions uses repository secrets.

## 10. Benchmarks to measure (for README and CV)

Record raw results as CSV in `benchmarks/` with date and setup.
- dbt Fusion vs dbt Core: parse + compile time on the same project.
- Incremental vs full refresh: duration and DBU/warehouse time per run.
- Effect of liquid clustering on the main mart queries.
- Pipeline volume: total events ingested, events/hour.

**Never invent or estimate a number.** If a benchmark has not been run,
leave the placeholder `[X]`.

## 11. Roadmap

- [x] Week 1 — Repo skeleton, bundle with dev/prod, Terraform schemas/volume,
      ingestion job (download + Auto Loader) running on dev (manual trigger;
      schedule kept paused for quota), tag-based prod deploy workflow.
- [x] Week 2 — dbt staging, intermediate, marts, `dim_repo` snapshot.
  - [x] staging, intermediate, `snap_repo`/`dim_repo`, `dim_actor`,
        `fct_pull_requests`, `fct_repo_daily_activity` (built and tested on dev)
  - [x] contributor retention mart (weekly) + dbt unit test
  - [x] `transform_marts` job: Databricks `dbt_task` (dbt Core) + freshness check
- [ ] Week 3 — Unit/data/integration tests, contracts, CI and CD workflows.
- [ ] Week 4 — Benchmarks, AI/BI dashboard, dbt docs on Pages, README final.

## 12. Rules for the AI assistant

- Work in small, reviewable steps; one concern per change. Propose a plan
  before large refactors.
- Run `ruff` and `pytest tests/unit` after every Python change; run
  `dbt parse` (at minimum) after every dbt change.
- Add or update tests with every behavior change.
- Do not add dependencies without saying why.
- Respect the Free Edition constraints in §3 (no Scala, serverless only,
  small job fan-out).
- Do not touch `prod` resources, CI secrets or Terraform state.
- Keep README, this file and the roadmap checkboxes up to date when
  architecture or conventions change.
