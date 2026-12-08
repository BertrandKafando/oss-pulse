"""Pure transformations from raw GH Archive JSON to the bronze `gh_events` table.

No I/O here: entry points read and write, these functions only reshape DataFrames.
"""

from __future__ import annotations

from datetime import timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

_ACTOR = T.StructType(
    [
        T.StructField("id", T.LongType()),
        T.StructField("login", T.StringType()),
        T.StructField("display_login", T.StringType()),
        T.StructField("url", T.StringType()),
    ]
)
_REPO = T.StructType(
    [
        T.StructField("id", T.LongType()),
        T.StructField("name", T.StringType()),
        T.StructField("url", T.StringType()),
    ]
)
_ORG = T.StructType(
    [
        T.StructField("id", T.LongType()),
        T.StructField("login", T.StringType()),
    ]
)

# Explicit read schema. `payload` is declared as a string: its shape differs per event
# type, so Spark keeps the raw JSON text and parsing is deferred to dbt staging.
RAW_EVENT_SCHEMA = T.StructType(
    [
        T.StructField("id", T.StringType()),
        T.StructField("type", T.StringType()),
        T.StructField("actor", _ACTOR),
        T.StructField("repo", _REPO),
        T.StructField("org", _ORG),
        T.StructField("payload", T.StringType()),
        T.StructField("public", T.BooleanType()),
        T.StructField("created_at", T.StringType()),
    ]
)

BRONZE_COLUMNS = [
    "event_id",
    "event_type",
    "actor_id",
    "actor_login",
    "repo_id",
    "repo_name",
    "org_id",
    "org_login",
    "payload",
    "is_public",
    "created_at",
    "source_file",
    "ingested_at",
]


def normalize_events(df: DataFrame) -> DataFrame:
    """Flatten raw events to the bronze layout.

    Expects RAW_EVENT_SCHEMA columns plus `source_file` (string) and
    `ingested_at` (timestamp), which the entry point adds.
    """
    return df.select(
        F.col("id").alias("event_id"),
        F.col("type").alias("event_type"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.col("org.id").alias("org_id"),
        F.col("org.login").alias("org_login"),
        F.col("payload"),
        F.col("public").alias("is_public"),
        F.to_timestamp(F.col("created_at"), "yyyy-MM-dd'T'HH:mm:ssX").alias("created_at"),
        F.col("source_file"),
        F.col("ingested_at"),
    )


def dedupe_events(df: DataFrame) -> DataFrame:
    """Keep exactly one row per non-null `event_id` (deterministic choice)."""
    window = Window.partitionBy("event_id").orderBy(
        F.col("created_at").asc_nulls_last(), F.col("source_file").asc_nulls_last()
    )
    return (
        df.where(F.col("event_id").isNotNull())
        .withColumn("_rn", F.row_number().over(window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )


def build_merge_sql(
    target_table: str,
    source_view: str,
    min_created_at: str,
    match_window: timedelta = timedelta(days=1),
) -> str:
    """Insert-only MERGE keyed on event_id.

    The target side is pruned to `created_at >= min_created_at - match_window`, so the
    hourly MERGE does not scan the whole table (bronze is clustered by created_at).
    A duplicate whose first copy is older than the window would slip through; dbt
    staging dedupes again on event_id, so the window only trades cost for strictness.
    """
    seconds = int(match_window.total_seconds())
    return f"""
MERGE INTO {target_table} AS t
USING {source_view} AS s
ON t.event_id = s.event_id
   AND t.created_at >= timestamp'{min_created_at}' - INTERVAL {seconds} SECONDS
WHEN NOT MATCHED THEN INSERT *
""".strip()
