"""Auto Loader: landing volume `*.json.gz` → `<env>_bronze.gh_events` (Delta).

Runs as a batch-style stream (`availableNow`) so it fits serverless jobs. Each
micro-batch is normalized, deduped on event_id and MERGEd (insert-only), so re-running
an hour or re-processing a file never creates duplicates.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from oss_pulse.transforms.bronze import (
    RAW_EVENT_SCHEMA,
    build_merge_sql,
    dedupe_events,
    normalize_events,
)
from oss_pulse.utils.config import Settings, add_settings_args, settings_from_args
from oss_pulse.utils.log import get_logger

log = get_logger(__name__)

BRONZE_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    event_id     STRING    NOT NULL,
    event_type   STRING,
    actor_id     BIGINT,
    actor_login  STRING,
    repo_id      BIGINT,
    repo_name    STRING,
    org_id       BIGINT,
    org_login    STRING,
    payload      STRING    COMMENT 'raw JSON, parsed in dbt staging',
    is_public    BOOLEAN,
    created_at   TIMESTAMP,
    source_file  STRING,
    ingested_at  TIMESTAMP
)
CLUSTER BY (created_at)
COMMENT 'Raw GH Archive events, one row per event_id'
"""


def _merge_batch(settings: Settings):
    def merge(batch: DataFrame, batch_id: int) -> None:
        events = dedupe_events(normalize_events(batch))
        # Format in Spark (session tz) — a Python datetime would carry the driver's local tz.
        min_created_at = events.agg(
            F.date_format(F.min("created_at"), "yyyy-MM-dd HH:mm:ss")
        ).first()[0]
        if min_created_at is None:
            log.info("batch %d empty", batch_id)
            return
        view = f"gh_events_batch_{batch_id}"
        events.createOrReplaceTempView(view)
        events.sparkSession.sql(build_merge_sql(settings.bronze_events_table, view, min_created_at))
        log.info("batch %d merged", batch_id)

    return merge


def run(spark: SparkSession, settings: Settings) -> None:
    spark.sql(BRONZE_DDL.format(table=settings.bronze_events_table))
    checkpoint = f"{settings.checkpoint_volume_path}/gh_events"

    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("pathGlobFilter", "*.json.gz")
        .option("cloudFiles.schemaEvolutionMode", "none")
        .schema(RAW_EVENT_SCHEMA)
        .load(settings.landing_volume_path)
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
    )
    query = (
        raw.writeStream.foreachBatch(_merge_batch(settings))
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    log.info("load finished: %s", query.lastProgress)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    add_settings_args(parser)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    settings = settings_from_args(parse_args(argv))
    run(SparkSession.builder.getOrCreate(), settings)
    return 0


if __name__ == "__main__":
    sys.exit(main())
