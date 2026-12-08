import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual

from oss_pulse.transforms.bronze import (
    BRONZE_COLUMNS,
    RAW_EVENT_SCHEMA,
    build_merge_sql,
    dedupe_events,
    normalize_events,
)

FIXTURE = Path(__file__).parent / "fixtures" / "gharchive_sample.json"
INGESTED_AT = datetime(2026, 12, 1, 6, 5)


@pytest.fixture
def raw(spark: SparkSession) -> DataFrame:
    return (
        spark.read.schema(RAW_EVENT_SCHEMA)
        .json(str(FIXTURE))
        .withColumn("source_file", F.lit("2026-12-01-5.json.gz"))
        .withColumn("ingested_at", F.lit(INGESTED_AT))
    )


def test_normalize_produces_bronze_columns(raw: DataFrame) -> None:
    assert normalize_events(raw).columns == BRONZE_COLUMNS


def test_normalize_flattens_and_types(spark: SparkSession, raw: DataFrame) -> None:
    row = normalize_events(raw).where("event_id = '1001'").first()
    assert row is not None
    assert (row.event_type, row.actor_id, row.actor_login) == ("PushEvent", 11, "alice")
    assert (row.repo_id, row.repo_name, row.org_id, row.org_login) == (
        501,
        "acme/widgets",
        71,
        "acme",
    )
    assert row.is_public is True


def test_created_at_is_parsed_as_utc(raw: DataFrame) -> None:
    # Format inside Spark (session tz = UTC): collect() would convert to the machine's local tz.
    row = (
        normalize_events(raw)
        .where("event_id = '1001'")
        .select(F.date_format("created_at", "yyyy-MM-dd HH:mm:ss").alias("ts"))
        .first()
    )
    assert row is not None
    assert row.ts == "2026-12-01 05:00:01"


def test_payload_is_kept_as_raw_json(raw: DataFrame) -> None:
    row = normalize_events(raw).where("event_id = '1001'").first()
    assert row is not None
    assert json.loads(row.payload) == {"push_id": 9, "size": 1, "commits": [{"sha": "abc"}]}


def test_missing_org_is_null(raw: DataFrame) -> None:
    row = normalize_events(raw).where("event_id = '1002'").first()
    assert row is not None
    assert row.org_id is None and row.org_login is None


def test_dedupe_keeps_one_row_per_event_and_drops_null_ids(raw: DataFrame) -> None:
    result = dedupe_events(normalize_events(raw)).select("event_id")
    expected = result.sparkSession.createDataFrame([("1001",), ("1002",)], "event_id string")
    assertDataFrameEqual(result, expected)


def test_dedupe_is_deterministic_across_files(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            ("1", datetime(2026, 12, 1, 5), "2026-12-01-6.json.gz"),
            ("1", datetime(2026, 12, 1, 5), "2026-12-01-5.json.gz"),
        ],
        "event_id string, created_at timestamp, source_file string",
    )
    expected = spark.createDataFrame(
        [("1", datetime(2026, 12, 1, 5), "2026-12-01-5.json.gz")],
        "event_id string, created_at timestamp, source_file string",
    )
    assertDataFrameEqual(dedupe_events(df), expected)


def test_dedupe_is_idempotent(raw: DataFrame) -> None:
    once = dedupe_events(normalize_events(raw))
    assertDataFrameEqual(dedupe_events(once), once)


def test_merge_sql_is_insert_only_and_pruned() -> None:
    sql = build_merge_sql(
        "workspace.dev_bronze.gh_events", "v", "2026-12-01 05:00:00", timedelta(hours=6)
    )
    assert "MERGE INTO workspace.dev_bronze.gh_events AS t" in sql
    assert "ON t.event_id = s.event_id" in sql
    assert "timestamp'2026-12-01 05:00:00' - INTERVAL 21600 SECONDS" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql
    assert "WHEN MATCHED" not in sql
