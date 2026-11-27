"""Tests for the writer registry."""

from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from metadata_framework.config import SinkConfig
from metadata_framework.registry import RegistryError
from metadata_framework.writers import WRITERS

KO_SCHEMA = "name string, age long, office string, `error code` string"
KO_ROWS = [
    ("Xabier", 39, "", "office can't be blank"),
    ("Miguel", None, "RIO", "age can't be null"),
]


def make_sink(*paths: Path, save_mode: str = "OVERWRITE", **options: object) -> SinkConfig:
    return SinkConfig(
        input="validation_ko",
        name="raw-ko",
        paths=[str(p) for p in paths],
        format="DELTA",
        saveMode=save_mode,
        options=options,
    )


def read_delta(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.format("delta").load(str(path))


def as_tuples(df: DataFrame) -> list[tuple]:
    return sorted(tuple(row) for row in df.collect())


def test_delta_is_registered() -> None:
    assert "DELTA" in WRITERS


def test_writes_a_delta_table_with_a_space_in_a_column_name(
    spark: SparkSession, tmp_path: Path
) -> None:
    df = spark.createDataFrame(KO_ROWS, KO_SCHEMA)

    WRITERS.get("DELTA")(df, make_sink(tmp_path / "ko"))

    written = read_delta(spark, tmp_path / "ko")
    assert written.columns == ["name", "age", "office", "error code"]
    assert as_tuples(written) == as_tuples(df)


def test_overwrite_replaces_and_append_adds(spark: SparkSession, tmp_path: Path) -> None:
    df = spark.createDataFrame(KO_ROWS, KO_SCHEMA)
    write = WRITERS.get("DELTA")

    write(df, make_sink(tmp_path / "ko"))
    write(df, make_sink(tmp_path / "ko"))
    assert read_delta(spark, tmp_path / "ko").count() == 2

    write(df, make_sink(tmp_path / "ko", save_mode="APPEND"))
    assert read_delta(spark, tmp_path / "ko").count() == 4


def test_every_path_gets_the_same_data(spark: SparkSession, tmp_path: Path) -> None:
    df = spark.range(3).withColumn("dt", F.current_timestamp())
    paths = [tmp_path / "copy1", tmp_path / "copy2", tmp_path / "copy3"]

    WRITERS.get("DELTA")(df, make_sink(*paths))

    copies = [as_tuples(read_delta(spark, path)) for path in paths]
    assert copies[0] == copies[1] == copies[2]
    assert len(copies[0]) == 3


def test_options_are_passed_to_spark(spark: SparkSession, tmp_path: Path) -> None:
    write = WRITERS.get("DELTA")
    write(spark.createDataFrame(KO_ROWS, KO_SCHEMA), make_sink(tmp_path / "ko"))
    other_schema = spark.range(1)

    with pytest.raises(AnalysisException):
        write(other_schema, make_sink(tmp_path / "ko"))

    write(other_schema, make_sink(tmp_path / "ko", overwriteSchema=True))
    assert read_delta(spark, tmp_path / "ko").columns == ["id"]


def test_failure_on_a_later_path_is_raised_after_earlier_paths_are_written(
    spark: SparkSession, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    df = spark.createDataFrame(KO_ROWS, KO_SCHEMA)
    WRITERS.get("DELTA")(df, make_sink(tmp_path / "existing"))
    first = tmp_path / "first"

    with pytest.raises(AnalysisException):
        WRITERS.get("DELTA")(df, make_sink(first, tmp_path / "existing", save_mode="ERROR"))

    assert read_delta(spark, first).count() == 2
    assert f"Paths already written: ['{first}']" in caplog.text


def test_unknown_format_raises_registry_error() -> None:
    with pytest.raises(RegistryError, match="unknown writer 'PARQUET'"):
        WRITERS.get("PARQUET")
