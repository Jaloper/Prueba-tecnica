"""Tests for the SparkSession factory and the per-test session isolation."""

from pathlib import Path

from pyspark.sql import SparkSession


def test_framework_defaults_are_applied(spark: SparkSession) -> None:
    assert spark.conf.get("spark.sql.extensions") == "io.delta.sql.DeltaSparkSessionExtension"
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.conf.get("spark.databricks.delta.properties.defaults.columnMapping.mode") == "name"


def test_extra_conf_overrides_are_applied(spark: SparkSession) -> None:
    assert spark.conf.get("spark.sql.shuffle.partitions") == "1"


def test_delta_table_accepts_a_column_name_with_spaces(spark: SparkSession, tmp_path: Path) -> None:
    path = str(tmp_path / "table")
    df = spark.createDataFrame([("Xabier", "office can't be blank")], ["name", "error code"])

    df.write.format("delta").mode("overwrite").save(path)

    stored = spark.read.format("delta").load(path)
    assert stored.columns == ["name", "error code"]
    assert stored.count() == 1
    details = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()
    assert details["properties"]["delta.columnMapping.mode"] == "name"


def test_each_session_has_its_own_conf_and_temp_views(base_spark: SparkSession) -> None:
    first = base_spark.newSession()
    first.conf.set("spark.sql.shuffle.partitions", "7")
    first.range(1).createOrReplaceTempView("only_in_first")

    second = base_spark.newSession()

    assert second.conf.get("spark.sql.shuffle.partitions") == "1"
    assert not second.catalog.tableExists("only_in_first")
    assert first.catalog.tableExists("only_in_first")
