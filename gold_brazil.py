from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

WAREHOUSE_PATH = str(Path("data/warehouse").resolve())
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2"

GOLD_COLUMNS = [
    "airport_id", "name", "city", "iata", "icao",
    "latitude", "longitude", "tz_database",
]


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("gold-airports-brazil")
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", WAREHOUSE_PATH)
        .getOrCreate()
    )


def main() -> None:
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    silver_df = spark.table("local.silver.airports")

    gold_df = (
        silver_df
        .filter(silver_df["country"] == "Brazil")
        .select(GOLD_COLUMNS)
    )

    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.gold")
    gold_df.writeTo("local.gold.airports_br").createOrReplace()

    count = spark.table("local.gold.airports_br").count()
    print(f"Gold layer written: {count} Brazilian airports")
    spark.stop()


if __name__ == "__main__":
    main()
