from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

WAREHOUSE_PATH = str(Path("data/warehouse").resolve())
BRONZE_PATH = str(Path("data/bronze/airports").resolve())
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2"


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("silver-airports")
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

    bronze_df = spark.read.parquet(BRONZE_PATH)

    silver_df = (
        bronze_df
        .filter(F.col("airport_id").isNotNull())
        .filter(F.col("airport_id") != "\\N")
        .filter(F.col("type") == "airport")
        .withColumn("airport_id", F.col("airport_id").cast(IntegerType()))
        .withColumn("latitude", F.col("latitude").cast(DoubleType()))
        .withColumn("longitude", F.col("longitude").cast(DoubleType()))
        .withColumn("altitude", F.col("altitude").cast(DoubleType()))
        .dropDuplicates(["airport_id"])
        .filter(F.col("airport_id").isNotNull())
    )

    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")
    silver_df.writeTo("local.silver.airports").createOrReplace()

    count = spark.table("local.silver.airports").count()
    print(f"Silver layer written: {count} airports")
    spark.stop()


if __name__ == "__main__":
    main()
