"""Databricks / PySpark version of the medallion pipeline.

NOT run locally -- this is the production-shaped equivalent of
pipeline.py for Azure Databricks with Delta Lake and Unity Catalog.
Transformations mirror the pandas version 1:1 so the logic can be
reviewed (and unit-tested) without a cluster.

On Databricks:
  - Bronze: Auto Loader (cloudFiles) into Delta tables, append-only.
  - Silver: Delta MERGE for dedupe/CDC at store and store-cycle grain.
  - Gold: dimensional Delta tables, Z-ordered/liquid-clustered for BI.
"""
# ruff: noqa -- illustrative production code, requires a Spark session
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from delta.tables import DeltaTable

CATALOG = "rtm"          # Unity Catalog catalog
BRONZE, SILVER, GOLD = "bronze", "silver", "gold"


def get_spark() -> SparkSession:
    return SparkSession.active() or SparkSession.builder.getOrCreate()


def bronze_ingest(spark, source_path: str, table: str) -> None:
    """Auto Loader pattern: incremental, schema-evolving, replayable."""
    (spark.readStream.format("cloudFiles")
     .option("cloudFiles.format", "csv")
     .option("cloudFiles.schemaLocation", f"/Volumes/{CATALOG}/{BRONZE}/_schema/{table}")
     .load(source_path)
     .withColumn("_ingested_at", F.current_timestamp())
     .writeStream.format("delta")
     .option("checkpointLocation", f"/Volumes/{CATALOG}/{BRONZE}/_ckpt/{table}")
     .toTable(f"{CATALOG}.{BRONZE}.{table}"))


def silver_stores(spark) -> None:
    """Dedupe stores: latest record per store_id wins (window function)."""
    bronze = spark.table(f"{CATALOG}.{BRONZE}.stores")
    w = Window.partitionBy("store_id").orderBy(F.col("updated_at").desc())
    silver = (bronze.withColumn("store_name",
                                F.initcap(F.trim("store_name")))
              .withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1").drop("_rn"))
    (silver.write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true")
     .saveAsTable(f"{CATALOG}.{SILVER}.stores"))


def silver_visits_merge(spark) -> None:
    """Enforce store-cycle grain with Delta MERGE (CDC/upsert pattern)."""
    stores = spark.table(f"{CATALOG}.{SILVER}.stores")
    visits = (spark.table(f"{CATALOG}.{BRONZE}.visits")
              .join(stores.select("store_id"), "store_id", "left_semi")
              .dropDuplicates(["store_id", "cycle_id"]))
    target_name = f"{CATALOG}.{SILVER}.visits"
    if DeltaTable.isDeltaTable(spark, target_name):
        (DeltaTable.forName(spark, target_name).alias("t")
         .merge(visits.alias("s"),
                "t.store_id = s.store_id AND t.cycle_id = s.cycle_id")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    else:
        visits.write.format("delta").saveAsTable(target_name)


def gold_coverage_kpi(spark) -> None:
    """Coverage KPI at territory-cycle grain; distinct stores, never rows."""
    visits = spark.table(f"{CATALOG}.{SILVER}.visits")
    kpi = (visits.groupBy("territory_id", "cycle_id")
           .agg(F.countDistinct("store_id").alias("planned_stores"),
                F.sum(F.when(F.col("visit_status") == "COMPLETED", 1)
                      .otherwise(0)).alias("visited_stores"))
           .withColumn("coverage_pct",
                       F.round(F.col("visited_stores")
                               / F.col("planned_stores") * 100, 2)))
    (kpi.write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true")
     .saveAsTable(f"{CATALOG}.{GOLD}.kpi_coverage_by_territory_cycle"))


if __name__ == "__main__":
    spark = get_spark()
    silver_stores(spark)
    silver_visits_merge(spark)
    gold_coverage_kpi(spark)
