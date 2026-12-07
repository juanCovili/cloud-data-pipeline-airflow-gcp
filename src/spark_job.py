"""
Job PySpark para procesamiento distribuido Bronze (GCS) -> Silver (Parquet) -> Gold (BigQuery/Parquet).

Diseñado para ejecutarse en Dataproc Serverless / Cloud Composer o clúster Apache Spark local.
"""

from __future__ import annotations

import argparse
from typing import Any


def build_silver_dataframe(spark: Any, input_uri: str) -> Any:
    """
    Lee CSV crudo desde GCS/local, aplica deduplicación por ventana temporal,
    filtra registros inválidos y normaliza columnas de particionamiento.
    """
    from pyspark.sql import Window, functions as F

    raw_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(input_uri)
    )

    dedup_window = Window.partitionBy("event_id").orderBy(F.col("event_ts").desc())

    silver_df = (
        raw_df.filter(F.col("event_id").isNotNull())
        .filter(F.upper(F.trim(F.col("status"))) == F.lit("COMPLETED"))
        .filter(F.col("amount_clp").cast("double") > 0)
        .withColumn("rn", F.row_number().over(dedup_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumn("partition_date", F.to_date("event_ts"))
        .withColumn("amount_clp", F.round(F.col("amount_clp").cast("double"), 2))
    )
    return silver_df


def build_gold_dataframe(silver_df: Any) -> Any:
    """Agrega métricas analíticas Gold por fecha, región y plan."""
    from pyspark.sql import functions as F

    return (
        silver_df.groupBy("partition_date", "region", "plan_tier")
        .agg(
            F.count("event_id").alias("transactions"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.round(F.sum("amount_clp"), 2).alias("total_revenue_clp"),
            F.round(F.avg("amount_clp"), 2).alias("avg_ticket_clp"),
        )
        .orderBy("partition_date", "region", "plan_tier")
    )


def run_spark_pipeline(input_uri: str, silver_uri: str, gold_uri: str) -> None:
    """Punto de entrada del job PySpark (compatible con gs:// y rutas locales)."""
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("cloud-medallion-etl-pyspark")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    try:
        silver_df = build_silver_dataframe(spark, input_uri)
        silver_df.write.mode("overwrite").partitionBy("partition_date").parquet(silver_uri)

        gold_df = build_gold_dataframe(silver_df)
        gold_df.write.mode("overwrite").partitionBy("partition_date").parquet(gold_uri)
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PySpark Medallion ETL Job (GCS -> Parquet/BigQuery)")
    parser.add_argument("--input-uri", required=True, help="Ruta origen Bronze (ej. gs://bucket/bronze/events.csv)")
    parser.add_argument("--silver-uri", required=True, help="Ruta salida Silver Parquet")
    parser.add_argument("--gold-uri", required=True, help="Ruta salida Gold Parquet")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_spark_pipeline(args.input_uri, args.silver_uri, args.gold_uri)
