"""Etapa 3: bronze -> consumo (Delta), aplicando regras de qualidade.

Regras (cada uma elimina registros sabidamente inválidos):
  1. pickup, dropoff, total_amount não nulos;
  2. pickup dentro do mês de referência do arquivo (o TLC publica registros
     com datas de outros anos, ex.: 2001, 2008, 2022);
  3. dropoff >= pickup;
  4. total_amount >= 0 (valores negativos são estornos/ajustes);
  5. passenger_count nulo é mantido (não é inventado), mas valores < 0 viram nulo.
"""
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src import config
from src.ingestion.bronze import register_table

log = logging.getLogger(__name__)

CONSUMPTION_COLUMNS = [
    "VendorID",
    "passenger_count",
    "total_amount",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "taxi_type",
    "ref_month",
]


def clean(df: DataFrame) -> DataFrame:
    month_start = F.to_timestamp(F.concat(F.col("ref_month"), F.lit("-01")))
    in_month = (F.col("tpep_pickup_datetime") >= month_start) & (
        F.col("tpep_pickup_datetime") < F.add_months(month_start, 1)
    )
    return (
        df.filter(
            F.col("tpep_pickup_datetime").isNotNull()
            & F.col("tpep_dropoff_datetime").isNotNull()
            & F.col("total_amount").isNotNull()
        )
        .filter(in_month)
        .filter(F.col("tpep_dropoff_datetime") >= F.col("tpep_pickup_datetime"))
        .filter(F.col("total_amount") >= 0)
        .withColumn(
            "passenger_count",
            F.when(F.col("passenger_count") >= 0, F.col("passenger_count")),
        )
        .select(*CONSUMPTION_COLUMNS)
    )


def build_consumption(spark: SparkSession) -> None:
    spark.sql("CREATE DATABASE IF NOT EXISTS consumption")
    bronze = spark.read.format("delta").load(config.BRONZE_PATH)
    result = clean(bronze)
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("taxi_type", "ref_month")
        .save(config.CONSUMPTION_PATH)
    )
    register_table(spark, config.CONSUMPTION_TABLE, config.CONSUMPTION_PATH)
    log.info(
        "consumo: %d linhas (bronze: %d)",
        spark.read.format("delta").load(config.CONSUMPTION_PATH).count(),
        bronze.count(),
    )
