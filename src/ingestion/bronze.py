"""Etapa 2: landing (parquet) -> bronze (Delta) com schema unificado.

Os arquivos de yellow e green têm nomes de colunas e tipos que variam
(ex.: passenger_count double vs long). Cada arquivo é lido isoladamente,
renomeado e convertido para um schema único antes de gravar. Nenhuma linha
é descartada aqui; as regras de qualidade ficam na camada de consumo.
"""
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src import config

log = logging.getLogger(__name__)


def normalize(df: DataFrame, taxi_type: str, month: str) -> DataFrame:
    return df.select(
        F.col("VendorID").cast("int").alias("VendorID"),
        F.col("passenger_count").cast("int").alias("passenger_count"),
        F.col("total_amount").cast("double").alias("total_amount"),
        F.col(config.PICKUP_COL[taxi_type]).cast("timestamp").alias("tpep_pickup_datetime"),
        F.col(config.DROPOFF_COL[taxi_type]).cast("timestamp").alias("tpep_dropoff_datetime"),
        F.lit(taxi_type).alias("taxi_type"),
        F.lit(month).alias("ref_month"),
        F.input_file_name().alias("source_file"),
        F.current_timestamp().alias("ingested_at"),
    )


def load_bronze(spark: SparkSession) -> None:
    spark.sql("CREATE DATABASE IF NOT EXISTS bronze")
    for taxi_type in config.TAXI_TYPES:
        for month in config.MONTHS:
            path = config.landing_file(taxi_type, month)
            df = normalize(spark.read.parquet(str(path)), taxi_type, month)
            (
                df.write.format("delta")
                .mode("overwrite")
                # replaceWhere torna a carga idempotente por partição
                .option("replaceWhere", f"taxi_type = '{taxi_type}' AND ref_month = '{month}'")
                .partitionBy("taxi_type", "ref_month")
                .save(config.BRONZE_PATH)
            )
            log.info("bronze carregada: %s %s", taxi_type, month)
    register_table(spark, config.BRONZE_TABLE, config.BRONZE_PATH)


def register_table(spark: SparkSession, name: str, path: str) -> None:
    """Registra a tabela Delta no catálogo da sessão apontando para o path."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING DELTA LOCATION '{path}'")
