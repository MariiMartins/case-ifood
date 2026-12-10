"""Executa o pipeline completo: landing -> bronze -> consumo.

Uso: python -m src.pipeline [--skip-download]
"""
import argparse
import logging

from src.ingestion.bronze import load_bronze
from src.ingestion.landing import download_all
from src.transformations.consumption import build_consumption
from src.utils.spark_session import create_spark_session


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-download", action="store_true")
    args = parser.parse_args()

    if not args.skip_download:
        download_all()

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        load_bronze(spark)
        build_consumption(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
