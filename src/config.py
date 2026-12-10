"""Configuração central do pipeline (caminhos, período e fontes)."""
import os
from pathlib import Path

BASE_DIR = Path(os.getenv("DATA_DIR", Path(__file__).resolve().parents[1] / "data"))

LANDING_DIR = BASE_DIR / "landing"
BRONZE_PATH = str(BASE_DIR / "lake" / "bronze" / "trips")
CONSUMPTION_PATH = str(BASE_DIR / "lake" / "consumption" / "trips")

BRONZE_TABLE = "bronze.trips"
CONSUMPTION_TABLE = "consumption.trips"

# Frota considerada no escopo (a análise 2 usa todas; a análise 1 só yellow)
TAXI_TYPES = ["yellow", "green"]
MONTHS = ["2023-01", "2023-02", "2023-03", "2023-04", "2023-05"]

SOURCE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/{taxi_type}_tripdata_{month}.parquet"

# Colunas de datas têm prefixo diferente em cada tipo de táxi
PICKUP_COL = {"yellow": "tpep_pickup_datetime", "green": "lpep_pickup_datetime"}
DROPOFF_COL = {"yellow": "tpep_dropoff_datetime", "green": "lpep_dropoff_datetime"}


def landing_file(taxi_type: str, month: str) -> Path:
    return LANDING_DIR / taxi_type / f"{taxi_type}_tripdata_{month}.parquet"
