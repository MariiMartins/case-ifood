"""Respostas das perguntas do case, executando o SQL de analysis/queries.sql.

Uso: python -m analysis.analysis
"""
from pathlib import Path

from src import config
from src.ingestion.bronze import register_table
from src.utils.spark_session import create_spark_session

_SQL = "\n".join(
    line
    for line in Path(__file__).with_name("queries.sql").read_text().splitlines()
    if not line.strip().startswith("--")
)
QUERIES = _SQL.split(";")


def main() -> None:
    spark = create_spark_session("ifood-analysis")
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE DATABASE IF NOT EXISTS consumption")
    register_table(spark, config.CONSUMPTION_TABLE, config.CONSUMPTION_PATH)

    titles = [
        "Pergunta 1 - média de total_amount por mês (yellow)",
        "Pergunta 1 - média geral Jan-Mai (yellow)",
        "Pergunta 2 - média de passageiros por hora (maio, toda a frota)",
    ]
    statements = [q.strip() for q in QUERIES if "SELECT" in q]
    for title, sql in zip(titles, statements):
        print(f"\n=== {title} ===")
        spark.sql(sql).show(24, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
