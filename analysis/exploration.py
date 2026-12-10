"""Análise exploratória da bronze: justifica as regras de qualidade da camada de consumo.

Uso: python -m analysis.exploration
"""
from pyspark.sql import functions as F

from src import config
from src.utils.spark_session import create_spark_session


def main() -> None:
    spark = create_spark_session("ifood-exploration")
    spark.sparkContext.setLogLevel("WARN")
    df = spark.read.format("delta").load(config.BRONZE_PATH)

    month_start = F.to_timestamp(F.concat("ref_month", F.lit("-01")))
    pickup = F.col("tpep_pickup_datetime")
    checks = {
        "pickup nulo": pickup.isNull(),
        "dropoff nulo": F.col("tpep_dropoff_datetime").isNull(),
        "total_amount nulo": F.col("total_amount").isNull(),
        "pickup fora do mês do arquivo": ~((pickup >= month_start) & (pickup < F.add_months(month_start, 1))),
        "dropoff < pickup": F.col("tpep_dropoff_datetime") < pickup,
        "total_amount < 0": F.col("total_amount") < 0,
        "total_amount = 0": F.col("total_amount") == 0,
        "passenger_count nulo": F.col("passenger_count").isNull(),
        "passenger_count = 0": F.col("passenger_count") == 0,
        "passenger_count < 0": F.col("passenger_count") < 0,
        "passenger_count > 6": F.col("passenger_count") > 6,
    }

    print("\n=== 1. Linhas afetadas por problema (podem se sobrepor) ===")
    aggs = [F.count("*").alias("total")] + [
        F.sum(F.when(cond, 1).otherwise(0)).alias(name) for name, cond in checks.items()
    ]
    row = df.groupBy("taxi_type").agg(*aggs).orderBy("taxi_type").collect()
    for r in row:
        print(f"\n[{r['taxi_type']}] total = {r['total']:,}")
        for name in checks:
            n = r[name]
            print(f"  {name:32s} {n:>10,}  ({100 * n / r['total']:.2f}%)")

    print("\n=== 2. Distribuição de passenger_count ===")
    df.groupBy("taxi_type", "passenger_count").count().orderBy("taxi_type", "passenger_count").show(40)

    print("=== 3. total_amount (somente valores >= 0): percentis ===")
    for taxi_type in config.TAXI_TYPES:
        qs = (
            df.filter((F.col("taxi_type") == taxi_type) & (F.col("total_amount") >= 0))
            .stat.approxQuantile("total_amount", [0.5, 0.9, 0.99, 0.999, 1.0], 0.001)
        )
        print(f"{taxi_type}: p50={qs[0]} p90={qs[1]} p99={qs[2]} p99.9={qs[3]} max={qs[4]}")

    print("\n=== 4. Duração da corrida (minutos), somente dropoff >= pickup ===")
    dur = (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60
    for taxi_type in config.TAXI_TYPES:
        sub = df.filter((F.col("taxi_type") == taxi_type) & (F.col("tpep_dropoff_datetime") >= pickup))
        qs = sub.select(dur.alias("d")).stat.approxQuantile("d", [0.5, 0.99, 1.0], 0.001)
        print(f"{taxi_type}: p50={qs[0]:.1f} p99={qs[1]:.1f} max={qs[2]:.0f}")

    print("\n=== 5. Volume de corridas por mês e tipo (consumo) ===")
    spark.read.format("delta").load(config.CONSUMPTION_PATH).groupBy("ref_month").pivot("taxi_type").count().orderBy(
        "ref_month"
    ).show()
    spark.stop()


if __name__ == "__main__":
    main()
