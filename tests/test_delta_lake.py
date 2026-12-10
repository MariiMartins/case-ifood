
from src.utils.spark_session import create_spark_session


def test_delta_write_and_read(tmp_path):
    spark = create_spark_session()

    try:
        data = [
            (1, 2, 25.50),
            (2, 1, 18.00),
            (1, 3, 42.75),
        ]

        columns = [
            "VendorID",
            "passenger_count",
            "total_amount",
        ]

        df = spark.createDataFrame(data, columns)

        # Persistência em Delta Lake
        delta_path = str(tmp_path / "yellow_taxi_test")

        df.write.format("delta").mode("overwrite").save(delta_path)

        # Leitura dos dados persistidos
        result = (
            spark.read
            .format("delta")
            .load(delta_path)
        )

        assert result.count() == 3
        assert result.columns == columns

        assert result.filter(
            "total_amount > 20"
        ).count() == 2

    finally:
        spark.stop()
