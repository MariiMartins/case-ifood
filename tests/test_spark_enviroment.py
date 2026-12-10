
from src.utils.spark_session import create_spark_session


def test_spark_and_delta():
    spark = create_spark_session()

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

    assert df.count() == 3

    assert "VendorID" in df.columns
    assert "passenger_count" in df.columns
    assert "total_amount" in df.columns

    spark.stop()
