from pyspark.sql import SparkSession

def test_spark_smoke():
    spark = (
        SparkSession.builder
        .master("local[1]")
        .appName("freshcart_ci_test")
        .getOrCreate()
    )
    df = spark.createDataFrame([("P101", "WH01", 15)], ["product_id", "warehouse_id", "available_stock"])
    assert df.count() == 1
    spark.stop()
