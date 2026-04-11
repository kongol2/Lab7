import dlt
from pyspark.sql.functions import col, round, count

silver_table = spark.conf.get("silver_path")


@dlt.table(name="data_arrival_check_cicd")
@dlt.expect_or_fail("source_not_empty", "row_count > 0")
def data_arrival_check():
    return (
        spark.read.table(spark.conf.get("silver_path"))
        .agg(count("*").alias("row_count"))
    )


@dlt.table(
    name="fact_weather_daily_cicd",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.zOrderCols": "date_key"
    }
)
def fact_weather_daily():
    return (
        spark.read.table(silver_table)
        .filter(col("is_current") == True)
        .select(
            col("date").alias("date_key"),
            col("weather_code").cast("int").alias("weather_code_key"),
            round(col("temp_mean"), 2).alias("temp_mean"),
            round(col("temp_max"), 2).alias("temp_max"),
            round(col("temp_min"), 2).alias("temp_min"),
            round(col("precipitation"), 2).alias("precipitation_mm"),
            round(col("temp_max") - col("temp_min"), 2).alias("temp_diurnal_range")
        )
    )
