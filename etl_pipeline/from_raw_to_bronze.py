import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, ArrayType

raw_path = spark.conf.get("raw_path")

weather_schema = StructType([
    StructField("daily", StructType([
        StructField("time", ArrayType(StringType())),
        StructField("weather_code", ArrayType(DoubleType())),
        StructField("temperature_2m_mean", ArrayType(DoubleType())),
        StructField("temperature_2m_max", ArrayType(DoubleType())),
        StructField("temperature_2m_min", ArrayType(DoubleType())),
        StructField("sunrise", ArrayType(StringType())),
        StructField("sunset", ArrayType(StringType())),
        StructField("precipitation_sum", ArrayType(DoubleType()))
    ]))
])

@dlt.table(name="weather_analytics_delta_dlt", comment="Bronze table")
def weather_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiline", "true")
        .schema(weather_schema)
        .load(raw_path)
        .select(
            F.explode(
                F.arrays_zip(
                    F.col("daily.time").alias("time"),
                    F.col("daily.weather_code").alias("weather_code"),
                    F.col("daily.temperature_2m_mean").alias("temp_mean"),
                    F.col("daily.temperature_2m_max").alias("temp_max"),
                    F.col("daily.temperature_2m_min").alias("temp_min"),
                    F.col("daily.sunrise").alias("sunrise"),
                    F.col("daily.sunset").alias("sunset"),
                    F.col("daily.precipitation_sum").alias("precipitation")
                )
            ).alias("data")
        ).select(
            F.col("data.time").alias("date"),
            F.col("data.weather_code"),
            F.col("data.temp_mean"),
            F.col("data.temp_max"),
            F.col("data.temp_min"),
            F.col("data.sunrise"),
            F.col("data.sunset"),
            F.col("data.precipitation"),
            F.current_timestamp().alias("ingestion_timestamp")
        )
    )
