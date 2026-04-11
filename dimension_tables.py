import dlt
from pyspark.sql.functions import col, month, year, date_format, quarter, dayofweek, when

silver_table = spark.conf.get("silver_path")


@dlt.table(name="dim_date_gold_cicd")
def dim_date_gold():
    return (
        spark.read.table(silver_table)
        .select(col("date").alias("date_key")).distinct()
        .withColumn("year", year("date_key"))
        .withColumn("month", month("date_key"))
        .withColumn("month_name", date_format("date_key", "MMMM"))
        .withColumn("quarter", quarter("date_key"))
        .withColumn("day_of_week", dayofweek("date_key"))
        .withColumn("is_weekend", col("day_of_week").isin(1, 7))
    )


@dlt.table(
    name="dim_weather_codes_gold_cicd",
    table_properties={"quality": "gold"}
)
@dlt.expect("valid_code", "weather_code_key IS NOT NULL")
def dim_weather_codes_gold():
    df = spark.read.table(silver_table).select(
        col("weather_code").cast("int").alias("weather_code_key")
    ).distinct()

    return df.withColumn("weather_category",
        when(col("weather_code_key").between(0, 19), "Clear/Cloudy (No Precip)")
        .when(col("weather_code_key").between(20, 29), "Recent Precipitation")
        .when(col("weather_code_key").between(30, 39), "Dust/Sand/Snow Storms")
        .when(col("weather_code_key").between(40, 49), "Fog/Ice Fog")
        .when(col("weather_code_key").between(50, 59), "Drizzle")
        .when(col("weather_code_key").between(60, 69), "Rain")
        .when(col("weather_code_key").between(70, 79), "Snow/Solid Precip")
        .when(col("weather_code_key").between(80, 99), "Showers/Thunderstorms")
        .otherwise("Unknown")
    ).withColumn("is_hazardous",
        when(col("weather_code_key").isin(17, 18, 19, 33, 34, 35, 65, 67, 75, 95, 97, 99), True)
        .otherwise(False)
    )
