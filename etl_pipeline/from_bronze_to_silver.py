import dlt
from pyspark.sql import functions as F


@dlt.table(name="weather_analytics_dlt", comment="Silver table")
@dlt.expect_or_drop("valid_date", "date IS NOT NULL")
@dlt.expect("valid_precipitation", "precipitation >= 0")
@dlt.expect("valid_temperature", "temp_max >= temp_min")
def weather_silver():
    df = dlt.read("weather_analytics_delta_dlt")
    return (
        df
        .withColumn("date", F.to_date("date"))
        .withColumn("sunrise", F.to_timestamp("sunrise", "yyyy-MM-dd'T'HH:mm"))
        .withColumn("sunset", F.to_timestamp("sunset", "yyyy-MM-dd'T'HH:mm"))
        .dropDuplicates(["date"])
        .withColumn("valid_from", F.current_timestamp())
        .withColumn("valid_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )
