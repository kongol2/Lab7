import dlt
from pyspark.sql.functions import avg, sum, count, round


@dlt.table(name="agg_weather_monthly_cicd")
def agg_weather_monthly():
    fact = dlt.read("fact_weather_daily_cicd")
    dates = dlt.read("dim_date_gold_cicd")

    return (
        fact.join(dates, "date_key")
        .groupBy("year", "month", "month_name")
        .agg(
            round(avg("temp_mean"), 2).alias("avg_temp"),
            round(sum("precipitation_mm"), 2).alias("total_precip"),
            count("date_key").alias("days_recorded")
        )
        .orderBy("year", "month")
    )


@dlt.table(name="agg_weather_hazards_cicd")
def agg_weather_hazards():
    fact = dlt.read("fact_weather_daily_cicd")
    codes = dlt.read("dim_weather_codes_gold_cicd")

    return (
        fact.join(codes, "weather_code_key")
        .groupBy("weather_category", "is_hazardous")
        .agg(count("*").alias("occurrence_count"))
    )
