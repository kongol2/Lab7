import sys
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

catalog = sys.argv[1]
gold_schema = sys.argv[2]

fq = f"{catalog}.{gold_schema}"
print(f"Applying security views to {fq}")

# ── Row-Level Security ──────────────────────────────────────
spark.sql(f"""
CREATE OR REPLACE FUNCTION {fq}.weather_policy(is_hazardous BOOLEAN)
RETURN
  is_account_group_member('admins')
  OR current_user() = 'yuriy.verbitskyi@softserve.academy'
  OR current_user() = 'farynaarseniy2007@softserve.academy'
  OR is_hazardous = FALSE
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {fq}.v_dim_weather_codes_secure AS
SELECT * FROM {fq}.dim_weather_codes_gold
WHERE {fq}.weather_policy(is_hazardous)
""")

# ── Column-Level Security ───────────────────────────────────
spark.sql(f"""
CREATE OR REPLACE VIEW {fq}.v_fact_weather_secure AS
SELECT
    date_key,
    weather_code_key,
    CASE
      WHEN is_account_group_member('admins')
           OR current_user() IN ('yuriy.verbitskyi@softserve.academy', 'farynaarseniy2007@softserve.academy')
      THEN temp_max
      ELSE NULL
    END AS temp_max,
    temp_min,
    temp_mean,
    precipitation_mm
FROM {fq}.fact_weather_daily
""")

print(f"Security views applied successfully to {fq}")
