# Databricks notebook source
from pyspark.sql.functions import col, to_date, avg, min, max, round, count, abs
from datetime import date

processing_day = date.today().isoformat()
storage_account_name = "andorswheatherstorage"

try:
    storage_account_key = dbutils.secrets.get(
        scope="andorskv-scope",
        key="weatherstorageccesskey"
    )
except Exception as e:
    print("Can't access Key Vault:", e)
    dbutils.notebook.exit("Key Vault Issue. Execution is stopped!")

spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.blob.core.windows.net",
    storage_account_key
)


clean_path = f"wasbs://clean@{storage_account_name}.blob.core.windows.net/weather/date={processing_day}"
gold_path = f"wasbs://gold@{storage_account_name}.blob.core.windows.net/weather"
variation_gold_path = f"wasbs://gold@{storage_account_name}.blob.core.windows.net/weather_variation"

try:
    clean_df = spark.read.parquet(clean_path)
except Exception as e:
    print("Can't read clean data:", e)
    dbutils.notebook.exit("Clean Reading Issue. Execution is stopped!")

daily_df = clean_df.withColumn(
    "date",
    to_date(col("observation_time"))
)

aggregated_df = daily_df.groupBy(
    "city",
    "country",
    "date"
).agg(
    round(avg("temperature"), 2).alias("avg_temperature"),
    round(min("temperature"), 2).alias("min_temperature"),
    round(max("temperature"), 2).alias("max_temperature"),
    count("*").alias("measurement_count")
)

aggregated_df.write.mode("append").partitionBy("date").parquet(gold_path)

aggregated_df.display()
temperature_variation_df = aggregated_df.withColumn(
    "temperature_variation",
    round(abs(col("max_temperature") - col("min_temperature")), 2)
)

temperature_variation_df.write.mode("append").partitionBy("date").parquet(variation_gold_path)

dbutils.notebook.exit("Aggregation notebook completed successfully")
