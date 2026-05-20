# Databricks notebook source
from pyspark.sql.functions import col, desc
from pyspark.sql.functions import from_unixtime, to_timestamp, to_date
from pyspark.sql.functions import avg, min, max, round, count, abs
from pyspark.sql.functions import current_date
from datetime import date

processing_date = current_date()
processing_day = date.today().isoformat()
storage_account_name = "andorswheatherstorage"

# 1. Key Vault
try:
    storage_account_key=dbutils.secrets.get(scope="andorskv-scope", key="weatherstorageccesskey")
except Exception as e:
    print("Cant' Access Key Vault:", e)
    dbutils.notebook.exit("Key Vault Issue. Execution is stopped!")
# 2. Config
spark.conf.set(
        f"fs.azure.account.key.{storage_account_name}.blob.core.windows.net",
        storage_account_key
    )
# 3. Path
raw_path = f"wasbs://raw@{storage_account_name}.blob.core.windows.net/{processing_day}/"
clean_path = f"wasbs://clean@{storage_account_name}.blob.core.windows.net/weather"
gold_path = f"wasbs://gold@{storage_account_name}.blob.core.windows.net/weather"
historical_path = f"wasbs://historical@{storage_account_name}.blob.core.windows.net/weather_history.csv"
city_country_path = f"wasbs://historical@{storage_account_name}.blob.core.windows.net/city_country.csv"

# 4. Read
try:
    df = (
        spark.read
        .option("recursiveFileLookup", "true")
        .option("multiline", "true")
        .json(raw_path)
        .cache()
        )
except Exception as e:
    print("Cant' read data from storage:", e)
    dbutils.notebook.exit("Storage Reading Issue. Execution is stopped!")


try: 
    historical_df = (
        spark.read
        .option("header", "true")
        .csv(historical_path)
    )
except Exception as e:
    print("Cant' read historical data from storage:", e)
    dbutils.notebook.exit("Storage Reading Issue. Execution is stopped!")

city_country_df = (
    spark.read
    .option("header", "true")
    .csv(city_country_path)
)



# COMMAND ----------

historical_clean_df = historical_df.select(
    col("location").alias("city"),
    col("temp_celsius").cast("double").alias("temperature"),
    to_timestamp(col("observed_date")).alias("observation_time")
)

# 5. Output
clean_df = df.select(
    col("name").alias("city"),
    col("main.temp").cast("double").alias("temperature"),
    col("dt").cast("long").alias("observation_timestamp")
)

print(clean_df.count())

clean_df = clean_df.filter(
    col("city").isNotNull() &
    col("temperature").isNotNull() &
    col("observation_timestamp").isNotNull()
)

print(clean_df.count())

clean_df = clean_df.withColumn(
    "observation_time",
    to_timestamp(from_unixtime(col("observation_timestamp")))
).drop("observation_timestamp")

display(clean_df.orderBy(desc("observation_time")))

unified_clean_df = clean_df.unionByName(historical_clean_df)

enriched_clean_df = unified_clean_df.join(
    city_country_df,
    on="city",
    how="left"
)

partitioned_clean_df = enriched_clean_df.withColumn(
    "date",
    to_date(col("observation_time"))
)

incremental_clean_df = partitioned_clean_df.filter(
    col("date") == processing_date
)

incremental_clean_df = incremental_clean_df.dropDuplicates()

incremental_clean_df.write.mode("append").partitionBy("date").parquet(clean_path)

dbutils.notebook.exit("Clean notebook completed successfully")
