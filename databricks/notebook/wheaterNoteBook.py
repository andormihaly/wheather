# Databricks notebook source
from pyspark.sql.functions import col
from pyspark.sql.functions import from_unixtime, to_timestamp, to_date
from pyspark.sql.functions import avg, min, max, round, count, abs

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
raw_path = f"wasbs://raw@"+storage_account_name+".blob.core.windows.net/"
clean_path = f"wasbs://clean@{storage_account_name}.blob.core.windows.net/weather"
gold_path = f"wasbs://gold@{storage_account_name}.blob.core.windows.net/weather"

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

# 5. Output
clean_df = df.select(
    col("name").alias("city"),
    col("main.temp").cast("double").alias("temperature"),
    col("dt").cast("long").alias("observation_timestamp")
)
clean_df = clean_df.filter(
    col("city").isNotNull() &
    col("temperature").isNotNull() &
    col("observation_timestamp").isNotNull()
)

clean_df = clean_df.withColumn(
    "observation_time",
    to_timestamp(from_unixtime(col("observation_timestamp")))
).drop("observation_timestamp")

#clean_df.coalesce(1).write.mode("append").json(clean_path)
clean_df.coalesce(1).write.mode("append").parquet(clean_path)

# 6. Test if writing could be read
#dbutils.fs.ls(clean_path)
#spark.read.json(clean_path).show()
parquet_clean_df = spark.read.parquet(clean_path)

# 7 Operations
daily_df = parquet_clean_df.withColumn(
    "date",
    to_date(col("observation_time"))
)
aggregated_df = daily_df.groupBy(
    "city",
    "date"
).agg(
   round(avg("temperature"), 2).alias("avg_temperature"),
   round(min("temperature"), 2).alias("min_temperature"),
   round(max("temperature"), 2).alias("max_temperature")
)
#aggregated_df.show()
aggregated_df.coalesce(1).write.mode("overwrite").parquet(gold_path)

# 8 Checkings
gold_df = spark.read.parquet(gold_path)
(
gold_df.groupBy("city", "date")
.agg(count("*").alias("row_count"))
.filter("row_count > 1").show()
)

# 9 SQL
daily_df.createOrReplaceTempView("weather")
sql_aggregated_df = spark.sql("""
SELECT
    city,
    date,
    ROUND(AVG(temperature), 2) AS avg_temperature,
    ROUND(MIN(temperature), 2) AS min_temperature,
    ROUND(MAX(temperature), 2) AS max_temperature
FROM weather
GROUP BY city, date
ORDER BY city, date
""")
#sql_aggregated_df.show()

# 10 Ask
gold_df.orderBy(
    col("avg_temperature").desc()
).show(truncate=False)



# COMMAND ----------

temperature_variation_df = gold_df.withColumn(
    "temperature_variation",
    round(abs(col("max_temperature") - col("min_temperature")),2)
)

temperature_variation_df.orderBy(
    col("temperature_variation").desc()
).show(truncate=False)

variation_gold_path = (
    f"wasbs://gold@{storage_account_name}.blob.core.windows.net/weather_variation"
)
temperature_variation_df.coalesce(1).write.mode("overwrite").parquet(variation_gold_path)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     city,
# MAGIC     date,
# MAGIC     ROUND(AVG(temperature), 2) AS avg_temperature,
# MAGIC     ROUND(MIN(temperature), 2) AS min_temperature,
# MAGIC     ROUND(MAX(temperature), 2) AS max_temperature
# MAGIC FROM weather
# MAGIC GROUP BY city, date
# MAGIC ORDER BY city, date
# MAGIC
