{
 "cells": [
  {
   "cell_type": "code",
   "execution_count": 0,
   "metadata": {
    "application/vnd.databricks.v1+cell": {
     "cellMetadata": {
      "byteLimit": 2048000,
      "rowLimit": 10000
     },
     "finishTime": 1778575291215,
     "inputWidgets": {},
     "nuid": "ff3cc64c-3b96-4504-9726-fcf82fd098b1",
     "showTitle": false,
     "startTime": 1778575280718,
     "submitTime": 1778575276474,
     "tableResultSettingsMap": {},
     "title": ""
    }
   },
   "outputs": [],
   "source": [
    "from pyspark.sql.functions import col, to_date, avg, min, max, round, count, abs\n",
    "\n",
    "storage_account_name = \"andorswheatherstorage\"\n",
    "\n",
    "try:\n",
    "    storage_account_key = dbutils.secrets.get(\n",
    "        scope=\"andorskv-scope\",\n",
    "        key=\"weatherstorageccesskey\"\n",
    "    )\n",
    "except Exception as e:\n",
    "    print(\"Can't access Key Vault:\", e)\n",
    "    dbutils.notebook.exit(\"Key Vault Issue. Execution is stopped!\")\n",
    "\n",
    "spark.conf.set(\n",
    "    f\"fs.azure.account.key.{storage_account_name}.blob.core.windows.net\",\n",
    "    storage_account_key\n",
    ")\n",
    "\n",
    "clean_path = f\"wasbs://clean@{storage_account_name}.blob.core.windows.net/weather\"\n",
    "gold_path = f\"wasbs://gold@{storage_account_name}.blob.core.windows.net/weather\"\n",
    "variation_gold_path = f\"wasbs://gold@{storage_account_name}.blob.core.windows.net/weather_variation\"\n",
    "\n",
    "try:\n",
    "    clean_df = spark.read.parquet(clean_path)\n",
    "except Exception as e:\n",
    "    print(\"Can't read clean data:\", e)\n",
    "    dbutils.notebook.exit(\"Clean Reading Issue. Execution is stopped!\")\n",
    "\n",
    "daily_df = clean_df.withColumn(\n",
    "    \"date\",\n",
    "    to_date(col(\"observation_time\"))\n",
    ")\n",
    "\n",
    "aggregated_df = daily_df.groupBy(\n",
    "    \"city\",\n",
    "    \"date\"\n",
    ").agg(\n",
    "    round(avg(\"temperature\"), 2).alias(\"avg_temperature\"),\n",
    "    round(min(\"temperature\"), 2).alias(\"min_temperature\"),\n",
    "    round(max(\"temperature\"), 2).alias(\"max_temperature\"),\n",
    "    count(\"*\").alias(\"measurement_count\")\n",
    ")\n",
    "\n",
    "aggregated_df.write.mode(\"overwrite\").parquet(gold_path)\n",
    "\n",
    "temperature_variation_df = aggregated_df.withColumn(\n",
    "    \"temperature_variation\",\n",
    "    round(abs(col(\"max_temperature\") - col(\"min_temperature\")), 2)\n",
    ")\n",
    "\n",
    "temperature_variation_df.write.mode(\"overwrite\").parquet(variation_gold_path)\n",
    "\n",
    "dbutils.notebook.exit(\"Aggregation notebook completed successfully\")"
   ]
  }
 ],
 "metadata": {
  "application/vnd.databricks.v1+notebook": {
   "computePreferences": null,
   "dashboards": [],
   "environmentMetadata": {
    "base_environment": "",
    "environment_version": "5"
   },
   "inputWidgetPreferences": null,
   "language": "python",
   "notebookMetadata": {
    "pythonIndentUnit": 4
   },
   "notebookName": "02_aggregate_weather_data",
   "widgets": {}
  },
  "language_info": {
   "name": "python"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 0
}
