# Databricks notebook source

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
path = f"wasbs://raw@"+storage_account_name+".blob.core.windows.net/"

# 4. Read
try:
    df = (
        spark.read
        .option("recursiveFileLookup", "true")
        .option("multiline", "true")
        .json(path)
        .cache()
        )
except Exception as e:
    print("Cant' read data from storage:", e)
    dbutils.notebook.exit("Storage Reading Issue. Execution is stopped!")

# 5. Output
df.show()
df.printSchema()
