# Databricks notebook source
# --------------------------------------------------
# Storage setup
# Run this once before executing the rest of the pipeline
# --------------------------------------------------

from pyspark.sql import functions as F

# COMMAND ----------

# OPTION 1: Use DBFS (quickest way to get started)
# No mounts required — just create the folder structure

storage_path = "/mnt/github-data"

# Create bronze / silver / gold directories
dbutils.fs.mkdirs(f"{storage_path}/bronze/repositories")
dbutils.fs.mkdirs(f"{storage_path}/silver/repositories")
dbutils.fs.mkdirs(f"{storage_path}/gold")

print("Directory structure created:")
print(f"  - {storage_path}/bronze/repositories")
print(f"  - {storage_path}/silver/repositories")
print(f"  - {storage_path}/gold")

# COMMAND ----------

# OPTION 2: Mount Azure Data Lake Storage (ADLS Gen2)
# Uncomment and fill in the values below if you prefer ADLS over DBFS

"""
storage_account_name = "your_storage_account"
container_name = "github-data"
mount_point = "/mnt/github-data"

# Authenticate using a service principal
configs = {
    "fs.azure.account.auth.type": "OAuth",
    "fs.azure.account.oauth.provider.type": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
    "fs.azure.account.oauth2.client.id": "<application-id>",
    "fs.azure.account.oauth2.client.secret": "<service-credential-key>",
    "fs.azure.account.oauth2.client.endpoint":
        "https://login.microsoftonline.com/<directory-id>/oauth2/token"
}

# Avoid remounting if it already exists
if any(m.mountPoint == mount_point for m in dbutils.fs.mounts()):
    print(f"ADLS already mounted at {mount_point}")
else:
    dbutils.fs.mount(
        source=f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/",
        mount_point=mount_point,
        extra_configs=configs
    )
    print(f"Mounted ADLS at {mount_point}")
"""

# COMMAND ----------

# Quick sanity check
print("\n=== Current directory structure ===")
display(dbutils.fs.ls(storage_path))

# COMMAND ----------

print("\nStorage setup complete. Ready to run the pipeline 🚀")
