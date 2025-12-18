# Databricks notebook source
# --------------------------------------------------
# Bronze layer – raw GitHub API ingestion
# Pulls repo metadata from GitHub and stores it mostly untouched
# --------------------------------------------------

import requests
import json
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.types import *

# COMMAND ----------

# Runtime config (can be overridden via widgets)
dbutils.widgets.text("storage_path", "/mnt/github-data", "Storage Path")
dbutils.widgets.text("github_token", "", "GitHub Token (optional)")

storage_path = dbutils.widgets.get("storage_path")
github_token = dbutils.widgets.get("github_token")

bronze_path = f"{storage_path}/bronze/repositories"

# COMMAND ----------

# Repositories to track
repos_to_track = [
    "apache/spark",
    "tensorflow/tensorflow",
    "kubernetes/kubernetes",
    "microsoft/vscode",
    "pytorch/pytorch",
    "facebook/react",
    "angular/angular",
    "vuejs/vue",
    "rust-lang/rust",
    "golang/go"
]

# COMMAND ----------

def fetch_repo_data(repo_full_name):
    """
    Fetch basic repository metadata from the GitHub API.
    Returns the parsed JSON response, or None if the call fails.
    """
    url = f"https://api.github.com/repos/{repo_full_name}"

    headers = {"Accept": "application/vnd.github.v3+json"}
    if github_token:
        headers["Authorization"] = f"token {github_token}"

    try:
        response = requests.get(url, headers=headers, timeout=10)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        print(f"Error fetching repo data for {repo_full_name}: {e}")
        return None

# COMMAND ----------

def fetch_contributors(repo_full_name, page=1, per_page=30):
    """
    Fetch contributor information for a repo.
    Kept intentionally small to avoid running into rate limits.
    """
    url = f"https://api.github.com/repos/{repo_full_name}/contributors"

    headers = {"Accept": "application/vnd.github.v3+json"}
    if github_token:
        headers["Authorization"] = f"token {github_token}"

    params = {
        "page": page,
        "per_page": per_page
    }

    try:
        response = requests.get(url, headers=headers, params=params, timeout=10)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        print(f"Error fetching contributors for {repo_full_name}: {e}")
        return []

# COMMAND ----------

# Pull data from GitHub
ingestion_timestamp = datetime.utcnow().isoformat()
raw_data = []

for repo in repos_to_track:
    print(f"Fetching data for {repo}...")

    repo_data = fetch_repo_data(repo)
    if not repo_data:
        continue

    # Attach a bit of metadata so we know when and how this was ingested
    repo_data["_ingestion_timestamp"] = ingestion_timestamp
    repo_data["_repo_full_name"] = repo

    # Grab a small sample of contributors
    contributors = fetch_contributors(repo)
    repo_data["_contributors_sample"] = contributors[:10]

    raw_data.append(repo_data)

print(f"\nFetched data for {len(raw_data)} repositories")

# COMMAND ----------

# Convert to Spark DataFrame and write to the bronze layer
if raw_data:
    # Store each record as raw JSON for maximum flexibility downstream
    df = spark.createDataFrame(
        [json.dumps(record) for record in raw_data],
        StringType()
    )

    df = (
        df.withColumn("raw_json", F.col("value"))
          .drop("value")
          .withColumn("ingestion_date", F.lit(datetime.utcnow().date()))
    )

    # Append so we keep historical snapshots
    df.write \
        .format("delta") \
        .mode("append") \
        .partitionBy("ingestion_date") \
        .save(bronze_path)

    print(f"Wrote {df.count()} records to bronze layer at {bronze_path}")

    # Quick sanity check
    bronze_df = spark.read.format("delta").load(bronze_path)
    print(f"Total records in bronze layer: {bronze_df.count()}")
else:
    print("No data written — API calls did not return any results")

# COMMAND ----------

# Show a small sample of the most recent ingestion
display(
    spark.read
         .format("delta")
         .load(bronze_path)
         .orderBy(F.col("ingestion_date").desc())
         .limit(5)
)
