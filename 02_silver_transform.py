# Databricks notebook source
# --------------------------------------------------
# Silver layer – structured GitHub repository data
# Takes raw JSON from bronze and flattens it into an analysis-friendly shape
# --------------------------------------------------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

# COMMAND ----------

# Runtime config
dbutils.widgets.text("storage_path", "/mnt/github-data", "Storage Path")
storage_path = dbutils.widgets.get("storage_path")

bronze_path = f"{storage_path}/bronze/repositories"
silver_path = f"{storage_path}/silver/repositories"

# COMMAND ----------

# Read raw data from bronze
bronze_df = spark.read.format("delta").load(bronze_path)

# Schema for the subset of GitHub fields we care about
schema = StructType([
    StructField("id", LongType(), True),
    StructField("name", StringType(), True),
    StructField("full_name", StringType(), True),
    StructField(
        "owner",
        StructType([
            StructField("login", StringType(), True),
            StructField("id", LongType(), True),
            StructField("type", StringType(), True)
        ]),
        True
    ),
    StructField("description", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True),
    StructField("pushed_at", StringType(), True),
    StructField("size", LongType(), True),
    StructField("stargazers_count", LongType(), True),
    StructField("watchers_count", LongType(), True),
    StructField("forks_count", LongType(), True),
    StructField("open_issues_count", LongType(), True),
    StructField("language", StringType(), True),
    StructField("topics", ArrayType(StringType()), True),
    StructField("visibility", StringType(), True),
    StructField("default_branch", StringType(), True),
    StructField("_ingestion_timestamp", StringType(), True),
    StructField("_repo_full_name", StringType(), True)
])

parsed_df = bronze_df.withColumn(
    "parsed",
    F.from_json(F.col("raw_json"), schema)
)

# COMMAND ----------

# Flatten nested fields and do basic type cleanup
silver_df = parsed_df.select(
    F.col("parsed.id").alias("repo_id"),
    F.col("parsed.name").alias("repo_name"),
    F.col("parsed.full_name").alias("repo_full_name"),
    F.col("parsed.owner.login").alias("owner_login"),
    F.col("parsed.owner.id").alias("owner_id"),
    F.col("parsed.owner.type").alias("owner_type"),
    F.col("parsed.description").alias("description"),
    F.to_timestamp("parsed.created_at").alias("created_at"),
    F.to_timestamp("parsed.updated_at").alias("updated_at"),
    F.to_timestamp("parsed.pushed_at").alias("pushed_at"),
    F.col("parsed.size").alias("size_kb"),
    F.col("parsed.stargazers_count").alias("stars"),
    F.col("parsed.watchers_count").alias("watchers"),
    F.col("parsed.forks_count").alias("forks"),
    F.col("parsed.open_issues_count").alias("open_issues"),
    F.col("parsed.language").alias("primary_language"),
    F.col("parsed.topics").alias("topics"),
    F.col("parsed.visibility").alias("visibility"),
    F.col("parsed.default_branch").alias("default_branch"),
    F.to_timestamp("parsed._ingestion_timestamp").alias("ingestion_timestamp"),
    F.col("ingestion_date")
)

# COMMAND ----------

# Derived columns for basic analytics
silver_df = (
    silver_df
        .withColumn(
            "days_since_created",
            F.datediff(F.current_date(), F.col("created_at"))
        )
        .withColumn(
            "days_since_last_push",
            F.datediff(F.current_date(), F.col("pushed_at"))
        )
        .withColumn(
            "is_recently_active",
            F.when(F.col("days_since_last_push") <= 7, True).otherwise(False)
        )
        .withColumn(
            "engagement_score",
            # Simple heuristic: stars + (2 * forks) + (0.5 * watchers)
            F.col("stars") + (F.col("forks") * 2) + (F.col("watchers") * 0.5)
        )
)

# COMMAND ----------

# Upsert into the silver table if it already exists
try:
    silver_table = DeltaTable.forPath(spark, silver_path)
    table_exists = True
except:
    table_exists = False

if table_exists:
    silver_table.alias("target").merge(
        silver_df.alias("source"),
        "target.repo_id = source.repo_id AND target.ingestion_date = source.ingestion_date"
    ) \
    .whenMatchedUpdateAll() \
    .whenNotMatchedInsertAll() \
    .execute()

    print("Merged data into existing silver table")
else:
    # First run — create the table
    silver_df.write \
        .format("delta") \
        .mode("overwrite") \
        .partitionBy("ingestion_date") \
        .save(silver_path)

    print("Created new silver table")

# COMMAND ----------

# Inspect final output
final_silver = spark.read.format("delta").load(silver_path)
print(f"Total records in silver layer: {final_silver.count()}")

display(
    final_silver
        .orderBy(F.col("ingestion_timestamp").desc())
        .limit(10)
)

# COMMAND ----------

# Lightweight data quality checks
print("\n=== Data Quality Checks ===")
print(f"Null repo_id values: {final_silver.filter(F.col('repo_id').isNull()).count()}")
print(f"Null repo names: {final_silver.filter(F.col('repo_name').isNull()).count()}")
print(f"Repos with negative stars: {final_silver.filter(F.col('stars') < 0).count()}")
print(f"Recently active repos: {final_silver.filter(F.col('is_recently_active') == True).count()}")
