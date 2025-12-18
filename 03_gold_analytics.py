# Databricks notebook source
# --------------------------------------------------
# Gold layer – analytics-ready tables
# This layer turns cleaned repo data into metrics and insights
# --------------------------------------------------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

# Runtime config
dbutils.widgets.text("storage_path", "/mnt/github-data", "Storage Path")
storage_path = dbutils.widgets.get("storage_path")

silver_path = f"{storage_path}/silver/repositories"
gold_path = f"{storage_path}/gold"

# COMMAND ----------

# Load the curated silver dataset
silver_df = spark.read.format("delta").load(silver_path)

# COMMAND ----------

# --------------------------------------------------
# GOLD TABLE 1: Repository trends over time
# Tracks day-over-day changes for key metrics
# --------------------------------------------------

trends_df = (
    silver_df
        .groupBy("repo_full_name", "ingestion_date")
        .agg(
            F.first("stars").alias("stars"),
            F.first("forks").alias("forks"),
            F.first("watchers").alias("watchers"),
            F.first("open_issues").alias("open_issues"),
            F.first("engagement_score").alias("engagement_score")
        )
        .orderBy("repo_full_name", "ingestion_date")
)

# Window used to calculate daily deltas
trend_window = Window.partitionBy("repo_full_name").orderBy("ingestion_date")

trends_df = (
    trends_df
        .withColumn("stars_change", F.col("stars") - F.lag("stars").over(trend_window))
        .withColumn("forks_change", F.col("forks") - F.lag("forks").over(trend_window))
        .withColumn("watchers_change", F.col("watchers") - F.lag("watchers").over(trend_window))
)

trends_path = f"{gold_path}/repository_trends"
trends_df.write.format("delta").mode("overwrite").save(trends_path)

print(f"Created repository_trends table with {trends_df.count()} records")

# COMMAND ----------

# --------------------------------------------------
# GOLD TABLE 2: Language popularity
# Aggregates repo stats by primary language
# --------------------------------------------------

language_df = silver_df.filter(F.col("primary_language").isNotNull())

# Identify the most recent snapshot per repository
latest_snapshot = silver_df.groupBy("repo_full_name").agg(
    F.max("ingestion_timestamp").alias("latest_timestamp")
)

current_repos = (
    silver_df
        .join(
            latest_snapshot,
            (silver_df.repo_full_name == latest_snapshot.repo_full_name) &
            (silver_df.ingestion_timestamp == latest_snapshot.latest_timestamp),
            "inner"
        )
        .select(silver_df["*"])
)

language_stats = (
    current_repos
        .groupBy("primary_language")
        .agg(
            F.count("*").alias("repo_count"),
            F.sum("stars").alias("total_stars"),
            F.avg("stars").alias("avg_stars"),
            F.sum("forks").alias("total_forks"),
            F.avg("forks").alias("avg_forks"),
            F.sum("open_issues").alias("total_issues"),
            F.countDistinct("owner_login").alias("unique_owners")
        )
        .orderBy(F.col("total_stars").desc())
)

language_path = f"{gold_path}/language_popularity"
language_stats.write.format("delta").mode("overwrite").save(language_path)

print(f"Created language_popularity table with {language_stats.count()} records")

# COMMAND ----------

# --------------------------------------------------
# GOLD TABLE 3: Repository health scorecard
# Combines activity, popularity, and community signals
# --------------------------------------------------

health_df = (
    current_repos
        .withColumn(
            "activity_score",
            F.when(F.col("days_since_last_push") <= 7, 100)
             .when(F.col("days_since_last_push") <= 30, 75)
             .when(F.col("days_since_last_push") <= 90, 50)
             .otherwise(25)
        )
        .withColumn(
            "popularity_score",
            # Rough normalization — good enough for relative comparisons
            F.when(F.col("stars") >= 50000, 100)
             .when(F.col("stars") >= 10000, 75)
             .when(F.col("stars") >= 1000, 50)
             .otherwise(25)
        )
        .withColumn(
            "community_score",
            F.when((F.col("forks") / F.col("stars")) >= 0.3, 100)
             .when((F.col("forks") / F.col("stars")) >= 0.15, 75)
             .when((F.col("forks") / F.col("stars")) >= 0.05, 50)
             .otherwise(25)
        )
)

health_df = health_df.withColumn(
    "overall_health_score",
    (
        F.col("activity_score") * 0.4 +
        F.col("popularity_score") * 0.35 +
        F.col("community_score") * 0.25
    )
)

health_scorecard = (
    health_df
        .select(
            "repo_full_name",
            "repo_name",
            "primary_language",
            "stars",
            "forks",
            "watchers",
            "open_issues",
            "days_since_last_push",
            "activity_score",
            "popularity_score",
            "community_score",
            "overall_health_score",
            "ingestion_timestamp"
        )
        .orderBy(F.col("overall_health_score").desc())
)

health_path = f"{gold_path}/repository_health"
health_scorecard.write.format("delta").mode("overwrite").save(health_path)

print(f"Created repository_health table with {health_scorecard.count()} records")

# COMMAND ----------

# --------------------------------------------------
# GOLD TABLE 4: Daily summary metrics
# High-level rollups for dashboards
# --------------------------------------------------

summary_df = (
    silver_df
        .groupBy("ingestion_date")
        .agg(
            F.count("*").alias("repos_tracked"),
            F.sum("stars").alias("total_stars"),
            F.avg("stars").alias("avg_stars"),
            F.sum("forks").alias("total_forks"),
            F.sum("open_issues").alias("total_open_issues"),
            F.countDistinct("primary_language").alias("languages_tracked"),
            F.sum(
                F.when(F.col("is_recently_active"), 1).otherwise(0)
            ).alias("recently_active_repos")
        )
)

summary_path = f"{gold_path}/daily_summary"
summary_df.write.format("delta").mode("overwrite").save(summary_path)

print(f"Created daily_summary table with {summary_df.count()} records")

# COMMAND ----------

# Sample outputs for quick inspection
print("\n=== Repository Trends (sample) ===")
display(spark.read.format("delta").load(trends_path).limit(10))

print("\n=== Language Popularity ===")
display(spark.read.format("delta").load(language_path))

print("\n=== Repository Health Scorecard ===")
display(spark.read.format("delta").load(health_path))

print("\n=== Daily Summary ===")
display(spark.read.format("delta").load(summary_path))

# COMMAND ----------

print("\n✅ Gold layer complete — analytics tables are ready.")
