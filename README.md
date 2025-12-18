# GitHub Repository Analytics Pipeline

An automated data engineering project that tracks GitHub repository metrics using Azure Data Factory and Databricks. Built with medallion architecture and Delta Lake.

## Overview

This pipeline pulls data from GitHub's public API daily, processes it through bronze/silver/gold layers, and creates analytics tables for insights on repository health, language popularity, and development trends.

**Architecture:**

```
GitHub API → ADF Pipeline → Databricks Bronze → Silver → Gold → Analytics
```

## What It Does

- **Tracks 10 popular open-source repositories** (configurable)
- **Monitors key metrics**: stars, forks, watchers, issues, contributors
- **Analyzes trends**: daily changes, engagement scores, health metrics
- **Language insights**: popularity and adoption patterns
- **Automated daily runs**: scheduled pipeline execution

## Technologies

- **Azure Data Factory**: Orchestration and scheduling
- **Azure Databricks**: Data processing with PySpark
- **Delta Lake**: ACID transactions and data versioning
- **GitHub REST API**: Data source
- **Python**: Data transformation logic

## Project Structure

```
github-project/
├── 00_setup_storage.py          # Initial storage setup
├── 01_bronze_github_ingestion.py # Raw API data collection
├── 02_silver_transform.py        # Data cleaning and structuring
├── 03_gold_analytics.py          # Business analytics tables
├── adf_github_pipeline.json      # ADF pipeline definition
├── adf_daily_trigger.json        # Scheduling configuration
├── config.yaml                   # Project settings
├── DEPLOYMENT_GUIDE.md           # Complete setup instructions
└── README.md                     # This file
```

## Data Layers

### Bronze Layer

Raw JSON data from GitHub API, stored as-is for audit and reprocessing.

### Silver Layer

Cleaned and structured data with:

- Flattened JSON schema
- Type conversions
- Derived metrics (days since last push, engagement scores)
- Data quality validations

### Gold Layer

Business-ready analytics tables:

1. **repository_trends**: Daily metric changes
2. **language_popularity**: Aggregated language statistics
3. **repository_health**: Health scores and rankings
4. **daily_summary**: High-level KPIs

## Key Features

✅ **Medallion Architecture** - Industry-standard bronze/silver/gold pattern  
✅ **Incremental Loading** - Efficient data updates with merge operations  
✅ **Error Handling** - Retry logic and failure notifications  
✅ **Data Quality Checks** - Validation at each layer  
✅ **Cost Optimized** - Auto-terminating clusters and efficient storage  
✅ **Scalable Design** - Easy to add more repositories or metrics

## Analytics Examples

**Top Languages by Stars:**

```sql
SELECT primary_language, SUM(total_stars) as stars
FROM delta.`/mnt/github-data/gold/language_popularity`
GROUP BY primary_language
ORDER BY stars DESC
```

**Most Active Repositories:**

```sql
SELECT repo_name, days_since_last_push, overall_health_score
FROM delta.`/mnt/github-data/gold/repository_health`
WHERE is_recently_active = true
ORDER BY overall_health_score DESC
```

**Daily Growth Trends:**

```sql
SELECT repo_full_name, ingestion_date, stars_change, forks_change
FROM delta.`/mnt/github-data/gold/repository_trends`
WHERE stars_change > 0
ORDER BY ingestion_date DESC, stars_change DESC
```

## Deployment

See [DEPLOYMENT_GUIDE.md](DEPLOYMENT_GUIDE.md) for complete step-by-step instructions including:

- Azure free trial setup
- Resource creation
- Databricks configuration
- Data Factory pipeline deployment
- Scheduling and monitoring

## Configuration

Edit `config.yaml` to customize:

- Repositories to track
- Pipeline schedule
- Data retention periods
- Cluster configuration

Or add your GitHub token in the notebook widgets for higher API rate limits (5000/hour vs 60/hour).

## Monitoring

Monitor pipeline runs in:

1. **Data Factory Studio** → Monitor tab
2. **Databricks** → Job runs
3. **Azure Portal** → Cost Management