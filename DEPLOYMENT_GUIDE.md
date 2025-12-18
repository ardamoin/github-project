# GitHub Repository Tracker - Complete Deployment Guide

This guide walks you through deploying the entire project from scratch, including setting up your Azure free trial.

---

## Part 1: Azure Free Trial Setup

### Step 1: Create Azure Account
1. Go to https://azure.microsoft.com/free/
2. Click **Start free**
3. Sign in with your Microsoft account (or create one)
4. Fill in your information:
   - Country/Region
   - Phone number (for verification)
   - Credit card (won't be charged during free trial, just for identity verification)
5. Complete the identity verification
6. Agree to the terms and click **Sign up**

### Step 2: Access Azure Portal
1. Once signed up, go to https://portal.azure.com
2. You should see the Azure dashboard

---

## Part 2: Create Required Azure Resources

### Step 3: Create Resource Group
A resource group is basically a folder for your Azure stuff.

1. In Azure Portal, search for **Resource groups** in the top search bar
2. Click **Create**
3. Fill in:
   - **Subscription**: Your free trial subscription
   - **Resource group name**: `github-tracker-rg`
   - **Region**: Pick one close to you (e.g., East US, West Europe)
4. Click **Review + create**, then **Create**

### Step 4: Create Azure Databricks Workspace
This is where your notebooks will run.

1. Search for **Azure Databricks** in the portal
2. Click **Create**
3. Fill in:
   - **Subscription**: Your free trial
   - **Resource group**: Select `github-tracker-rg`
   - **Workspace name**: `github-databricks-workspace`
   - **Region**: Same as your resource group
   - **Pricing tier**: Select **Trial (Premium - 14 Days Free DBUs)**
4. Click **Review + create**, then **Create**
5. Wait 3-5 minutes for deployment
6. Click **Go to resource** when done

### Step 5: Create Azure Data Factory
This orchestrates your pipeline.

1. Search for **Data factories** in the portal
2. Click **Create**
3. Fill in:
   - **Subscription**: Your free trial
   - **Resource group**: `github-tracker-rg`
   - **Name**: `github-data-factory` (must be globally unique, add numbers if taken)
   - **Region**: Same as before
   - **Version**: V2
4. Click **Review + create**, then **Create**
5. Wait for deployment
6. Click **Go to resource**

---

## Part 3: Set Up Databricks

### Step 6: Launch Databricks Workspace
1. Go back to your Databricks workspace in Azure Portal
2. Click **Launch Workspace** button
3. A new tab opens with Databricks UI

### Step 7: Create Databricks Cluster
The cluster is the compute that runs your code.

1. In Databricks, click on **Compute** in the left sidebar
2. Click **Create compute**
3. Configure:
   - **Cluster name**: `github-cluster`
   - **Cluster mode**: Single Node (cheaper for learning)
   - **Access mode**: Single user
   - **Runtime version**: 13.3 LTS (or latest LTS)
   - **Node type**: Standard_DS3_v2 (default is fine)
   - **Terminate after**: 30 minutes of inactivity
4. Click **Create compute**
5. Wait 3-5 minutes for cluster to start

### Step 8: Upload Project Notebooks
1. In Databricks, click **Workspace** in left sidebar
2. Click on your username
3. Click the three dots (...) next to your name → **Create** → **Folder**
4. Name it: `github-project`
5. Click into the folder
6. Upload each notebook:
   - Click **Create** → **Notebook**
   - For each of the 4 notebooks I created:
     - Create a new notebook with the matching name
     - Set language to **Python**
     - Copy and paste the entire code from each artifact
     - Click the notebook name at top to rename it if needed
   
   **Upload these in order:**
   - `00_setup_storage` (from artifact)
   - `01_bronze_github_ingestion` (from artifact)
   - `02_silver_transform` (from artifact)
   - `03_gold_analytics` (from artifact)

### Step 9: Run Setup Notebook
1. Open `00_setup_storage`
2. Attach it to your cluster (dropdown at top)
3. Click **Run all** (or Shift+Enter through each cell)
4. This creates the directory structure

---

## Part 4: Get GitHub Token (Optional but Recommended)

Without a token, you're limited to 60 API requests per hour. With a token, you get 5000/hour.

1. Go to https://github.com/settings/tokens
2. Click **Generate new token** → **Generate new token (classic)**
3. Give it a name: `azure-databricks-tracker`
4. Select scopes: just check **public_repo** (read-only access to public repos)
5. Click **Generate token**
6. **COPY THE TOKEN NOW** - you can't see it again
7. Save it somewhere safe (you'll use it in the next steps)

---

## Part 5: Test the Notebooks

### Step 10: Run Bronze Layer
1. Open `01_bronze_github_ingestion`
2. Attach to cluster
3. At the top, you'll see widgets for parameters
   - `storage_path`: Leave as `/mnt/github-data`
   - `github_token`: Paste your token here (or leave empty)
4. Click **Run all**
5. Should take 1-2 minutes
6. Check output - you should see "Successfully fetched data for X repositories"

### Step 11: Run Silver Layer
1. Open `02_silver_transform`
2. Attach to cluster
3. `storage_path`: Leave as `/mnt/github-data`
4. Click **Run all**
5. Should complete in under a minute
6. Check output - you'll see cleaned data

### Step 12: Run Gold Layer
1. Open `03_gold_analytics`
2. Attach to cluster
3. `storage_path`: Leave as `/mnt/github-data`
4. Click **Run all**
5. You'll see 4 analytics tables created
6. Browse through the visualizations

If all three notebooks run successfully, your data pipeline works! 

---

## Part 6: Set Up Data Factory Pipeline

### Step 13: Create Databricks Linked Service
This connects Data Factory to Databricks.

1. Go back to Azure Portal
2. Open your Data Factory (`github-data-factory`)
3. Click **Launch studio** (new tab opens)
4. Click **Manage** (toolbox icon on left)
5. Under **Connections**, click **Linked services**
6. Click **+ New**
7. Search for and select **Azure Databricks**
8. Configure:
   - **Name**: `AzureDatabricks_LinkedService`
   - **Connect via integration runtime**: AutoResolveIntegrationRuntime
   - **Account selection method**: From Azure subscription
   - **Subscription**: Your subscription
   - **Databricks workspace**: Select your workspace
   - **Select cluster**: Choose **Existing interactive cluster**
   - **Access token**: You need to generate this in Databricks
     - Go to Databricks workspace
     - Click your profile icon (top right) → **Settings**
     - Click **Developer** → **Access tokens**
     - Click **Generate new token**
     - Give it a comment: "ADF Connection"
     - Lifetime: 90 days
     - Copy the token
     - Paste it in Data Factory
   - **Choose from existing clusters**: Select `github-cluster`
9. Click **Test connection** - should succeed
10. Click **Create**

### Step 14: Create the Pipeline
1. In Data Factory Studio, click **Author** (pencil icon on left)
2. Click the **+** icon → **Pipeline** → **Pipeline**
3. Name it: `GitHubDataPipeline`
4. Now add activities:

**Activity 1: Bronze Ingestion**
- From Activities panel, expand **Databricks**
- Drag **Notebook** onto canvas
- In Settings tab:
  - Name: `RunBronzeIngestion`
  - Linked service: `AzureDatabricks_LinkedService`
  - Notebook path: Browse and select `01_bronze_github_ingestion`
  - Base parameters: Add these
    - `storage_path`: `/mnt/github-data`
    - `github_token`: Your token (or leave empty)

**Activity 2: Silver Transform**
- Drag another **Notebook** onto canvas
- Connect green arrow from RunBronzeIngestion to this activity
- In Settings tab:
  - Name: `RunSilverTransform`
  - Linked service: `AzureDatabricks_LinkedService`
  - Notebook path: `02_silver_transform`
  - Base parameters:
    - `storage_path`: `/mnt/github-data`

**Activity 3: Gold Analytics**
- Drag another **Notebook** onto canvas
- Connect green arrow from RunSilverTransform to this activity
- In Settings tab:
  - Name: `RunGoldAnalytics`
  - Linked service: `AzureDatabricks_LinkedService`
  - Notebook path: `03_gold_analytics`
  - Base parameters:
    - `storage_path`: `/mnt/github-data`

5. Click **Validate all** at top
6. Click **Publish all** to save

### Step 15: Test the Pipeline
1. Click **Debug** at the top to test run
2. Watch the **Output** tab at bottom
3. Each activity should turn green as it completes
4. Total runtime: 3-5 minutes
5. If any activity fails, click on it to see the error message

---

## Part 7: Schedule the Pipeline

### Step 16: Create Trigger
1. In your pipeline, click **Add trigger** → **New/Edit**
2. Click **New**
3. Configure:
   - **Name**: `DailyGitHubPipelineTrigger`
   - **Type**: Schedule
   - **Start date**: Today's date, time: 02:00 AM
   - **Recurrence**: Every 1 Day
   - **Time zone**: Your timezone
4. Click **OK**
5. Click **Publish all**

The pipeline will now run automatically every day at 2 AM.

---

## Part 8: Monitor Your Pipeline

### Step 17: View Pipeline Runs
1. In Data Factory Studio, click **Monitor** (graph icon on left)
2. You'll see all pipeline runs
3. Click on a run to see details
4. Click on each activity to see logs

### Step 18: View Your Data in Databricks
1. Go to Databricks
2. Create a new SQL query or notebook
3. Run these to see your data:

```sql
-- Repository trends
SELECT * FROM delta.`/mnt/github-data/gold/repository_trends`

-- Language popularity
SELECT * FROM delta.`/mnt/github-data/gold/language_popularity`

-- Repository health scores
SELECT * FROM delta.`/mnt/github-data/gold/repository_health`

-- Daily summary
SELECT * FROM delta.`/mnt/github-data/gold/daily_summary`
```

---

## Troubleshooting

### "Cluster failed to start"
- Check if you have enough quota in your subscription
- Try a different cluster size: Standard_DS3_v2

### "GitHub API rate limit exceeded"
- You're hitting the 60/hour limit
- Add a GitHub token to get 5000/hour
- Or wait an hour for the limit to reset

### "Notebook not found" in Data Factory
- Check the notebook path matches exactly
- Make sure you're using the full path from Workspace root
- Path should be like `/Users/your-email@domain.com/github-project/01_bronze_github_ingestion`

### "Permission denied" errors
- Check your Databricks access token is valid
- Regenerate token in Databricks settings if needed
- Update the linked service in Data Factory with new token

### Pipeline fails but notebooks work
- Check the linked service connection
- Test connection in Data Factory
- Make sure cluster is running
- Check parameters are passed correctly