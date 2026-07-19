# Databricks Ingestion & ETL Framework

Welcome to your customized Databricks repository! This repository contains the code to ingest data via community connectors, transform it through a Medallion Architecture (Bronze -> Silver -> Gold), and run performance load tests.

## Getting Started (Databricks Asset Bundles)

This repository is fully configured as a **Databricks Asset Bundle (DAB)**. 

### Prerequisites
1. Install the [Databricks CLI](https://docs.databricks.com/en/dev-tools/cli/install.html).
2. Authenticate with your Databricks workspace:
   ```bash
   databricks configure
   ```

### Deployment
To deploy your Serverless Data Pipelines (SDP) to Databricks, simply run:
```bash
databricks bundle deploy
```
This will read the `databricks.yml` configuration and automatically push your ingestion and ETL pipelines to your Databricks workspace.

## Repository Structure

- `databricks.yml`: The Asset Bundle configuration defining your pipelines.
- `connectors/`: The source code for the specific connectors you requested.
- `etl/`: Contains the Medallion architecture transformations (`silver.py` and `gold.py`).
- `tests/`: Contains the load testing framework (`load_test_runner.py`).
- `presales/queries/`: SQL queries for presales dashboards that run against your Gold tables.

## Load Testing

You can simulate heavy traffic and measure pipeline throughput using the load testing framework:
```bash
# Run a Batch load test
python tests/load_test_runner.py --pipeline-id <YOUR_PIPELINE_ID> --mode batch

# Run an Incremental (CDC) load test
python tests/load_test_runner.py --pipeline-id <YOUR_PIPELINE_ID> --mode cdc
```

## Creating Dashboards

Once your data is flowing into the Gold tables, navigate to **Databricks SQL** in your workspace, create a new Dashboard, and paste the queries found in `presales/queries/` to instantly visualize campaign ROI and engagement metrics!
