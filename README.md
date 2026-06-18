# AWS Serverless Data Pipeline

An end-to-end, serverless data pipeline on AWS, provisioned entirely through **CloudFormation**. The pipeline ingests multi-format datasets (CSV, JSON, Avro, Parquet) from S3, catalogs them with a **Glue Crawler**, transforms and aggregates them with **AWS Glue ETL** jobs, and exposes the results for analysis through **Athena**. ETL execution is orchestrated by a **Glue Workflow** on an hourly cron schedule.

## Architecture

```
                   ┌──────────────────────┐
   Raw datasets    │   S3 Input Bucket     │
   (CSV/JSON/      │   s3lab5in-anvitha    │
    Avro/Parquet)  │   + /scripts/*.py     │
                   └──────────┬───────────┘
                              │
                       ┌──────▼───────┐
                       │ Glue Crawler │  → catalogs raw data as in_* tables
                       │ lab5-crawler │
                       └──────┬───────┘
                              │
                    ┌─────────▼──────────┐
                    │   Glue Database     │
                    │      lab5db         │
                    └─────────┬──────────┘
                              │
        ┌──────────── Glue Workflow (lab5-workflow) ────────────┐
        │   Scheduled trigger: cron(7 * * * ? *)  — hourly      │
        │                                                        │
        │   ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐         │
        │   │ Job 1  │ │ Job 2  │ │ Job 3  │ │ Job 4  │  (parallel)
        │   │ CSV    │ │ JSON   │ │ Avro   │ │Parquet │         │
        │   └───┬────┘ └───┬────┘ └───┬────┘ └───┬────┘         │
        └───────┼──────────┼──────────┼──────────┼─────────────┘
                │          │          │          │
                ▼          ▼          ▼          ▼
                   ┌──────────────────────┐
                   │   S3 Output Bucket    │  → out_etl_job1..4 (Parquet)
                   │   s3lab5out-anvitha   │
                   └──────────┬───────────┘
                              │
                       ┌──────▼───────┐
                       │    Athena     │  → query aggregated results
                       └───────────────┘
```

## Datasets & Transformations

Each ETL job reads one cataloged source table, performs a group-by aggregation in PySpark/Spark SQL, and writes a Snappy-compressed Parquet table back to the output bucket (also registered in the Glue Catalog for Athena).

| Job | Source dataset | Format | Catalog table | Aggregation |
|-----|----------------|--------|---------------|-------------|
| `etl-job1` | Grocery Inventory and Sales | CSV | `in_grocery_inventory_and_sales_dataset_csv` | Sum of stock, reorder level/quantity, unit price by category |
| `etl-job2` | Avocado | JSON | `in_avocado_dataset_json` | Aggregation by region |
| `etl-job3` | Housing | Avro | `in_housing_dataset_avro` | Average housing age, population, income, house value by ocean proximity |
| `etl-job4` | Agriculture (Soybean) | Parquet | `in_agriculture_soyabean_parquet` | Aggregation by group |

Output tables are written as `out_etl_job1` … `out_etl_job4` in the `lab5db` database.

## Repository Structure

```
.
├── src/
│   └── serverless.yaml      # CloudFormation template (all infrastructure)
├── etl_script/
│   ├── etl_script1.py       # Grocery (CSV)  ETL job
│   ├── etl_script2.py       # Avocado (JSON) ETL job
│   ├── etl_script3.py       # Housing (Avro) ETL job
│   └── etl_script4.py       # Soybean (Parquet) ETL job
├── dataset/                 # Sample input datasets
├── deploy.sh                # Create stack, upload data/scripts, run pipeline, validate
├── destroy.sh               # Empty buckets and tear down the stack
└── README.md
```

## Infrastructure (CloudFormation)

`src/serverless.yaml` provisions:

- **Two S3 buckets** — `s3lab5in-anvitha` (raw input + ETL scripts) and `s3lab5out-anvitha` (transformed output + Athena query results).
- **Glue Database** — `lab5db`.
- **Glue Crawler** — `lab5-crawler`, crawls the input bucket and registers tables with an `in_` prefix.
- **Four Glue ETL Jobs** — Glue 4.0, Python 3, `G.1X` workers (2 each), 3 retries, 5-minute timeout, job bookmarks enabled.
- **Glue Workflow** — `lab5-workflow`.
- **Scheduled Trigger** — `cron(7 * * * ? *)` runs all four jobs in parallel every hour at minute 7.

## Prerequisites

- AWS CLI installed and configured with credentials.
- Permissions to create CloudFormation stacks, S3 buckets, and Glue resources.
- An IAM role for Glue. The template references `arn:aws:iam::244650494788:role/LabRole` — **update this ARN** in `src/serverless.yaml` to a Glue execution role in your account. Bucket names in the template and scripts (`s3lab5in-anvitha` / `s3lab5out-anvitha`) are globally unique and should also be changed to your own.

## Deploy

```bash
./deploy.sh
```

This script will:
1. Create the CloudFormation stack `first-data-pipeline` in `us-east-1`.
2. Upload the four datasets to the input bucket and the ETL scripts to `s3://<input-bucket>/scripts/`.
3. Run the Glue Crawler to catalog the raw data.
4. Start the Glue Workflow.
5. Wait for processing, then run validation queries in Athena against each `out_etl_job*` table and confirm rows are returned.

## Tear Down

```bash
./destroy.sh
```

Empties both S3 buckets and deletes the CloudFormation stack `first-data-pipeline`.

## Querying Results

Once the pipeline has run, query the aggregated output in Athena (database `lab5db`):

```sql
SELECT * FROM lab5db.out_etl_job1 LIMIT 10;
SELECT * FROM lab5db.out_etl_job3 LIMIT 10;
```

## Skills & Technologies

AWS (S3, CloudFormation, Glue, Athena, IAM), Python / PySpark, ETL, cron-based workflow orchestration, serverless architecture, infrastructure as code.

## License

See [LICENSE](LICENSE).
