# AWS Secure Data Pipeline — Glue, Redshift & Terraform

Production-grade AWS data pipeline demonstrating ETL orchestration, data lake architecture, and infrastructure-as-code with defence-grade security controls. Built as a POC for the Ncounter Data Engineer role.

## Architecture Overview

```
                          ┌─────────────────────────────────────────────────┐
                          │              AWS Data Pipeline                   │
                          │                                                  │
  Source Systems          │  S3 Data Lake          Glue ETL         Redshift │
  ─────────────           │  ──────────────         ────────         ─────── │
  CSV/JSON/Parquet  ──►   │  raw/        ──► Glue Job ──►  curated/ ──►  DW  │
  API events        ──►   │  curated/         (PySpark)              Athena  │
  Streaming data    ──►   │  refined/                                Query   │
                          │                                          Layer   │
                          │       Step Functions Orchestration               │
                          └─────────────────────────────────────────────────┘
```

## Components

| Component | Technology | Purpose |
|-----------|------------|---------|
| Data ingestion | AWS Glue (Python/PySpark) | ETL from raw S3 to curated zone |
| Transformation | AWS Glue + PySpark | Data cleansing, schema enforcement, enrichment |
| Data warehouse | Amazon Redshift | Analytical storage with optimised distribution keys |
| Query layer | Amazon Athena | Serverless S3 querying for ad-hoc analytics |
| Orchestration | AWS Step Functions | Pipeline workflow management with error handling |
| Infrastructure | Terraform | IaC for all AWS resources |
| CI/CD | GitHub Actions | Automated test, lint, and deploy pipeline |
| Monitoring | CloudWatch | Job metrics, alarms, and data quality dashboards |

## Security Controls

- **IAM least-privilege**: Separate IAM roles per Glue job with resource-scoped S3 and Redshift permissions
- **S3 encryption**: Server-side encryption (SSE-KMS) on all S3 buckets
- **Redshift encryption**: KMS-encrypted Redshift cluster with VPC-only access
- **VPC endpoints**: S3 and Glue VPC endpoints preventing data traversal over public internet
- **Secrets Manager**: Database credentials managed via AWS Secrets Manager (no hardcoded secrets)
- **CloudTrail**: Full API audit logging enabled across all data plane operations

## Repository Structure

```
ncounter-aws-secure-data-pipeline-poc/
├── glue_jobs/
│   ├── ingest_raw_to_curated.py        # PySpark ETL: raw S3 → curated S3
│   ├── transform_curated_to_refined.py # PySpark: cleansing + enrichment
│   └── load_refined_to_redshift.py     # Glue: curated → Redshift load
├── step_functions/
│   └── pipeline_state_machine.json     # Step Functions workflow definition
├── terraform/
│   ├── main.tf                         # Root module
│   ├── variables.tf                    # Input variables
│   ├── outputs.tf                      # Stack outputs
│   ├── modules/
│   │   ├── s3_data_lake/               # S3 buckets with encryption + lifecycle
│   │   ├── glue/                       # Glue database, crawlers, jobs
│   │   ├── redshift/                   # Redshift cluster + subnet group
│   │   └── step_functions/             # State machine + IAM role
├── sql/
│   ├── redshift_schema.sql             # Redshift table DDL with distribution keys
│   └── athena_views.sql                # Athena views over S3 curated zone
├── tests/
│   ├── test_ingest_job.py              # Unit tests for ingestion logic
│   └── test_transform_job.py           # Unit tests for transformation logic
├── .github/
│   └── workflows/
│       └── deploy.yml                  # CI/CD: test → lint → terraform apply
├── requirements.txt
└── README.md
```

## Running Locally (Development)

```bash
# Install dependencies
pip install -r requirements.txt

# Run unit tests
pytest tests/ -v

# Validate Terraform configuration
cd terraform/
terraform init
terraform validate
terraform plan -var-file="dev.tfvars"
```

## Deployment

The GitHub Actions pipeline handles deployment on merge to `main`:

1. Runs Python unit tests (`pytest`)
2. Lints Glue job scripts (`flake8`)
3. Validates Terraform (`terraform validate`)
4. Plans infrastructure changes
5. Applies Terraform on approval (manual gate for prod)

## Data Flow

1. **Ingestion**: Source data lands in `s3://data-lake-raw/` (CSV, JSON, Parquet)
2. **ETL — Raw → Curated**: Glue job validates schema, applies type casting, writes Parquet to `s3://data-lake-curated/`
3. **Transform — Curated → Refined**: Glue job applies business rules, enrichment, deduplication; writes to `s3://data-lake-refined/`
4. **Load — Refined → Redshift**: COPY command loads refined Parquet into Redshift staging tables, then UPSERT into production tables
5. **Query**: Athena views expose curated/refined zones for ad-hoc SQL queries without Redshift load

## Technology Stack

- **Python 3.11** / PySpark 3.4
- **AWS Glue 4.0** (PySpark runtime)
- **Amazon Redshift** (ra3.xlplus, 2-node cluster)
- **Amazon Athena** (engine v3)
- **AWS Step Functions** (Express Workflows)
- **Terraform 1.7+**
- **GitHub Actions**

## Author

Haswanth Varma Gangaraju — [github.com/haswanth-gangaraju](https://github.com/haswanth-gangaraju)
