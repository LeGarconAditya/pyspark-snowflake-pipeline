# PySpark + Snowflake Data Pipeline

An automated ETL pipeline that processes supplier data using PySpark and loads it into Snowflake, triggered via GitHub Actions.

## Pipeline Flow
```
CSV Data (suppliers.csv)
        ↓
PySpark (Extract, Transform)
    ├── Filter active suppliers
    ├── Add risk category
    └── Aggregate by category
        ↓
Snowflake (Load)
    ├── ACTIVE_SUPPLIERS table
    └── SUPPLIER_SUMMARY table
        ↓
GitHub Actions (Automated trigger on every push)
```

## Tech Stack

| Tool | Purpose |
|------|---------|
| PySpark 3.5 | Data processing & transformation |
| Snowflake | Cloud data warehouse |
| GitHub Actions | CI/CD pipeline automation |
| Python 3.11 | Runtime |
| pytest | Unit testing |

## Tables Created in Snowflake

**ACTIVE_SUPPLIERS**
| Column | Type |
|--------|------|
| id | INTEGER |
| name | VARCHAR |
| category | VARCHAR |
| country | VARCHAR |
| status | VARCHAR |
| trust_score | FLOAT |
| risk_category | VARCHAR |

**SUPPLIER_SUMMARY**
| Column | Type |
|--------|------|
| category | VARCHAR |
| supplier_count | INTEGER |
| avg_trust_score | FLOAT |

## Setup

### GitHub Secrets Required

| Secret | Value |
|--------|-------|
| `SNOWFLAKE_ACCOUNT` | `mosebfb-kx60478` |
| `SNOWFLAKE_USER` | `LEGARCONADITYA` |
| `SNOWFLAKE_PASSWORD` | your password |
| `SNOWFLAKE_WAREHOUSE` | `COMPUTE_WH` |
| `SNOWFLAKE_DATABASE` | `SNOWFLAKE_LEARNING_DB` |
| `SNOWFLAKE_SCHEMA` | `PUBLIC` |

## Resume Bullet Points

> **PySpark + Snowflake ETL Pipeline** *(Self-initiated)*
> - Built an end-to-end ETL pipeline using PySpark to process supplier data — filtering, transforming, and aggregating records
> - Loaded processed data into Snowflake cloud data warehouse across two tables
> - Automated pipeline execution via GitHub Actions on every code push
> - Implemented risk categorization logic and category-level aggregations using PySpark DataFrame API
> - **Tech:** PySpark, Snowflake, GitHub Actions, Python, pytest