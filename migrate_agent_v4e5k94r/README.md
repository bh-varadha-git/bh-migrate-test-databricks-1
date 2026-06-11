# Enterprise Customer Retention Analytics Platform (scala-repo-2)

Comprehensive migration test fixture for **bh-migrate**: mixed Scala sbt + Python notebooks covering lineage, validation, and bh-engine pipeline emission.

## Core Components

| Asset | Profile | Patterns exercised |
|-------|---------|-------------------|
| `RetentionDriver.scala` | scala_sbt_project | Delta MERGE, typed reads, dbutils, widgets, secrets |
| `CustomerChurnMaster.ipynb` | python_notebook | `%run`, filter helper, JSON read, Delta write, displayHTML |
| `DataCleansing.ipynb` | python_notebook | Helper `%run` target, `clean_metrics()` filter |
| `UsageAnalytics.ipynb` | python_notebook | Multi-source join, filter, groupBy, sort, dedup, limit, withColumn, Parquet + Delta writes |

## Data files

| Path | Used by |
|------|---------|
| `data/customer_profiles.json` | CustomerChurnMaster, UsageAnalytics, RetentionDriver |
| `data/usage_metrics.csv` | UsageAnalytics, RetentionDriver |
| `data/subscription_info.parquet` | ExtendedAnalytics (Scala sbt validation input) |

## Recommended test commands

```bash
# Full migration (spark-plain)
bh-migrate migrate-repo . --validate --validation-work-dir ../testresults-3

# bh-engine JSON pipelines (Python notebooks only)
bh-migrate migrate-repo . --target-format bh-engine --no-validate

# Unit tests (from bh-migrate repo)
pytest tests/test_bh_engine_transformations.py -v
pytest tests/test_lineage_metadata.py -v
pytest tests/test_scala_repo2_fixes.py -v
```

## bh-engine coverage (`UsageAnalytics.ipynb`)

When migrated with `--target-format bh-engine`, `python/UsageAnalytics/pipeline.json` should include:

- **Reader** — JSON + CSV inputs
- **Joiner** — profiles ⋈ metrics on `customerId`
- **Filter** — `region = 'US'` (+ `active = true` from inlined DataCleansing)
- **Aggregator** — groupBy region
- **Sorter** — orderBy region
- **Deduplicator** — dropDuplicates
- **Limit** — top 100 rows
- **Expression** — withColumn tier
- **Writer** — Parquet + Delta outputs
