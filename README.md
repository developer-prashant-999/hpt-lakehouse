# Hospital Price Lakehouse

An end-to-end data project that turns published US hospital price files into a tested star schema and a dashboard, using Databricks Free Edition and dbt Core.

**The data:** CMS requires US hospitals to publish their prices in machine-readable files (MRFs). The files contain prices only, with no patient information.

## Architecture

```text
Hospital CSV files
      |  uploaded to a Unity Catalog volume
      v
BRONZE   Auto Loader, rows kept as published      699,722 rows
      |
      v
SILVER   cleaned, typed, checked, item_key added  699,722 rows, 0 quarantined
      |
      v
GOLD     dbt star schema, repeats removed         685,220 prices
      |
      v
Dashboard
```

A Databricks job runs the pipeline (bronze and silver) first, then `dbt build` (gold and tests).

## Tools

| Area | Tool |
| --- | --- |
| Governance and storage | Unity Catalog, volumes, Delta tables |
| Ingestion | Auto Loader |
| Bronze and silver | Lakeflow Spark Declarative Pipelines (Python) |
| Gold and tests | dbt Core with dbt-databricks |
| Orchestration | Lakeflow Jobs |
| Dashboard | Databricks AI/BI dashboard |
| CI | GitHub Actions |

## Data

| Hospital | State | Rows loaded | Prices in gold | Items | Payer plans |
| --- | --- | --- | --- | --- | --- |
| Sidney Health Center | MT | 479,407 | 479,407 | 48,455 | 10 |
| Lawrence Memorial Hospital | KS | 220,315 | 205,813 | 12,653 | 26 |

The CSV files are not stored in this repository.

## Gold model

One row in `fct_prices` is one distinct price, for one item, payer and plan, at one hospital.

| Table | One row is |
| --- | --- |
| `fct_prices` | One distinct price |
| `dim_item` | One item or service |
| `dim_payer` | One payer and plan |
| `dim_hospital` | One hospital |

There are 13 dbt tests: unique and not-null keys, plus relationship tests from the fact table to each dimension.

## Main challenge: repeated rows

After cleaning, about 20,000 rows looked like repeats of the same item, payer and plan.

1. **Different items looked the same.** The first item key left out drug size, drug unit and list price. Adding them cleared all 1,820 extra rows at Sidney and 3,190 at Lawrence.
2. **The same price was listed more than once.** Of the 7,736 groups still repeating at Lawrence, 7,246 had the same price details and 490 had different dollar prices.
3. **The rule in gold:** keep one row when the price details match, and keep every row where the dollar price differs. This removed 14,502 rows.

Silver keeps every published row, so the rule can be changed and gold rebuilt.

## What the data shows

Median negotiated dollar price for six common services (outpatient, or listed for both settings):

| Service | Code | Sidney | Lawrence |
| --- | --- | --- | --- |
| Brain MRI without contrast | 70551 | $321.19 | $245.11 |
| Chest X-ray, 2 views | 71046 | $54.25 | $89.40 |
| CT abdomen and pelvis with contrast | 74177 | $493.59 | $358.40 |
| Metabolic blood panel | 80053 | $142.50 | $10.77 |
| Complete blood count | 85025 | $94.05 | $8.55 |
| Emergency visit, level 3 | 99283 | $383.36 | $280.43 |

**Limits:** this is a small sample, the payer mix differs by hospital, and some rows may be doctor fees rather than hospital fees. Sidney's two blood test medians are based on only 10 prices each. These figures do not show that one hospital is more expensive overall.

## Project structure

```text
.github/workflows/   CI checks
dbt/                 gold models, seed and tests
src/setup/           catalog, schema and volume setup
src/pipeline/        bronze and silver pipeline code
```

## Run the gold layer

Needs the bronze and silver pipeline to have run first.

```bash
pip install dbt-databricks
cd dbt
export DBT_DATABRICKS_HOST="<workspace host, without https://>"
export DATABRICKS_HTTP_PATH="<SQL warehouse HTTP path>"
read -s DATABRICKS_TOKEN && export DATABRICKS_TOKEN
dbt build --profiles-dir .
```

Secrets are read from environment variables and are never stored in the repository.

## Not built yet

- Files in the wide CSV layout, where each payer has its own columns
- Separate production catalog and automated deployment
- History of price changes between file versions
- Row-level checks that separate doctor fees from hospital fees
