# Retail Customer & Orders Lakehouse

End-to-end data engineering project using **Databricks Free Edition, Apache Spark, PySpark, Delta Lake, Unity Catalog, Lakeflow Jobs, Python, SQL, and GitHub**.

> **Portfolio / learning implementation:** This repository demonstrates an enterprise-style lakehouse design in Databricks Free Edition. It is not a claim of a production deployment or that enterprise-grade security controls are enabled.

> **Corrected version** of [balajil1982/retail-customer-orders-lakehouse](https://github.com/balajil1982/retail-customer-orders-lakehouse) by Balaji Lakshminarayanan. See [section 16](#16-corrections-in-this-version) for what changed.

## 1. Project overview

This project implements a retail customer and orders data platform using the **Medallion Architecture**. Sample customer and order CSV files are generated and stored in a Unity Catalog Volume. Data is processed through Bronze, Silver, and Gold layers and evaluated using a reusable data-quality framework.

The project demonstrates:

- Source data generation and ingestion.
- Bronze Delta persistence with ingestion metadata.
- Silver standardization, validation, deduplication, and rejected-record handling.
- Gold business aggregations and KPIs.
- Reusable Python engineering utilities, decorators, logging, and retry handling.
- Data-quality rules and Bronze-to-Silver / Gold reconciliation.
- Lakeflow Jobs orchestration.
- Unity Catalog table registration and lineage inspection.
- Git-based project versioning and portfolio documentation.

## 2. Business scenario

A retail business needs trusted customer and order information for customer-level and state-level sales reporting. Source data can contain missing fields, invalid email addresses, inconsistent state casing, duplicate orders, invalid order amounts, and customer references that do not exist in the approved customer dataset.

The pipeline preserves raw input, applies explicit validation rules, separates rejected records, and publishes business-ready aggregates.

## 3. Technology stack

| Area | Technology |
|---|---|
| Platform | Databricks Free Edition |
| Compute | Serverless |
| Processing | Apache Spark / PySpark |
| Storage | Delta Lake |
| Governance and catalog | Unity Catalog |
| Orchestration | Lakeflow Jobs |
| Languages | Python, SQL |
| Version control | Git / GitHub |
| Data architecture | Medallion (Bronze, Silver, Gold) |

## 4. Solution architecture

```mermaid
flowchart TD
    A["Retail source CSV files<br/>Customers and Orders"]
    B["Unity Catalog Volume<br/>Landing"]
    C["Bronze Layer<br/>Raw Delta + ingestion metadata"]
    D["Silver Layer<br/>Standardize, validate, deduplicate"]
    R["Rejected Records<br/>Customer and order rejects"]
    E["Gold Layer<br/>Customer, state and order KPIs"]
    Q["Data Quality Framework<br/>Rules and reconciliation"]
    G["Unity Catalog<br/>Tables, metadata and lineage"]
    J["Lakeflow Jobs<br/>Pipeline orchestration"]

    A --> B --> C --> D
    D --> R
    D --> E
    E --> Q
    C -. governed tables .-> G
    D -. governed tables .-> G
    E -. governed tables .-> G
    J -. orchestrates .-> C
    J -. orchestrates .-> D
    J -. orchestrates .-> E
    J -. orchestrates .-> Q
```

### Medallion layers

| Layer | Responsibility | Main tables / objects |
|---|---|---|
| Landing | Source CSV files | `landing/customers`, `landing/orders` |
| Bronze | Raw source preservation and ingestion metadata | `bronze_customers`, `bronze_orders` |
| Silver | Standardization, validation, deduplication, referential checks | `silver_customers`, `silver_orders` |
| Rejected | Records failing defined processing rules | `rejected_customers`, `rejected_orders` |
| Gold | Business-ready aggregations | `gold_customer_sales`, `gold_state_sales`, `gold_order_summary` |
| Data quality | Rule-level outcomes and reporting | `dq_rule_results`, `dq_rejected_records`, `dq_summary` |

## 5. Unity Catalog objects

- **Catalog:** `retail_lakehouse`
- **Schema:** `customer_orders`
- **Volume:** `landing`
- **Landing path:** `/Volumes/retail_lakehouse/customer_orders/landing`

The project verification captured 12 permanent tables in `retail_lakehouse.customer_orders`.

## 6. Notebook implementation

| Notebook | Purpose |
|---|---|
| `01_Project_Setup` | Catalog, schema, and landing-volume setup |
| `02_Source_Data_Generation` | Generate sample customer and order source files |
| `03_Customers_Bronze_Layer` | Ingest raw customer data into Bronze |
| `04_Customers_Silver_Layer` | Standardize and validate customers; separate rejects |
| `05_Orders_Bronze_Layer` | Ingest raw order data into Bronze |
| `06_Orders_Silver_Layer` | Validate, deduplicate, and check customer references |
| `07_Gold_Aggregations` | Customer, state, and overall order KPIs |
| `08_Python_Engineering_Utilities` | Logging, decorators, retry, schema, and quality utilities |
| `09_Data_Quality_Framework` | Rule evaluation, reconciliation, rejected records, and summary |
| `10_Run_Unit_Tests` | Runs the `tests/` suite on Databricks compute |

## 7. Sample data and expected validation outcomes

The sample dataset was designed to include data-quality scenarios rather than only clean records.

### Customers

- 8 source/Bronze records.
- 5 valid Silver customer records.
- 3 rejected customer records: missing email, invalid email, and missing state.

### Orders

- 12 source/Bronze records.
- 6 valid Silver orders.
- 6 rejected order records, including a duplicate order, a negative amount, and orders with customer references not present in the approved Silver customer set.

### Gold business results

Based on the sample records used in the notebooks:

| KPI | Expected value |
|---|---:|
| Approved customers | 5 |
| Active customers | 4 |
| Valid orders | 6 |
| Total revenue | $2,350.00 |
| Average order value | $391.67 |
| Highest order value | $600.00 |
| Lowest order value | $150.00 |

Expected customer-level sales:

| Customer | Orders | Revenue |
|---|---:|---:|
| John Smith | 2 | $400.00 |
| David Miller | 2 | $800.00 |
| Sarah Wilson | 1 | $600.00 |
| Robert Brown | 0 | $0.00 |
| Michael Clark | 1 | $550.00 |

Expected state-level revenue:

| State | Orders | Revenue |
|---|---:|---:|
| Texas | 3 | $1,350.00 |
| California | 1 | $600.00 |
| Virginia | 2 | $400.00 |
| New York | 0 | $0.00 |

These are expected results derived from the sample records. Use current execution outputs and evidence screenshots when reporting actual run results.

## 8. Data quality framework

The framework runs 24 rules:

- 10 Bronze rules (`BC001`-`BC005`, `BO001`-`BO005`, MEDIUM severity) measure the incoming data. They are expected to fail when the source has bad records.
- 10 Silver rules (`C001`-`C005`, `O001`-`O005`, HIGH severity) confirm the cleansing worked.
- 2 Bronze-to-Silver reconciliation rules and 2 Gold consistency rules, also HIGH severity.

With the sample data, 18 rules should pass and 6 Bronze rules should fail (`BC003`, `BC004`, `BC005`, `BO002`, `BO004`, `BO005`), giving a score of 75%.

Implemented quality output tables:

- `dq_rule_results`
- `dq_rejected_records`
- `dq_summary`

Each run appends to these tables with its own `run_id`, so quality can be tracked over time. A failed Bronze rule is only reported. A failed HIGH severity rule stops notebook 09 after the results are saved.

## 9. Lakeflow Jobs orchestration

The workflow is named:

`Retail_Customer_Orders_Lakehouse_Pipeline`

The intended task dependency design is shown below. Customers Bronze and Orders Bronze can run after source generation; Customers Silver and Orders Silver depend on their respective Bronze outputs, and Orders Silver also depends on Customers Silver for customer-reference validation. Gold runs after the Silver outputs, followed by the data-quality framework.

```mermaid
flowchart TD
    A["02 Source Data Generation"]
    B["03 Customers Bronze"]
    C["05 Orders Bronze"]
    D["04 Customers Silver"]
    E["06 Orders Silver"]
    F["07 Gold Aggregations"]
    H["09 Data Quality Framework"]

    A --> B
    A --> C
    B --> D
    C --> E
    D --> E
    D --> F
    E --> F
    F --> H
```

The job is defined in `jobs/retail_job.yml` and included by `databricks.yml`, so it can be deployed with `databricks bundle deploy`. Run notebook 01 once before the first job run.

Notebook 08 is a utility demonstration notebook and is not a required task in the main pipeline.

## 10. Unity Catalog governance

Recorded by the original author in his workspace:

- Catalog `retail_lakehouse` and schema `customer_orders` exist.
- The project schema contains 12 permanent tables.
- Gold table metadata was inspected.
- Unity Catalog lineage for `gold_customer_sales` displayed `silver_orders` and `silver_customers` as upstream tables, with related notebook and job assets.

### Permission review

`SHOW GRANTS` queries were executed for the catalog, schema, and Gold table. Those queries returned no rows in the captured results. This is documented as **no explicit grant rows returned**, not as proof that no one has access.

Table owner was not conclusively captured in the available evidence and should be verified separately before claiming ownership.

See [`architecture/governance.md`](architecture/governance.md).

## 11. Repository structure

```text
retail-customer-orders-lakehouse/
├── README.md
├── databricks.yml
├── requirements-dev.txt
├── architecture/
├── evidence/
├── jobs/
│   └── retail_job.yml
├── notebooks/
│   ├── 01_Project_Setup.ipynb
│   ├── ...
│   └── 10_Run_Unit_Tests.ipynb
├── sql/
├── src/
│   ├── data_quality.py
│   ├── transformations.py
│   └── utilities.py
└── tests/
```

Notebooks 04, 06, 07, 08 and 09 import from `src/`, so the repository must be opened as a Databricks Git folder with its folder structure intact.

## 12. How to reproduce

1. Open a Databricks workspace with Unity Catalog and Serverless compute available.
2. Import or clone this repository into a Databricks Git folder.
3. Run notebooks in order from `01_Project_Setup` through `09_Data_Quality_Framework`.
4. Confirm that the catalog, schema, and landing volume are available.
5. Verify the expected Bronze, Silver, rejected, Gold, and DQ tables.
6. Configure the Lakeflow Job using the dependency graph above.
7. Run the job manually and inspect task outputs.
8. Review Unity Catalog table metadata and lineage.
9. Capture current execution screenshots in `evidence/`.

Exact UI options and Free Edition capabilities can change. Confirm available features in the workspace before applying any administrative or security configuration.

## 13. Limitations and future enhancements

This is an enterprise-style learning and portfolio implementation on Databricks Free Edition. It does not claim that production-grade access controls, enterprise identity integration, CI/CD deployment, monitoring, or service-level objectives have been fully implemented.

Potential next enhancements:

- Run the unit tests automatically in CI.
- Parameterize notebooks and jobs for environments.
- Add incremental ingestion and late-arriving data handling.
- Add schema evolution and data-contract enforcement.
- Add richer DQ thresholds, severity routing, and alerting.
- Add dashboarding over Gold and DQ summary tables.
- Add CI checks and deployment automation.

## 14. Implementation evidence

See [`evidence/README.md`](evidence/README.md) for the screenshots to capture after a run.

Do not commit access tokens, credentials, secrets, or confidential customer data.

## 15. Author and project status

**Original author:** Balaji Lakshminarayanan

- [LinkedIn](https://linkedin.com/in/balaji-l-14526b1b/)
- [GitHub profile](https://github.com/balajil1982)

This repository is a technical portfolio demonstration of Databricks lakehouse engineering, orchestration, data quality, and governance concepts. The core notebook workflow and workspace artifacts have been developed; continue to update this README and the evidence folder as further validation, tests, and enhancements are completed.

## 16. Corrections in this version

- Renamed the notebooks so they match the job definition, and added `databricks.yml`.
- Replaced hardcoded sample counts with checks against the source or Silver data.
- Rejected duplicate customers instead of dropping them, which broke reconciliation.
- Standardized customer IDs so they match the IDs on orders.
- Turned unparseable dates and amounts into rejected records. Under ANSI mode, the default on serverless, they would have raised an error.
- Used one ranking to choose the kept order and the rejected duplicates.
- Kept the real source file path in `bronze_orders`.
- Added Bronze quality rules and run history to the data-quality tables.
- Made the notebooks use `src/`, so the unit tests cover the code that runs.

Still a full reload: each run overwrites the Bronze, Silver and Gold tables. Incremental loading is listed under future enhancements.
