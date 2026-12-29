# Solution Architecture

## Purpose

Design an end-to-end retail customer and orders lakehouse on Databricks. The solution ingests customer and order files, preserves raw records, applies validation and transformation rules, creates business aggregates, and records data-quality outcomes.

## Logical architecture

```mermaid
flowchart LR
    subgraph Sources
      C["Customer CSV"]
      O["Order CSV"]
    end
    subgraph Storage
      V["Unity Catalog Volume\nlanding"]
    end
    subgraph Lakehouse
      B1["Bronze Customers"]
      B2["Bronze Orders"]
      S1["Silver Customers"]
      S2["Silver Orders"]
      R1["Rejected Customers"]
      R2["Rejected Orders"]
      G1["Gold Customer Sales"]
      G2["Gold State Sales"]
      G3["Gold Order Summary"]
    end
    subgraph Quality
      Q1["DQ Rule Results"]
      Q2["DQ Rejected Records"]
      Q3["DQ Summary"]
    end
    C --> V
    O --> V
    V --> B1
    V --> B2
    B1 --> S1
    B2 --> S2
    B1 --> R1
    B2 --> R2
    S1 --> S2
    S1 --> G1
    S2 --> G1
    G1 --> G2
    S1 --> G3
    S2 --> G3
    B1 --> Q1
    B2 --> Q1
    S1 --> Q1
    S2 --> Q1
    G1 --> Q1
    G2 --> Q1
    G3 --> Q1
    R1 --> Q2
    R2 --> Q2
    Q1 --> Q3
```

## Components

| Component | Design responsibility |
|---|---|
| Unity Catalog Volume | Stores generated source CSV files |
| Bronze | Preserves raw records and ingestion metadata |
| Silver | Applies data type conversion, normalization, validation, deduplication, and reference checks |
| Rejected tables | Retain records that fail defined Silver processing rules |
| Gold | Publishes customer, state, and overall business aggregates |
| Data Quality Framework | Evaluates rules, reconciles layer counts and KPIs, and persists quality reports |
| Lakeflow Jobs | Orchestrates notebook execution with dependencies |
| Unity Catalog | Registers data assets and provides governance and lineage capabilities |
| GitHub | Stores notebooks and project documentation under version control |

## Processing sequence

1. Generate customer and order CSV source data.
2. Ingest customer and order data into Bronze Delta tables.
3. Standardize and validate customer records; write valid and rejected datasets.
4. Standardize and validate orders; remove duplicate order IDs and check customer references.
5. Aggregate approved Silver data into Gold tables.
6. Run data-quality rules and reconciliation checks.
7. Review job status, table metadata, and lineage.

## Key design decisions

- Raw input is retained in Bronze to support traceability.
- Silver rules are explicit and produce separate rejected datasets.
- Gold aggregations are built from validated Silver records.
- Customer sales use a left join so approved customers with no valid orders can still appear with zero sales.
- Data quality outcomes are persisted as Delta tables for review.
- Lakeflow task dependencies allow independent customer and order Bronze/Silver branches to run in parallel where dependencies permit.

## Operational considerations

For a production deployment, add environment-specific configuration, idempotent incremental processing, structured logging, alerting, secrets management, access-control reviews, automated testing, deployment automation, and defined recovery procedures.
