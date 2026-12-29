# Medallion Architecture

## Overview

The project uses a Bronze, Silver, and Gold pattern to separate raw ingestion, validated data, and business-ready data.

## Bronze layer

**Purpose:** Preserve source records with minimal transformation and add ingestion metadata.

| Table | Source |
|---|---|
| `bronze_customers` | Customer CSV files |
| `bronze_orders` | Order CSV files |

Typical metadata includes ingestion timestamp and source-file information, where supported by the runtime.

## Silver layer

**Purpose:** Produce standardized, validated, deduplicated records.

### Customer processing

- Trim and normalize customer fields, including the customer ID.
- Reject duplicate customer IDs.
- Normalize email casing.
- Validate required customer attributes.
- Validate email format.
- Separate invalid records into `rejected_customers`.
- Persist approved records in `silver_customers`.

### Order processing

- Normalize order and customer identifiers.
- Convert order date and amount to appropriate data types.
- Reject missing or invalid dates and amounts.
- Reject zero or negative amounts.
- Keep one record per order ID and reject the other copies.
- Validate customer references against approved Silver customers.
- Persist approved records in `silver_orders` and rejected records in `rejected_orders`.

## Gold layer

**Purpose:** Publish business-ready metrics.

| Table | Grain | Main measures |
|---|---|---|
| `gold_customer_sales` | One row per approved customer | Orders, sales, average, highest and lowest order value, first/last order date |
| `gold_state_sales` | One row per state | Customers, active customers, orders, sales, average order value |
| `gold_order_summary` | One row per overall dataset | Customers, active customers, orders, revenue, average, highest and lowest order value |

## Expected sample results

The sample implementation uses 5 approved customers and 6 valid orders, producing expected total revenue of $2,350.00.

These figures describe the project's sample dataset, not live business data.

## Rejected data

Rejected records are retained separately rather than silently discarded. This supports issue investigation and makes data-quality outcomes visible to downstream reviewers.

## Design limitations

The project uses generated CSV files to simulate source ingestion. It does not claim a managed CDC connector or a production streaming source. Incremental ingestion, schema evolution, and late-arriving data are possible future enhancements.
