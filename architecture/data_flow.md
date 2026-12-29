# Data Flow and Orchestration

## Source paths

The source files are generated under the Unity Catalog Volume:

```text
/Volumes/retail_lakehouse/customer_orders/landing/customers
/Volumes/retail_lakehouse/customer_orders/landing/orders
```

## Lakeflow Job

Job name:

`Retail_Customer_Orders_Lakehouse_Pipeline`

## Task dependency graph

```mermaid
flowchart TD
    A["02 Source Data Generation"] --> B["03 Customers Bronze"]
    A --> C["05 Orders Bronze"]
    B --> D["04 Customers Silver"]
    C --> E["06 Orders Silver"]
    D --> E
    D --> F["07 Gold Aggregations"]
    E --> F
    F --> G["09 Data Quality Framework"]
```

Notebook 08 demonstrates reusable Python engineering utilities and is not a mandatory task in the main data-processing workflow.

## Execution validation

For a repeatable run, verify:

- Source files are present.
- Every task uses the correct notebook path and compute configuration.
- Task dependencies match the graph.
- The final run status is successful.
- Expected table counts and data-quality outputs are refreshed.

## Reliability considerations

Retries should be configured for transient task failures only. Data transformations should be designed to be repeatable, and job-level failure alerts should be configured where the workspace edition supports them.
