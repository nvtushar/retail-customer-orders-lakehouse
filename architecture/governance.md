# Unity Catalog Governance

## Catalog structure

```text
retail_lakehouse
└── customer_orders
    ├── landing (Volume)
    ├── bronze_customers
    ├── bronze_orders
    ├── silver_customers
    ├── silver_orders
    ├── rejected_customers
    ├── rejected_orders
    ├── gold_customer_sales
    ├── gold_state_sales
    ├── gold_order_summary
    ├── dq_rule_results
    ├── dq_rejected_records
    └── dq_summary
```

## Workspace observations

These were recorded by the original author in his own workspace, before the corrections in this version.

- Catalog `retail_lakehouse` was visible in Catalog Explorer.
- Schema `customer_orders` was visible.
- `SHOW TABLES IN retail_lakehouse.customer_orders` returned 12 permanent tables.
- `DESCRIBE TABLE EXTENDED` and `DESCRIBE DETAIL` were executed for `gold_customer_sales`.
- A business description was added to Gold tables using table comments.
- The Unity Catalog Lineage tab for `gold_customer_sales` displayed `silver_orders` and `silver_customers` as upstream tables, as well as related notebook and job assets.
- The lineage graph displayed the Silver inputs feeding the Gold Customer Sales table.

## Permissions review – accurate interpretation

The following queries were executed:

```sql
SHOW GRANTS ON CATALOG retail_lakehouse;

SHOW GRANTS ON SCHEMA retail_lakehouse.customer_orders;

SHOW GRANTS ON TABLE
retail_lakehouse.customer_orders.gold_customer_sales;
```

The captured results showed **no rows returned** for these queries.

This observation must not be interpreted as proof that the objects have no access controls or that nobody has access. Effective access can also depend on ownership, inherited privileges, workspace identity, and other platform-level mechanisms. The table owner was not conclusively captured in the evidence reviewed for this project.

Before publishing a claim about ownership or access, inspect the current object details and grants using an identity with the appropriate privileges.

## Proposed least-privilege model

| Persona | Intended access |
|---|---|
| Data Engineer | Read Bronze; write and maintain Silver/Gold as required |
| Data Analyst | Read approved Silver and Gold datasets |
| Business Consumer | Read approved Gold datasets only |
| Platform Administrator | Administer catalog, schema, and access policies |

This is a proposed design model. It is not a statement that these groups or grants have already been created.

## Suggested governance review queries

```sql
SHOW GRANTS ON CATALOG retail_lakehouse;

SHOW GRANTS ON SCHEMA
retail_lakehouse.customer_orders;

SHOW GRANTS ON TABLE
retail_lakehouse.customer_orders.gold_customer_sales;

DESCRIBE TABLE EXTENDED
retail_lakehouse.customer_orders.gold_customer_sales;
```

## Lineage

The verified lineage view for `gold_customer_sales` showed:

- Upstream table: `silver_orders`
- Upstream table: `silver_customers`
- Related notebook: `07_Gold Aggregations`
- Related job and downstream quality notebook assets in the lineage listing

The observed graph proves the Silver-to-Gold relationship for this Gold table. It does not, by itself, prove every Bronze-to-Silver dependency. Inspect the Silver table lineage separately if complete lineage evidence is required.

## Governance evidence checklist

- [x] Catalog and schema visible in Catalog Explorer.
- [x] Twelve permanent project tables listed.
- [x] Gold table metadata inspected.
- [x] Gold table business descriptions added.
- [x] Gold Customer Sales lineage graph inspected.
- [ ] Table owner captured and verified.
- [ ] Effective access model reviewed with authorized principals.
- [ ] Bronze-to-Silver lineage inspected and captured.

## Free Edition scope

This project is implemented in Databricks Free Edition. Document only the governance controls actually available and verified in this workspace. Do not claim enterprise identity integration, compliance certifications, account-level administration, or production security configuration unless separately implemented and evidenced.
