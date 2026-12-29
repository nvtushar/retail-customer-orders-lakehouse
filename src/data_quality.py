"""Reusable data-quality checks used by the Silver and DQ notebooks."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

EMAIL_PATTERN = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"


def count_missing(df: DataFrame, column_name: str) -> int:
    """Count NULL or blank values in a string column."""
    return df.filter(
        F.col(column_name).isNull()
        | (F.trim(F.col(column_name)) == "")
    ).count()


def duplicate_count(df: DataFrame, key_column: str) -> int:
    """Count records beyond the first for each non-null business key."""
    keyed_df = df.filter(F.col(key_column).isNotNull())
    return (
        keyed_df.count()
        - keyed_df.select(key_column).distinct().count()
    )


def validate_positive_amounts(
    df: DataFrame,
    amount_column: str = "order_amount"
) -> DataFrame:
    """Return orders with missing or non-positive amounts."""
    return df.filter(
        F.col(amount_column).isNull()
        | (F.col(amount_column) <= 0)
    )


def reconcile_counts(
    source_df: DataFrame,
    valid_df: DataFrame,
    rejected_df: DataFrame
) -> dict:
    """Check source-to-valid-and-rejected count reconciliation."""
    source_count = source_df.count()
    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    return {
        "source_count": source_count,
        "valid_count": valid_count,
        "rejected_count": rejected_count,
        "difference": source_count - valid_count - rejected_count,
        "reconciled": source_count == valid_count + rejected_count
    }


def evaluate_quality_rule(
    rule_id: str,
    rule_name: str,
    dataset_name: str,
    total_records: int,
    failed_records: int,
    severity: str = "HIGH"
) -> dict:
    """Turn a failure count into a scored rule result."""
    passed_records = total_records - failed_records

    if total_records == 0:
        quality_score = 100.0
        status = "NOT_APPLICABLE"
    else:
        quality_score = round((passed_records / total_records) * 100, 2)
        status = "PASS" if failed_records == 0 else "FAIL"

    return {
        "rule_id": rule_id,
        "rule_name": rule_name,
        "dataset_name": dataset_name,
        "total_records": int(total_records),
        "passed_records": int(passed_records),
        "failed_records": int(failed_records),
        "quality_score": float(quality_score),
        "severity": severity,
        "status": status
    }


def customer_quality_rules(
    df: DataFrame,
    dataset_name: str,
    id_prefix: str,
    severity: str = "HIGH"
) -> list:
    """Evaluate the customer rules against any layer's customer data."""
    total = df.count()
    invalid_email_count = df.filter(
        (F.trim(F.col("email")) != "")
        & ~F.col("email").rlike(EMAIL_PATTERN)
    ).count()

    checks = [
        ("001", "Customer ID Completeness", count_missing(df, "customer_id")),
        ("002", "Customer ID Uniqueness", duplicate_count(df, "customer_id")),
        ("003", "Email Completeness", count_missing(df, "email")),
        ("004", "Email Format Validity", invalid_email_count),
        ("005", "State Completeness", count_missing(df, "state")),
    ]
    return [
        evaluate_quality_rule(
            id_prefix + number, name, dataset_name, total, failed, severity
        )
        for number, name, failed in checks
    ]


def order_quality_rules(
    df: DataFrame,
    approved_customers_df: DataFrame,
    dataset_name: str,
    id_prefix: str,
    severity: str = "HIGH"
) -> list:
    """Evaluate the order rules against any layer's order data."""
    total = df.count()
    unknown_customer_count = df.join(
        approved_customers_df.select("customer_id").distinct(),
        on="customer_id",
        how="left_anti"
    ).count()

    checks = [
        ("001", "Order ID Completeness", count_missing(df, "order_id")),
        ("002", "Order ID Uniqueness", duplicate_count(df, "order_id")),
        ("003", "Order Customer ID Completeness",
         count_missing(df, "customer_id")),
        ("004", "Positive Order Amount",
         validate_positive_amounts(df).count()),
        ("005", "Customer Referential Integrity", unknown_customer_count),
    ]
    return [
        evaluate_quality_rule(
            id_prefix + number, name, dataset_name, total, failed, severity
        )
        for number, name, failed in checks
    ]


def null_quality_report(df: DataFrame, columns: list) -> DataFrame:
    """Return one row with the NULL count of each selected column."""
    return df.agg(*[
        F.count(F.when(F.col(name).isNull(), 1)).alias(name + "_null_count")
        for name in columns
    ])
