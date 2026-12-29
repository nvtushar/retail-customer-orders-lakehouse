"""Reusable PySpark transformations used by the Silver and Gold notebooks."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def parse_date(column_name: str):
    """Parse a yyyy-MM-dd string, returning NULL for anything else.

    Serverless compute runs with ANSI mode on, where to_date() raises an error
    on a bad value. A NULL lets the record be rejected instead.
    """
    return F.when(
        F.trim(F.col(column_name).cast("string")).rlike(
            r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
        ),
        F.expr(f"try_cast(trim(cast(`{column_name}` AS string)) AS date)")
    )


def parse_amount(column_name: str):
    """Cast to decimal(18,2), returning NULL for non-numeric values."""
    return F.expr(f"try_cast(`{column_name}` AS decimal(18,2))")


def standardize_customers(df: DataFrame) -> DataFrame:
    """Standardize customer attributes."""
    return (
        df
        .withColumn("customer_id", F.upper(F.trim(F.col("customer_id"))))
        .withColumn("customer_name", F.initcap(F.trim(F.col("customer_name"))))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("state", F.initcap(F.trim(F.col("state"))))
        .withColumn("signup_date", parse_date("signup_date"))
    )


def standardize_orders(df: DataFrame) -> DataFrame:
    """Standardize order attributes."""
    return (
        df
        .withColumn("order_id", F.upper(F.trim(F.col("order_id"))))
        .withColumn("customer_id", F.upper(F.trim(F.col("customer_id"))))
        .withColumn("order_date", parse_date("order_date"))
        .withColumn("order_amount", parse_amount("order_amount"))
    )


def split_duplicates(
    df: DataFrame,
    key_column: str,
    order_columns: list
) -> tuple:
    """Split into (one kept record per key, the remaining duplicates).

    Both outputs come from the same ranking, so every input record lands in
    exactly one of them. order_columns should make the ranking unambiguous.
    """
    window_spec = Window.partitionBy(key_column).orderBy(
        *[F.col(name).asc_nulls_last() for name in order_columns]
    )
    ranked_df = df.withColumn("_row_number", F.row_number().over(window_spec))

    unique_df = ranked_df.filter(F.col("_row_number") == 1).drop("_row_number")
    duplicate_df = ranked_df.filter(F.col("_row_number") > 1).drop("_row_number")

    return unique_df, duplicate_df


def customer_sales_aggregation(
    customers_df: DataFrame,
    orders_df: DataFrame
) -> DataFrame:
    """Create customer-level sales metrics, including zero-order customers."""
    zero = F.lit(0).cast("decimal(18,2)")

    return (
        customers_df
        .select(
            "customer_id", "customer_name", "email", "state", "signup_date"
        )
        .join(
            orders_df.select(
                "order_id", "customer_id", "order_date", "order_amount"
            ),
            on="customer_id",
            how="left"
        )
        .groupBy(
            "customer_id", "customer_name", "email", "state", "signup_date"
        )
        .agg(
            F.count("order_id").alias("total_orders"),
            F.coalesce(F.sum("order_amount"), zero).alias("total_sales"),
            F.round(
                F.coalesce(F.avg("order_amount"), F.lit(0)), 2
            ).alias("average_order_value"),
            F.coalesce(F.max("order_amount"), zero).alias("highest_order_value"),
            F.coalesce(F.min("order_amount"), zero).alias("lowest_order_value"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date")
        )
    )
