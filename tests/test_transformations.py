from datetime import date
from decimal import Decimal

from src.transformations import (
    customer_sales_aggregation,
    split_duplicates,
    standardize_customers,
    standardize_orders
)

CUSTOMER_SCHEMA = (
    "customer_id string, customer_name string, email string, "
    "state string, signup_date string"
)
ORDER_SCHEMA = (
    "order_id string, customer_id string, order_date string, "
    "order_amount string"
)


def test_standardize_customers(spark):
    df = spark.createDataFrame(
        [(" c001 ", "john smith", " JOHN@GMAIL.COM ", "virginia",
          "2025-01-10")],
        CUSTOMER_SCHEMA
    )
    result = standardize_customers(df).first()

    assert result.customer_id == "C001"
    assert result.customer_name == "John Smith"
    assert result.email == "john@gmail.com"
    assert result.state == "Virginia"
    assert result.signup_date == date(2025, 1, 10)


def test_standardize_orders(spark):
    df = spark.createDataFrame(
        [(" o1001 ", " c001 ", "2025-09-01", "250.00")], ORDER_SCHEMA
    )
    result = standardize_orders(df).first()

    assert result.order_id == "O1001"
    assert result.customer_id == "C001"
    assert result.order_date == date(2025, 9, 1)
    assert result.order_amount == Decimal("250.00")


def test_unparseable_values_become_null(spark):
    df = spark.createDataFrame(
        [
            ("O1", "C1", "not-a-date", "abc"),
            ("O2", "C1", "2025-13-45", "10.00")
        ],
        ORDER_SCHEMA
    )
    rows = {row.order_id: row for row in standardize_orders(df).collect()}

    assert rows["O1"].order_date is None
    assert rows["O1"].order_amount is None
    assert rows["O2"].order_date is None


def test_split_duplicates_keeps_every_record_once(spark):
    df = spark.createDataFrame(
        [("O1", 2), ("O1", 1), ("O2", 5)], "order_id string, seq int"
    )
    unique_df, duplicate_df = split_duplicates(df, "order_id", ["seq"])

    assert {tuple(r) for r in unique_df.collect()} == {("O1", 1), ("O2", 5)}
    assert [tuple(r) for r in duplicate_df.collect()] == [("O1", 2)]


def test_customer_sales_includes_zero_order_customers(spark):
    customers = standardize_customers(spark.createDataFrame(
        [
            ("C1", "A", "a@b.com", "Texas", "2025-01-01"),
            ("C2", "B", "b@b.com", "Texas", "2025-01-01")
        ],
        CUSTOMER_SCHEMA
    ))
    orders = standardize_orders(spark.createDataFrame(
        [
            ("O1", "c1", "2025-09-01", "100.00"),
            ("O2", "C1", "2025-09-03", "50.00")
        ],
        ORDER_SCHEMA
    ))
    rows = {
        row.customer_id: row
        for row in customer_sales_aggregation(customers, orders).collect()
    }

    assert rows["C1"].total_orders == 2
    assert rows["C1"].total_sales == Decimal("150.00")
    assert rows["C1"].average_order_value == Decimal("75.00")
    assert rows["C1"].lowest_order_value == Decimal("50.00")
    assert rows["C1"].last_order_date == date(2025, 9, 3)
    assert rows["C2"].total_orders == 0
    assert rows["C2"].total_sales == Decimal("0.00")
