from src.data_quality import (
    count_missing,
    customer_quality_rules,
    duplicate_count,
    evaluate_quality_rule,
    order_quality_rules,
    reconcile_counts,
    validate_positive_amounts
)

CUSTOMER_SCHEMA = "customer_id string, email string, state string"


def test_count_missing_includes_blanks(spark):
    df = spark.createDataFrame([("a",), (None,), ("  ",)], "name string")
    assert count_missing(df, "name") == 2


def test_duplicate_count(spark):
    df = spark.createDataFrame(
        [("O1",), ("O1",), ("O2",), (None,)], "order_id string"
    )
    assert duplicate_count(df, "order_id") == 1


def test_positive_amount_validation(spark):
    df = spark.createDataFrame(
        [(100.0,), (-50.0,), (0.0,), (None,)], "order_amount double"
    )
    assert validate_positive_amounts(df).count() == 3


def test_reconciliation(spark):
    source = spark.createDataFrame([(1,), (2,), (3,)], "id int")
    valid = spark.createDataFrame([(1,), (2,)], "id int")
    rejected = spark.createDataFrame([(3,)], "id int")

    assert reconcile_counts(source, valid, rejected)["reconciled"] is True

    result = reconcile_counts(source, valid, rejected.limit(0))
    assert result["reconciled"] is False
    assert result["difference"] == 1


def test_evaluate_quality_rule_statuses():
    assert evaluate_quality_rule("R", "n", "d", 4, 0)["status"] == "PASS"
    failed = evaluate_quality_rule("R", "n", "d", 4, 1)
    assert failed["status"] == "FAIL"
    assert failed["quality_score"] == 75.0
    empty = evaluate_quality_rule("R", "n", "d", 0, 0)
    assert empty["status"] == "NOT_APPLICABLE"


def test_customer_rules_detect_bad_source_data(spark):
    df = spark.createDataFrame(
        [
            ("C1", "a@b.com", "Texas"),
            ("C1", None, "Texas"),
            ("C2", "invalid-email", None)
        ],
        CUSTOMER_SCHEMA
    )
    rules = customer_quality_rules(df, "bronze_customers", "BC")
    failures = {rule["rule_id"]: rule["failed_records"] for rule in rules}

    assert failures == {
        "BC001": 0, "BC002": 1, "BC003": 1, "BC004": 1, "BC005": 1
    }


def test_order_rules_detect_bad_source_data(spark):
    customers = spark.createDataFrame([("C1",)], "customer_id string")
    orders = spark.createDataFrame(
        [("O1", "C1", 10.0), ("O1", "C1", 10.0), ("O2", "C9", -5.0)],
        "order_id string, customer_id string, order_amount double"
    )
    rules = order_quality_rules(orders, customers, "bronze_orders", "BO")
    failures = {rule["rule_id"]: rule["failed_records"] for rule in rules}

    assert failures == {
        "BO001": 0, "BO002": 1, "BO003": 0, "BO004": 1, "BO005": 1
    }
