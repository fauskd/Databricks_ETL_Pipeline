from datetime import datetime
from decimal import Decimal

from pyspark.sql import functions as F

from ecom_lakehouse import transforms as T
from ecom_lakehouse.rules import CUSTOMER_RULES, CUSTOMER_WARN_RULES, ORDER_RULES

ORDER_COLS = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "channel", "order_ts"]


def make_orders(spark, rows):
    return spark.createDataFrame(rows, ORDER_COLS)


# --- data-quality helpers ----------------------------------------------------


def test_null_safe_wraps_every_rule():
    wrapped = T.null_safe({"a": "x > 0"})
    assert wrapped == {"a": "COALESCE((x > 0), FALSE)"}


def test_null_value_fails_rule_instead_of_disappearing(spark):
    df = spark.createDataFrame([(None,), (5,)], "quantity INT")
    out = T.with_failed_rules(df, {"positive_quantity": "quantity > 0"}).collect()
    failed = {r.quantity: r.failed_rules for r in out}
    assert failed[None] == ["positive_quantity"]
    assert failed[5] == []


def test_split_puts_every_row_in_exactly_one_bucket(spark):
    raw = make_orders(
        spark,
        [
            ("O1", "C1", "P1", "2", "10.00", "web", "2026-11-01T10:00:00Z"),
            ("O2", None, "P1", "1", "10.00", "web", "2026-11-01T10:00:00Z"),  # null customer
            ("O3", "C1", "P1", "-1", "10.00", "app", "2026-11-01T10:00:00Z"),  # negative qty
            ("O4", "C1", "P1", "1", "10.00", "fax", None),  # bad channel + null ts
        ],
    )
    df = T.normalize_orders(raw)
    valid, bad = T.split_valid_invalid(df, ORDER_RULES)

    assert valid.count() + bad.count() == df.count()
    assert [r.order_id for r in valid.collect()] == ["O1"]

    failures = {r.order_id: set(r.failed_rules) for r in bad.collect()}
    assert failures["O2"] == {"valid_customer_id"}
    assert failures["O3"] == {"positive_quantity"}
    assert failures["O4"] == {"valid_channel", "valid_order_ts"}


# --- normalisation -------------------------------------------------------------


def test_normalize_orders_types_and_amount(spark):
    raw = make_orders(spark, [(" O1 ", "C1", "P1", "3", "19.99", " Web ", "2026-11-01T23:30:00Z")])
    row = T.normalize_orders(raw).collect()[0]

    assert row.order_id == "O1"
    assert row.channel == "WEB"
    assert row.quantity == 3
    assert row.line_amount == Decimal("59.97")
    assert row.order_ts == datetime(2026, 11, 1, 23, 30)
    assert str(row.order_date) == "2026-11-01"


def test_normalize_customers_cleans_strings(spark):
    raw = spark.createDataFrame(
        [("C1", "  anna müller ", "Anna.Muller@Example.COM", "erlangen", "de", "gold", "update", "2026-11-01T10:00:00Z")],
        ["customer_id", "full_name", "email", "city", "country", "loyalty_tier", "operation", "event_ts"],
    )
    row = T.normalize_customers(raw).collect()[0]

    assert row.full_name == "Anna Müller"
    assert row.email == "anna.muller@example.com"
    assert row.city == "Erlangen"
    assert row.country == "DE"
    assert row.operation == "UPDATE"


def test_empty_string_becomes_null(spark):
    raw = spark.createDataFrame(
        [("   ", "x", "a@b.de", "c", "de", "gold", "INSERT", "2026-11-01T10:00:00Z")],
        ["customer_id", "full_name", "email", "city", "country", "loyalty_tier", "operation", "event_ts"],
    )
    df = T.normalize_customers(raw)
    assert df.collect()[0].customer_id is None
    assert df.where(F.expr(T.all_rules_pass(CUSTOMER_RULES))).count() == 0


def test_email_warning_rule(spark):
    df = spark.createDataFrame(
        [("good@shop.de", "UPDATE", "DE"), ("not-an-email", "UPDATE", "DE"), (None, "DELETE", None)],
        "email STRING, operation STRING, country STRING",
    )
    out = {r.email: r.failed_rules for r in T.with_failed_rules(df, CUSTOMER_WARN_RULES).collect()}
    assert out["good@shop.de"] == []
    assert out["not-an-email"] == ["valid_email"]
    assert out[None] == []  # deletes carry no attributes, so they are exempt


# --- gold helpers ---------------------------------------------------------------


def test_customer_segment(spark):
    df = spark.createDataFrame(
        [(3000.0, 10), (800.0, 10), (100.0, 10), (5000.0, 120), (0.0, None)],
        "revenue DOUBLE, days INT",
    )
    out = df.select(T.customer_segment(F.col("revenue"), F.col("days")).alias("s")).collect()
    assert [r.s for r in out] == ["VIP", "LOYAL", "REGULAR", "CHURN_RISK", "NO_ORDERS"]
