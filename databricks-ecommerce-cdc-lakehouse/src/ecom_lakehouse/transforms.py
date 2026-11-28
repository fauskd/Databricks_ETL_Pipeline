"""Pure PySpark transformations used by the pipeline (and covered by unit tests)."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Data-quality helpers
# ---------------------------------------------------------------------------


def null_safe(rules: dict[str, str]) -> dict[str, str]:
    """Wrap every rule in COALESCE(..., FALSE).

    In SQL, `NULL > 0` is NULL, not FALSE. Making the result explicit means a
    row with a missing value always counts as *failing* the rule, both in the
    expectations and in the quarantine table, so no row falls between the two.
    """
    return {name: f"COALESCE(({expr}), FALSE)" for name, expr in rules.items()}


def all_rules_pass(rules: dict[str, str]) -> str:
    """One SQL expression that is TRUE only when every rule passes."""
    return " AND ".join(f"({expr})" for expr in null_safe(rules).values())


def failed_rules_col(rules: dict[str, str]) -> Column:
    """Array column listing the names of the rules a row violates."""
    checks = [
        F.when(~F.expr(expr), F.lit(name)) for name, expr in null_safe(rules).items()
    ]
    return F.filter(F.array(*checks), lambda x: x.isNotNull())


def with_failed_rules(df: DataFrame, rules: dict[str, str]) -> DataFrame:
    """Add a `failed_rules` array column (empty array = clean row)."""
    return df.withColumn("failed_rules", failed_rules_col(rules))


def split_valid_invalid(df: DataFrame, rules: dict[str, str]) -> tuple[DataFrame, DataFrame]:
    """Split a DataFrame into (valid, quarantined). Every row lands in exactly one."""
    condition = F.expr(all_rules_pass(rules))
    return df.where(condition), with_failed_rules(df.where(~condition), rules)


# ---------------------------------------------------------------------------
# Entity normalisation
# ---------------------------------------------------------------------------


def _clean_str(col: str) -> Column:
    """Trim whitespace and turn empty strings into NULL."""
    trimmed = F.trim(F.col(col))
    return F.when(trimmed == "", None).otherwise(trimmed)


def normalize_customers(df: DataFrame) -> DataFrame:
    """Standardise the raw customer CDC feed."""
    return df.select(
        _clean_str("customer_id").alias("customer_id"),
        F.initcap(_clean_str("full_name")).alias("full_name"),
        F.lower(_clean_str("email")).alias("email"),
        F.initcap(_clean_str("city")).alias("city"),
        F.upper(_clean_str("country")).alias("country"),
        F.upper(_clean_str("loyalty_tier")).alias("loyalty_tier"),
        F.upper(_clean_str("operation")).alias("operation"),
        F.to_timestamp("event_ts").alias("event_ts"),
    )


def normalize_products(df: DataFrame) -> DataFrame:
    """Standardise the raw product CDC feed."""
    return df.select(
        _clean_str("product_id").alias("product_id"),
        _clean_str("product_name").alias("product_name"),
        F.initcap(_clean_str("category")).alias("category"),
        F.col("price").cast("decimal(10,2)").alias("price"),
        F.upper(_clean_str("operation")).alias("operation"),
        F.to_timestamp("event_ts").alias("event_ts"),
    )


def normalize_orders(df: DataFrame) -> DataFrame:
    """Type and enrich the raw order events."""
    quantity = F.col("quantity").cast("int")
    unit_price = F.col("unit_price").cast("decimal(10,2)")
    order_ts = F.to_timestamp("order_ts")
    return df.select(
        _clean_str("order_id").alias("order_id"),
        _clean_str("customer_id").alias("customer_id"),
        _clean_str("product_id").alias("product_id"),
        quantity.alias("quantity"),
        unit_price.alias("unit_price"),
        (quantity * unit_price).cast("decimal(12,2)").alias("line_amount"),
        F.upper(_clean_str("channel")).alias("channel"),
        order_ts.alias("order_ts"),
        F.to_date(order_ts).alias("order_date"),
    )


# ---------------------------------------------------------------------------
# Gold-layer helpers
# ---------------------------------------------------------------------------


def customer_segment(total_revenue: Column, days_since_last_order: Column) -> Column:
    """Simple RFM-style segment used in the customer lifetime value table."""
    return (
        F.when(days_since_last_order.isNull(), F.lit("NO_ORDERS"))
        .when(days_since_last_order > 90, F.lit("CHURN_RISK"))
        .when(total_revenue >= 2000, F.lit("VIP"))
        .when(total_revenue >= 500, F.lit("LOYAL"))
        .otherwise(F.lit("REGULAR"))
    )
