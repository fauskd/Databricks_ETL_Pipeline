# Silver layer: data quality, CDC and history.
#
# - customers -> SCD Type 2 dimension (full history of every change)
# - products  -> SCD Type 1 dimension (latest version only)
# - orders    -> deduplicated fact table + quarantine table for bad rows
#
# `dlt.apply_changes` handles out-of-order events (via sequence_by),
# deletes, and history tracking for us. In newer runtimes the same API is
# also available as `dlt.create_auto_cdc_flow`.

import sys

sys.path.append(spark.conf.get("bundle.sourcePath", "."))  # noqa: F821

import dlt  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from ecom_lakehouse import transforms as T  # noqa: E402
from ecom_lakehouse.rules import (  # noqa: E402
    CUSTOMER_RULES,
    CUSTOMER_WARN_RULES,
    ORDER_RULES,
    PRODUCT_RULES,
)

# ---------------------------------------------------------------------------
# Customers: SCD Type 2
# ---------------------------------------------------------------------------


@dlt.view(name="customers_cdc_clean", comment="Normalised customer CDC events that passed quality rules.")
@dlt.expect_all_or_drop(T.null_safe(CUSTOMER_RULES))
@dlt.expect_all(T.null_safe(CUSTOMER_WARN_RULES))
def customers_cdc_clean():
    return T.normalize_customers(spark.readStream.table("bronze_customers"))  # noqa: F821


dlt.create_streaming_table(
    name="silver_dim_customers",
    comment="Customer dimension with full change history (SCD Type 2). "
    "__START_AT / __END_AT give the validity window of each version.",
    table_properties={"quality": "silver"},
)

dlt.apply_changes(
    target="silver_dim_customers",
    source="customers_cdc_clean",
    keys=["customer_id"],
    sequence_by=F.col("event_ts"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "event_ts"],
    stored_as_scd_type=2,
)

# ---------------------------------------------------------------------------
# Products: SCD Type 1
# ---------------------------------------------------------------------------


@dlt.view(name="products_cdc_clean", comment="Normalised product CDC events that passed quality rules.")
@dlt.expect_all_or_drop(T.null_safe(PRODUCT_RULES))
def products_cdc_clean():
    return T.normalize_products(spark.readStream.table("bronze_products"))  # noqa: F821


dlt.create_streaming_table(
    name="silver_dim_products",
    comment="Current product catalogue (SCD Type 1).",
    table_properties={"quality": "silver"},
)

dlt.apply_changes(
    target="silver_dim_products",
    source="products_cdc_clean",
    keys=["product_id"],
    sequence_by=F.col("event_ts"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation"],
    stored_as_scd_type=1,
)

# ---------------------------------------------------------------------------
# Orders: dedup + quarantine
# ---------------------------------------------------------------------------


@dlt.view(name="orders_typed", comment="Typed order events, before quality checks.")
def orders_typed():
    return T.normalize_orders(spark.readStream.table("bronze_orders"))  # noqa: F821


@dlt.table(
    name="silver_fact_orders",
    comment="Valid, deduplicated order lines. Source delivers at-least-once, "
    "so duplicates are removed within a 1-day watermark.",
    table_properties={"quality": "silver"},
    cluster_by=["order_date"],
)
@dlt.expect_all_or_drop(T.null_safe(ORDER_RULES))
def silver_fact_orders():
    return (
        spark.readStream.table("orders_typed")  # noqa: F821
        .withWatermark("order_ts", "1 day")
        .dropDuplicatesWithinWatermark(["order_id"])
    )


@dlt.table(
    name="silver_orders_quarantine",
    comment="Order rows that failed at least one quality rule, with the rule names.",
    table_properties={"quality": "quarantine"},
)
def silver_orders_quarantine():
    return (
        T.with_failed_rules(spark.readStream.table("orders_typed"), ORDER_RULES)  # noqa: F821
        .where(F.size("failed_rules") > 0)
        .withColumn("quarantined_at", F.current_timestamp())
    )
