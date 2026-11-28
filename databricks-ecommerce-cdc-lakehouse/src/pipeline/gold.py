# Gold layer: business-ready materialized views.
#
# The key advanced pattern here is the POINT-IN-TIME join: each order is
# matched to the version of the customer that was valid *when the order was
# placed*, using the SCD2 validity window (__START_AT, __END_AT).

import sys

sys.path.append(spark.conf.get("bundle.sourcePath", "."))  # noqa: F821

import dlt  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from ecom_lakehouse import transforms as T  # noqa: E402


@dlt.table(
    name="gold_orders_enriched",
    comment="Orders joined to the customer version valid at order time (point-in-time) "
    "and to the current product catalogue.",
    table_properties={"quality": "gold"},
)
def gold_orders_enriched():
    orders = spark.read.table("silver_fact_orders").alias("o")  # noqa: F821
    customers = spark.read.table("silver_dim_customers").alias("c")  # noqa: F821
    products = spark.read.table("silver_dim_products").alias("p")  # noqa: F821

    pit_condition = (
        (F.col("o.customer_id") == F.col("c.customer_id"))
        & (F.col("o.order_ts") >= F.col("c.__START_AT"))
        & (F.col("c.__END_AT").isNull() | (F.col("o.order_ts") < F.col("c.__END_AT")))
    )

    return (
        orders.join(customers, pit_condition, "left")
        .join(products, F.col("o.product_id") == F.col("p.product_id"), "left")
        .select(
            "o.order_id",
            "o.order_ts",
            "o.order_date",
            "o.channel",
            "o.customer_id",
            F.coalesce("c.city", F.lit("UNKNOWN")).alias("customer_city_at_order"),
            F.coalesce("c.country", F.lit("UNKNOWN")).alias("customer_country_at_order"),
            F.coalesce("c.loyalty_tier", F.lit("UNKNOWN")).alias("loyalty_tier_at_order"),
            "o.product_id",
            F.coalesce("p.category", F.lit("UNKNOWN")).alias("category"),
            "o.quantity",
            "o.unit_price",
            "o.line_amount",
        )
    )


@dlt.table(
    name="gold_daily_revenue",
    comment="Daily revenue, orders and units by category and customer country.",
    table_properties={"quality": "gold"},
)
def gold_daily_revenue():
    return (
        spark.read.table("gold_orders_enriched")  # noqa: F821
        .groupBy("order_date", "category", "customer_country_at_order")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units"),
            F.sum("line_amount").alias("revenue"),
            F.round(F.avg("line_amount"), 2).alias("avg_line_amount"),
        )
    )


@dlt.table(
    name="gold_customer_ltv",
    comment="Lifetime value and segment for every *current* (non-deleted) customer.",
    table_properties={"quality": "gold"},
)
def gold_customer_ltv():
    current_customers = spark.read.table("silver_dim_customers").where("__END_AT IS NULL")  # noqa: F821
    orders = spark.read.table("silver_fact_orders")  # noqa: F821

    stats = orders.groupBy("customer_id").agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("line_amount").alias("total_revenue"),
        F.min("order_ts").alias("first_order_ts"),
        F.max("order_ts").alias("last_order_ts"),
    )

    days_since_last = F.datediff(F.current_date(), F.to_date("last_order_ts"))

    return (
        current_customers.join(stats, "customer_id", "left")
        .fillna({"total_orders": 0})
        .withColumn("total_revenue", F.coalesce("total_revenue", F.lit(0).cast("decimal(12,2)")))
        .withColumn("days_since_last_order", days_since_last)
        .withColumn("segment", T.customer_segment(F.col("total_revenue"), days_since_last))
        .select(
            "customer_id",
            "full_name",
            "country",
            "loyalty_tier",
            "total_orders",
            "total_revenue",
            "first_order_ts",
            "last_order_ts",
            "days_since_last_order",
            "segment",
        )
    )


@dlt.table(
    name="gold_data_quality_summary",
    comment="Count of quarantined order rows per failed rule per day — a DQ monitoring table.",
    table_properties={"quality": "gold"},
)
def gold_data_quality_summary():
    return (
        spark.read.table("silver_orders_quarantine")  # noqa: F821
        .select(F.to_date("quarantined_at").alias("quarantine_date"), F.explode("failed_rules").alias("rule"))
        .groupBy("quarantine_date", "rule")
        .agg(F.count("*").alias("failed_rows"))
    )
