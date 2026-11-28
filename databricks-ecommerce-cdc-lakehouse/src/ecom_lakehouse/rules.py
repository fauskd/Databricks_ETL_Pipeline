"""Data-quality rules, kept in one place so the pipeline and the tests share them.

Each rule is a SQL boolean expression. Rules are applied as Lakeflow
expectations in the pipeline and as quarantine conditions for bad records.
"""

# --- Customers (CDC feed) --------------------------------------------------
# Hard rules: a record that fails any of these is dropped before the SCD2 merge.
CUSTOMER_RULES = {
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_operation": "operation IN ('INSERT', 'UPDATE', 'DELETE')",
    "valid_event_ts": "event_ts IS NOT NULL",
}

# Soft rules: violations are counted in the pipeline metrics but the row is kept.
CUSTOMER_WARN_RULES = {
    "valid_email": "operation = 'DELETE' OR email RLIKE '^[^@ ]+@[^@ ]+[.][^@ ]+$'",
    "has_country": "operation = 'DELETE' OR country IS NOT NULL",
}

# --- Products (CDC feed) ---------------------------------------------------
PRODUCT_RULES = {
    "valid_product_id": "product_id IS NOT NULL",
    "valid_operation": "operation IN ('INSERT', 'UPDATE', 'DELETE')",
    "valid_event_ts": "event_ts IS NOT NULL",
    "non_negative_price": "operation = 'DELETE' OR price >= 0",
}

# --- Orders (append-only event stream) -------------------------------------
VALID_CHANNELS = ("WEB", "APP", "STORE")

ORDER_RULES = {
    "valid_order_id": "order_id IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_product_id": "product_id IS NOT NULL",
    "positive_quantity": "quantity > 0",
    "non_negative_price": "unit_price >= 0",
    "valid_channel": "channel IN ({})".format(", ".join(f"'{c}'" for c in VALID_CHANNELS)),
    "valid_order_ts": "order_ts IS NOT NULL",
}
