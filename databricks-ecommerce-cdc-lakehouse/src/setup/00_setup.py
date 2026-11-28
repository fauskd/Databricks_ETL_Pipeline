# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Creates the Unity Catalog schema and the landing **volume** the data generator writes to.
# MAGIC Safe to run many times (idempotent).

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")  # noqa: F821
dbutils.widgets.text("schema", "ecom_lakehouse")  # noqa: F821

catalog = dbutils.widgets.get("catalog")  # noqa: F821
schema = dbutils.widgets.get("schema")  # noqa: F821

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}` COMMENT 'E-commerce CDC lakehouse'")  # noqa: F821
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.landing COMMENT 'Raw JSON files from source systems'")  # noqa: F821

landing = f"/Volumes/{catalog}/{schema}/landing"
for entity in ("customers", "products", "orders"):
    dbutils.fs.mkdirs(f"{landing}/{entity}")  # noqa: F821

print(f"Ready: {catalog}.{schema} with landing volume at {landing}")
