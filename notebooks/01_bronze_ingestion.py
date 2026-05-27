# Databricks notebook source
# =====================================
# BRONZE - Ingestão dos dados raw
# =====================================

customers_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/Volumes/workspace/saas_platform/raw_data/customers.csv")
)

acquisition_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/Volumes/workspace/saas_platform/raw_data/acquisition.csv")
)

subscriptions_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/Volumes/workspace/saas_platform/raw_data/subscriptions.csv")
)

payments_df = (
    spark.read
    .json("/Volumes/workspace/saas_platform/raw_data/payments.jsonl")
)

events_df = (
    spark.read
    .json("/Volumes/workspace/saas_platform/raw_data/events.jsonl")
)

# COMMAND ----------

print("Customers:", customers_df.count())
print("Acquisition:", acquisition_df.count())
print("Subscriptions:", subscriptions_df.count())
print("Payments:", payments_df.count())
print("Events:", events_df.count())

# COMMAND ----------

customers_df.printSchema()

acquisition_df.printSchema()

subscriptions_df.printSchema()

payments_df.printSchema()

events_df.printSchema()

# COMMAND ----------

customers_df.write.mode("overwrite").format("delta").saveAsTable(
    "workspace.saas_platform.bronze_customers"
)

acquisition_df.write.mode("overwrite").format("delta").saveAsTable(
    "workspace.saas_platform.bronze_acquisition"
)

subscriptions_df.write.mode("overwrite").format("delta").saveAsTable(
    "workspace.saas_platform.bronze_subscriptions"
)

payments_df.write.mode("overwrite").format("delta").saveAsTable(
    "workspace.saas_platform.bronze_payments"
)

events_df.write.mode("overwrite").format("delta").saveAsTable(
    "workspace.saas_platform.bronze_events"
)

# COMMAND ----------

spark.sql("SHOW TABLES IN workspace.saas_platform").show()