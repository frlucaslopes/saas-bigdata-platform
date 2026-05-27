# Databricks notebook source
from pyspark.sql.functions import *

customers_df = spark.table("workspace.saas_platform.bronze_customers")
acquisition_df = spark.table("workspace.saas_platform.bronze_acquisition")
subscriptions_df = spark.table("workspace.saas_platform.bronze_subscriptions")
payments_df = spark.table("workspace.saas_platform.bronze_payments")
events_df = spark.table("workspace.saas_platform.bronze_events")

# COMMAND ----------

customers_silver = (
    customers_df
    .dropDuplicates(["customer_id"])
    .withColumn(
        "company_name",
        initcap(trim(col("company_name")))
    )
    .withColumn(
        "country",
        trim(col("country"))
    )
)

customers_silver.write.mode("overwrite")\
    .format("delta")\
    .saveAsTable("workspace.saas_platform.silver_customers")

# COMMAND ----------

subscriptions_silver = (
    subscriptions_df
    .withColumn(
        "mrr",
        abs(col("mrr"))
    )
    .withColumn(
        "plan_name",
        initcap(col("plan_name"))
    )
)

subscriptions_silver.write.mode("overwrite")\
    .format("delta")\
    .saveAsTable("workspace.saas_platform.silver_subscriptions")

# COMMAND ----------

payments_silver = (
    payments_df
    .dropDuplicates(["payment_id"])
)

payments_silver.write.mode("overwrite")\
    .format("delta")\
    .saveAsTable("workspace.saas_platform.silver_payments")

# COMMAND ----------

events_silver = (
    events_df
    .dropDuplicates(["event_id"])
)

events_silver.write.mode("overwrite")\
    .format("delta")\
    .saveAsTable("workspace.saas_platform.silver_events")

# COMMAND ----------

spark.sql("SHOW TABLES IN workspace.saas_platform").show()

# COMMAND ----------

acquisition_silver = (
    acquisition_df
    .withColumn(
        "channel",
        lower(trim(col("channel")))
    )
)

acquisition_silver.write.mode("overwrite") \
    .format("delta") \
    .saveAsTable("workspace.saas_platform.silver_acquisition")

# COMMAND ----------

spark.sql("SHOW TABLES IN workspace.saas_platform").show()