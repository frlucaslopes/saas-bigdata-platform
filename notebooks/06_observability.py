# Databricks notebook source
from pyspark.sql.functions import *
from datetime import datetime

customers = spark.table(
    "workspace.saas_platform.silver_customers"
)

subscriptions = spark.table(
    "workspace.saas_platform.silver_subscriptions"
)

payments = spark.table(
    "workspace.saas_platform.silver_payments"
)

events = spark.table(
    "workspace.saas_platform.silver_events"
)


execution_log = [

("silver_customers",
 customers.count(),
 datetime.now(),
 "SUCCESS"),

("silver_subscriptions",
 subscriptions.count(),
 datetime.now(),
 "SUCCESS"),

("silver_payments",
 payments.count(),
 datetime.now(),
 "SUCCESS"),

("silver_events",
 events.count(),
 datetime.now(),
 "SUCCESS")

]

log_df = spark.createDataFrame(
    execution_log,
    [
        "table_name",
        "rows_processed",
        "execution_time",
        "status"
    ]
)

display(log_df)

# COMMAND ----------

log_df.write.mode("append")\
.format("delta")\
.saveAsTable(
"workspace.saas_platform.pipeline_execution_log"
)

# COMMAND ----------

display(
spark.table(
"workspace.saas_platform.pipeline_execution_log"
)
)