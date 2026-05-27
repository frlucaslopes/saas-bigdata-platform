# Databricks notebook source
from pyspark.sql.functions import *

customers = spark.table("workspace.saas_platform.silver_customers")
acquisition = spark.table("workspace.saas_platform.silver_acquisition")
subscriptions = spark.table("workspace.saas_platform.silver_subscriptions")
payments = spark.table("workspace.saas_platform.silver_payments")
events = spark.table("workspace.saas_platform.silver_events")

# COMMAND ----------

revenue_metrics = (
    payments
    .filter(col("status")=="paid")
    .agg(
        round(sum("amount"),2).alias("total_revenue"),
        round(avg("amount"),2).alias("avg_ticket"),
        count("payment_id").alias("total_transactions")
    )
)

revenue_metrics.write.mode("overwrite") \
    .format("delta") \
    .saveAsTable("workspace.saas_platform.gold_revenue_metrics")

display(revenue_metrics)

# COMMAND ----------

customer_metrics = (
    subscriptions
    .groupBy("customer_id")
    .agg(
        round(sum("mrr"),2).alias("customer_mrr"),
        count("subscription_id").alias("subscriptions_qty")
    )
)

customer_metrics.write.mode("overwrite") \
    .format("delta") \
    .saveAsTable("workspace.saas_platform.gold_customer_metrics")

display(customer_metrics)

# COMMAND ----------

product_metrics = (
    events
    .groupBy(to_date("event_date").alias("date"))
    .agg(
        countDistinct("customer_id").alias("daily_active_customers"),
        count("event_id").alias("events_qty")
    )
)

product_metrics.write.mode("overwrite") \
    .format("delta") \
    .saveAsTable("workspace.saas_platform.gold_product_metrics")

display(product_metrics)

# COMMAND ----------

marketing_metrics = (
    acquisition
    .groupBy("channel")
    .agg(
        round(avg("acquisition_cost"),2).alias("avg_cac"),
        count("customer_id").alias("customers_acquired")
    )
)

marketing_metrics.write.mode("overwrite") \
    .format("delta") \
    .saveAsTable("workspace.saas_platform.gold_marketing_metrics")

display(marketing_metrics)

# COMMAND ----------

spark.sql("SHOW TABLES IN workspace.saas_platform").show()

# COMMAND ----------

from pyspark.sql.functions import *

mrr_arr = (
    subscriptions
    .filter(col("status")=="active")
    .agg(
        round(sum("mrr"),2).alias("mrr")
    )
    .withColumn(
        "arr",
        round(col("mrr")*12,2)
    )
)

mrr_arr.write.mode("overwrite")\
.format("delta")\
.saveAsTable("workspace.saas_platform.gold_mrr_arr")

display(mrr_arr)

# COMMAND ----------

arpu = (
    payments
    .filter(col("status")=="paid")
    .groupBy()
    .agg(
        (
            sum("amount")/
            countDistinct("customer_id")
        ).alias("arpu")
    )
)

arpu.write.mode("overwrite")\
.format("delta")\
.saveAsTable("workspace.saas_platform.gold_arpu")

display(arpu)

# COMMAND ----------

mau = (
    events
    .withColumn(
        "month",
        date_format("event_date","yyyy-MM")
    )
    .groupBy("month")
    .agg(
        countDistinct("customer_id")
        .alias("mau")
    )
)

mau.write.mode("overwrite")\
.format("delta")\
.saveAsTable("workspace.saas_platform.gold_mau")

display(mau)

# COMMAND ----------

churn = (
    subscriptions
    .groupBy()
    .agg(
        (
            (
                sum(
                    when(
                        col("status")=="churned",
                        1
                    ).otherwise(0)
                )
            )
            /
            count("*")
        ).alias("churn_rate")
    )
)

churn.write.mode("overwrite")\
.format("delta")\
.saveAsTable("workspace.saas_platform.gold_churn")

display(churn)

# COMMAND ----------

spark.sql(
"SHOW TABLES IN workspace.saas_platform"
).show()