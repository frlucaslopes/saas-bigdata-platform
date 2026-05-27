# Databricks notebook source
# Célula 1
# ✓ Contagem Bronze → Silver → Gold

print("===== BRONZE =====")

print(
    "Customers:",
    spark.table(
        "workspace.saas_platform.bronze_customers"
    ).count()
)

print(
    "Payments:",
    spark.table(
        "workspace.saas_platform.bronze_payments"
    ).count()
)

print(
    "Events:",
    spark.table(
        "workspace.saas_platform.bronze_events"
    ).count()
)

print("\n===== SILVER =====")

print(
    "Customers:",
    spark.table(
        "workspace.saas_platform.silver_customers"
    ).count()
)

print(
    "Payments:",
    spark.table(
        "workspace.saas_platform.silver_payments"
    ).count()
)

print(
    "Events:",
    spark.table(
        "workspace.saas_platform.silver_events"
    ).count()
)

print("\n===== GOLD =====")

print(
    "Revenue:",
    spark.table(
        "workspace.saas_platform.gold_revenue_metrics"
    ).count()
)

print(
    "Customer:",
    spark.table(
        "workspace.saas_platform.gold_customer_metrics"
    ).count()
)

print(
    "Product:",
    spark.table(
        "workspace.saas_platform.gold_product_metrics"
    ).count()
)

print(
    "Marketing:",
    spark.table(
        "workspace.saas_platform.gold_marketing_metrics"
    ).count()
)

# COMMAND ----------

# Célula 2
# ✓ carregar tabelas

from pyspark.sql.functions import *

customers = spark.table(
    "workspace.saas_platform.silver_customers"
)

subscriptions = spark.table(
    "workspace.saas_platform.silver_subscriptions"
)

payments = spark.table(
    "workspace.saas_platform.silver_payments"
)

# COMMAND ----------

# Célula 3
# ✓ clientes duplicados

duplicate_customers = (
    customers
    .groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
)

display(duplicate_customers)

# COMMAND ----------

# Célula 4
# ✓ MRR negativo

negative_mrr = (
    subscriptions
    .filter(col("mrr") < 0)
)

display(negative_mrr)

# COMMAND ----------

# Célula 5
# ✓ status inválidos

valid_status = [
    "active",
    "trial",
    "paused",
    "churned"
]

invalid_status = (
    subscriptions
    .filter(
        ~col("status").isin(valid_status)
    )
)

display(invalid_status)

# COMMAND ----------

# Célula 6
# ✓ subscriptions órfãs

orphan_subscriptions = (
    subscriptions.join(
        customers,
        "customer_id",
        "left_anti"
    )
)

display(orphan_subscriptions)