-- Databricks notebook source

-- Bloco 1 — Conferir tabelas

USE CATALOG workspace;

USE saas_platform;

SHOW TABLES;

-- COMMAND ----------

-- Bloco 2 — JOIN (receita por cliente)

CREATE OR REPLACE TABLE gold_customer_revenue AS

SELECT

c.customer_id,
c.company_name,
c.segment,
c.industry,

SUM(p.amount) AS total_revenue

FROM silver_customers c

LEFT JOIN silver_payments p
ON c.customer_id=p.customer_id

WHERE p.status='paid'

GROUP BY

c.customer_id,
c.company_name,
c.segment,
c.industry

-- COMMAND ----------


SELECT *
FROM gold_customer_revenue
LIMIT 10;

-- COMMAND ----------


SHOW TABLES;

-- COMMAND ----------

-- Bloco 3 — CTE (LTV)

CREATE OR REPLACE TABLE gold_ltv AS

WITH customer_revenue AS (

SELECT

customer_id,
SUM(amount) AS revenue

FROM silver_payments

WHERE status='paid'

GROUP BY customer_id

)

SELECT

AVG(revenue) AS ltv

FROM customer_revenue

-- COMMAND ----------

SELECT * FROM gold_ltv

-- COMMAND ----------

-- Bloco 4 — Window Function (ranking)

CREATE OR REPLACE TABLE gold_top_customers AS

SELECT *

FROM (

SELECT

customer_id,
SUM(amount) AS revenue,

RANK() OVER(
ORDER BY SUM(amount) DESC
) ranking

FROM silver_payments

WHERE status='paid'

GROUP BY customer_id

)

WHERE ranking<=10

-- COMMAND ----------

SELECT *
FROM gold_top_customers

-- COMMAND ----------


-- Bloco 5 — MAU (Monthly Active Users)

CREATE OR REPLACE TABLE gold_mau_sql AS

SELECT
    date_trunc('month', to_timestamp(event_date)) AS month,
    COUNT(DISTINCT user_id) AS mau

FROM silver_events

WHERE user_id IS NOT NULL

GROUP BY
    date_trunc('month', to_timestamp(event_date))

ORDER BY month;

-- COMMAND ----------


SELECT *
FROM gold_mau_sql
LIMIT 10;

-- COMMAND ----------

-- Bloco 6 — Churn SQL

CREATE OR REPLACE TABLE gold_churn_sql AS

SELECT

COUNT(*) total_customers,

SUM(
CASE
WHEN status='churned'
THEN 1
ELSE 0
END
) churned_customers,

ROUND(

SUM(

CASE
WHEN status='churned'
THEN 1
ELSE 0
END

)*100.0/COUNT(*)

,2

) churn_rate

FROM silver_subscriptions

-- COMMAND ----------

SELECT *
FROM gold_churn_sql

-- COMMAND ----------

SHOW TABLES