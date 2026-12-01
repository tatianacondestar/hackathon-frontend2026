# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Conexión 3: Amazon RDS (PostgreSQL)
# MAGIC **Para qué sirve:** Leer y escribir datos en base relacional PostgreSQL  
# MAGIC **Tipo de conexión (Unity Catalog):** PostgreSQL  
# MAGIC **Datos:** Host (endpoint RDS), puerto 5432, usuario, contraseña  
# MAGIC **Estudiante:** Tatiana Conde | ASE242_FIA

# COMMAND ----------
# MAGIC %md
# MAGIC ## Cómo crear la RDS
# MAGIC AWS Console → RDS → Create database → PostgreSQL → Free tier →
# MAGIC Public access: Yes → abrir puerto 5432 en el Security Group.
# MAGIC Guardar credenciales en Databricks Secrets (scope `rds`).

# COMMAND ----------
# MAGIC %md ## 1. Parámetros de conexión

RDS_HOST     = dbutils.secrets.get("rds", "host")       # xxx.xxxxx.us-east-1.rds.amazonaws.com
RDS_PORT     = "5432"
RDS_DATABASE = "campanas"
RDS_USER     = dbutils.secrets.get("rds", "user")
RDS_PASS     = dbutils.secrets.get("rds", "password")

JDBC_URL = f"jdbc:postgresql://{RDS_HOST}:{RDS_PORT}/{RDS_DATABASE}"
PROPS = {"user": RDS_USER, "password": RDS_PASS, "driver": "org.postgresql.Driver"}

# COMMAND ----------
# MAGIC %md ## 2. Escribir métricas de campaña en RDS

from pyspark.sql.functions import count, sum, avg, round

df_gold = spark.table("ggrrr.s11_campanas.interesados_gold")

df_metricas = df_gold.groupBy("cod_campana", "tipo_canal") \
    .agg(count("*").alias("total_leads"),
         sum("convirtio").alias("total_postulantes"),
         round(avg("convirtio") * 100, 2).alias("tasa_conversion_pct"))

df_metricas.write \
    .jdbc(JDBC_URL, "metricas_campana",
          mode="overwrite", properties=PROPS)

print("Escrito en RDS: tabla metricas_campana")

# COMMAND ----------
# MAGIC %md ## 3. Leer de vuelta para verificar

df_check = spark.read.jdbc(JDBC_URL, "metricas_campana", properties=PROPS)
print(f"Filas leídas de RDS: {df_check.count():,}")
df_check.orderBy("tasa_conversion_pct", ascending=False).show(10)
