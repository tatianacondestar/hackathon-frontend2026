# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Transformaciones ETL (Silver → Gold)
# MAGIC **Entrada:** bronze/interesados_campanas_raw  
# MAGIC **Estudiante:** Tatiana Conde | ASE242_FIA

# COMMAND ----------

from pyspark.sql.functions import (
    col, when, upper, trim, year, month, to_date,
    count, sum, avg, round
)

df = spark.read.format("delta").load("/mnt/datalake/bronze/interesados_campanas_raw")

# COMMAND ----------
# MAGIC %md ## 1. Limpieza (Silver)

df_silver = df \
    .withColumn("canal_captacion",   trim(col("canal_captacion"))) \
    .withColumn("estado_conversion", trim(col("estado_conversion"))) \
    .withColumn("fecha_registro",    to_date(col("fecha_registro"), "yyyy-MM-dd")) \
    .dropDuplicates(["id_interesado"])

print(f"Registros silver: {df_silver.count():,}")

# COMMAND ----------
# MAGIC %md ## 2. Columnas derivadas

df_gold = df_silver \
    .withColumn("convirtio",
        when(col("estado_conversion") == "Postuló", 1).otherwise(0)) \
    .withColumn("tipo_canal",
        when(upper(col("canal_captacion")).isin("FACEBOOK", "INSTAGRAM", "TIKTOK"), "Digital")
        .when(upper(col("canal_captacion")).isin("OPEN DAY", "FERIA EDUCATIVA", "VISITA A COLEGIOS"), "Presencial")
        .when(upper(col("canal_captacion")) == "REFERIDOS", "Referido")
        .otherwise("Página Web")) \
    .withColumn("anio_registro", year(col("fecha_registro"))) \
    .withColumn("mes_registro",  month(col("fecha_registro"))) \
    .withColumn("semestre",
        when(col("mes_registro") <= 6, "Semestre 1").otherwise("Semestre 2")) \
    .withColumnRenamed("cod_campaña", "cod_campana")

# COMMAND ----------
# MAGIC %md ## 3. Métricas por campaña (Gold)

df_metricas = df_gold.groupBy("cod_campana", "tipo_canal") \
    .agg(
        count("*").alias("total_leads"),
        sum("convirtio").alias("total_postulantes"),
        round(avg("convirtio") * 100, 2).alias("tasa_conversion_pct")
    ) \
    .orderBy("tasa_conversion_pct", ascending=False)

display(df_metricas)

# COMMAND ----------
# MAGIC %md ## 4. Guardar Gold en Delta

df_gold.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/mnt/datalake/gold/interesados_campanas")

print("Guardado en Delta Lake: /mnt/datalake/gold/interesados_campanas")

# COMMAND ----------
# MAGIC %md ## 5. Verificación

df_check = spark.read.format("delta").load("/mnt/datalake/gold/interesados_campanas")
print(f"Registros gold: {df_check.count():,}")
df_check.groupBy("tipo_canal", "semestre").count().show()
