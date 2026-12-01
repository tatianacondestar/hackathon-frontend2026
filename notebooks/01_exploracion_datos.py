# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Exploración de Datos: Interesados en Campañas
# MAGIC **Dataset:** 04_INTERESADOS_CAMPANAS_SINTETICOS.csv (7,000 registros)  
# MAGIC **Estudiante:** Tatiana Conde | ASE242_FIA

# COMMAND ----------

# Ruta del archivo (DBFS o S3)
DATA_PATH = "dbfs:/FileStore/tables/04_INTERESADOS_CAMPANAS_SINTETICOS.csv"

df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(DATA_PATH)

print(f"Registros: {df.count():,}")
print(f"Columnas : {len(df.columns)}")
df.printSchema()

# COMMAND ----------
# MAGIC %md ## Vista previa

df.show(10, truncate=False)

# COMMAND ----------
# MAGIC %md ## Valores únicos por columna categórica

for c in ["id_proceso_objetivo", "canal_captacion", "estado_conversion", "origen_dato"]:
    print(f"\n--- {c} ---")
    df.groupBy(c).count().orderBy("count", ascending=False).show(truncate=False)

# COMMAND ----------
# MAGIC %md ## Leads por canal de captación

display(df.groupBy("canal_captacion").count().orderBy("count", ascending=False))

# COMMAND ----------
# MAGIC %md ## Registros por año y mes

from pyspark.sql.functions import year, month, to_date

df = df.withColumn("fecha_registro", to_date("fecha_registro", "yyyy-MM-dd"))

df.withColumn("anio", year("fecha_registro")) \
  .groupBy("anio") \
  .count() \
  .orderBy("anio") \
  .show()

# COMMAND ----------
# MAGIC %md ## Guardar en Delta Lake (capa Bronze)

df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/mnt/datalake/bronze/interesados_campanas_raw")

print("Guardado en Delta Lake: /mnt/datalake/bronze/interesados_campanas_raw")
