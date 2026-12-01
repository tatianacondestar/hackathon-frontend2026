# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Carga S3 → ggrrr.s11_campanas.interesados_gold
# MAGIC **Flujo:** Amazon S3 → Spark → Delta Lake (Unity Catalog)  
# MAGIC **Estudiante:** Tatiana Conde | ASE242_FIA

# COMMAND ----------
# MAGIC %md ## 1. Configurar conexión S3

from pyspark.sql.functions import (
    col, when, upper, trim, to_date, year, month, lit
)

# Credenciales S3 (usar Databricks Secrets en producción)
# spark.conf.set("fs.s3a.access.key", dbutils.secrets.get("aws", "access_key"))
# spark.conf.set("fs.s3a.secret.key", dbutils.secrets.get("aws", "secret_key"))

BUCKET    = "tatiana-conde-databricks"
S3_PATH   = f"s3a://{BUCKET}/golden/campanas/04_INTERESADOS_CAMPANAS_SINTETICOS.csv"

# Si aún no tienes S3, usa DBFS (sube el CSV desde la UI de Databricks):
DBFS_PATH = "dbfs:/FileStore/tables/04_INTERESADOS_CAMPANAS_SINTETICOS.csv"

print(f"📂 Ruta S3  : {S3_PATH}")
print(f"📂 Ruta DBFS: {DBFS_PATH}")

# COMMAND ----------
# MAGIC %md ## 2. Leer CSV

# Cambiar a S3_PATH cuando tengas la conexión S3 activa
df_raw = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(DBFS_PATH)

print(f"✅ Registros leídos: {df_raw.count():,}")
print(f"✅ Columnas: {df_raw.columns}")
df_raw.show(5, truncate=False)

# COMMAND ----------
# MAGIC %md ## 3. Transformar a capa Gold

df_gold = df_raw \
    .withColumn("fecha_registro",    to_date(col("fecha_registro"), "yyyy-MM-dd")) \
    .withColumn("anio_registro",     year(col("fecha_registro"))) \
    .withColumn("mes_registro",      month(col("fecha_registro"))) \
    .withColumn("canal_captacion",   trim(col("canal_captacion"))) \
    .withColumn("estado_conversion", trim(col("estado_conversion"))) \
    .withColumn(
        "convirtio",
        when(col("estado_conversion") == "Postuló", 1).otherwise(0)
    ) \
    .withColumn(
        "tipo_canal",
        when(upper(col("canal_captacion")).isin("FACEBOOK", "INSTAGRAM", "TIKTOK"), "Digital")
        .when(upper(col("canal_captacion")).isin("OPEN DAY", "FERIA EDUCATIVA", "VISITA A COLEGIOS"), "Presencial")
        .when(upper(col("canal_captacion")) == "REFERIDOS", "Referido")
        .otherwise("Página Web")
    ) \
    .withColumn(
        "semestre",
        when(col("mes_registro") <= 6, "Semestre 1").otherwise("Semestre 2")
    ) \
    .withColumnRenamed("cod_campaña", "cod_campana") \
    .select(
        "id_interesado", "fecha_registro", "id_proceso_objetivo",
        "cod_campana", "canal_captacion", "tipo_canal",
        "cod_escuela_interes", "id_colegio", "cod_distrito",
        "estado_conversion", "convirtio", "id_postulante",
        "anio_registro", "mes_registro", "semestre"
    )

print(f"✅ Registros transformados: {df_gold.count():,}")
df_gold.show(5)

# COMMAND ----------
# MAGIC %md ## 4. Cargar en Delta Lake — Unity Catalog

# Asegúrate de haber ejecutado sql/01_catalog_schema.sql primero
spark.sql("USE CATALOG ggrrr")
spark.sql("USE SCHEMA s11_campanas")

df_gold.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("ggrrr.s11_campanas.interesados_gold")

count = spark.table("ggrrr.s11_campanas.interesados_gold").count()
print(f"✅ Tabla cargada: ggrrr.s11_campanas.interesados_gold")
print(f"✅ Total registros en Delta: {count:,}")

# COMMAND ----------

# MAGIC %sql
SELECT
    tipo_canal,
    COUNT(*) AS total_leads,
    SUM(convirtio) AS postulantes,
    ROUND(AVG(convirtio) * 100, 2) AS tasa_conversion_pct
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY tipo_canal
ORDER BY total_leads DESC
