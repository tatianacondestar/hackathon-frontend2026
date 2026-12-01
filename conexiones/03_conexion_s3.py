# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Conexión 2: Amazon S3
# MAGIC **Para qué sirve:** Leer y escribir CSV/Parquet en buckets S3  
# MAGIC **Tipo de conexión:** Amazon S3  
# MAGIC **Credenciales:** AWS Access Key ID + Secret Access Key  
# MAGIC **Bucket:** tatiana-conde-databricks  
# MAGIC **Ruta del dataset:** golden/campanas/04_INTERESADOS_CAMPANAS_SINTETICOS.csv  
# MAGIC **Estudiante:** Tatiana Conde | ASE242_FIA

# COMMAND ----------
# MAGIC %md
# MAGIC ## Cómo obtener las credenciales
# MAGIC AWS Console → IAM → Users → tu usuario → Security credentials →
# MAGIC Create access key. Guardar en Databricks Secrets:
# MAGIC
# MAGIC `databricks secrets create-scope aws`  
# MAGIC `databricks secrets put-secret aws access_key`  
# MAGIC `databricks secrets put-secret aws secret_key`

# COMMAND ----------
# MAGIC %md ## 1. Configurar credenciales S3

spark.conf.set("fs.s3a.access.key", dbutils.secrets.get("aws", "access_key"))
spark.conf.set("fs.s3a.secret.key", dbutils.secrets.get("aws", "secret_key"))

BUCKET = "tatiana-conde-databricks"

# COMMAND ----------
# MAGIC %md ## 2. Listar el bucket

files = dbutils.fs.ls(f"s3a://{BUCKET}/golden/campanas/")
for f in files:
    print(f.name, f.size, "bytes")

# COMMAND ----------
# MAGIC %md ## 3. Leer el dataset CSV desde S3

df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(f"s3a://{BUCKET}/golden/campanas/04_INTERESADOS_CAMPANAS_SINTETICOS.csv")

print(f"Registros leídos: {df.count():,}")
df.show(5, truncate=False)

# COMMAND ----------
# MAGIC %md ## 4. Escribir resultados en S3 como Parquet

df.groupBy("canal_captacion").count() \
  .write \
  .mode("overwrite") \
  .parquet(f"s3a://{BUCKET}/gold/campanas/leads_por_canal/")

print("Escrito en: s3a://tatiana-conde-databricks/gold/campanas/leads_por_canal/")

# COMMAND ----------
# MAGIC %md ## 5. Verificar lo escrito

spark.read.parquet(f"s3a://{BUCKET}/gold/campanas/leads_por_canal/").show()
