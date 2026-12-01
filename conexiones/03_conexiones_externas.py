# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Resumen: 3 Conexiones Externas en Databricks
# MAGIC **Estudiante:** Tatiana Conde | ASE242_FIA | S08
# MAGIC
# MAGIC | # | Conexión | Tipo | Notebook | Uso |
# MAGIC |---|----------|------|----------|-----|
# MAGIC | 1 | GitHub | GitHub | 03_conexion_github.py | Git Folders, CI/CD |
# MAGIC | 2 | Amazon S3 | Amazon S3 | 03_conexion_s3.py | Archivos CSV/Parquet |
# MAGIC | 3 | Amazon RDS | PostgreSQL | 03_conexion_rds.py | Base relacional |
# MAGIC
# MAGIC Se crean desde: **Catalog → ⚙️ → Connections → + Add**  
# MAGIC Verificación: las 3 deben aparecer con estado **Connected**.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Credenciales necesarias
# MAGIC
# MAGIC **GitHub:** Personal Access Token (ghp_...) con scopes repo y workflow.
# MAGIC Generado en github.com → Settings → Developer settings → PAT.
# MAGIC
# MAGIC **S3:** Access Key ID + Secret Access Key (IAM).
# MAGIC Bucket del proyecto: `tatiana-conde-databricks`
# MAGIC Ruta del dataset: `golden/campanas/04_INTERESADOS_CAMPANAS_SINTETICOS.csv`
# MAGIC
# MAGIC **RDS:** endpoint, puerto 5432, usuario, contraseña.
# MAGIC Crearla en AWS Console → RDS → PostgreSQL → Free tier → Public access: Yes.
