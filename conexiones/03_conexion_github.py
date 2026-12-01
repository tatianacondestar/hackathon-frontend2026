# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Conexión 1: GitHub
# MAGIC **Para qué sirve:** Git Folders, sincronización de notebooks, CI/CD  
# MAGIC **Tipo de conexión (Unity Catalog):** GitHub  
# MAGIC **Credencial:** Personal Access Token (ghp_...)  
# MAGIC **Estudiante:** Tatiana Conde | ASE242_FIA

# COMMAND ----------
# MAGIC %md
# MAGIC ## Cómo crear la conexión en Databricks
# MAGIC 1. Catalog → ⚙️ → Connections → + Add
# MAGIC 2. Tipo: **GitHub**
# MAGIC 3. Token: generado en github.com → Settings → Developer settings →
# MAGIC    Personal access tokens → Generate new token (scopes: repo, workflow)
# MAGIC
# MAGIC ## Cómo crear el Git Folder
# MAGIC 1. Menú lateral → **Repos** → Add Repo
# MAGIC 2. URL: https://github.com/TU_USUARIO/github-databricks
# MAGIC 3. Create Repo

# COMMAND ----------
# MAGIC %md ## Usar el repo desde notebooks (Git operations)

# Listar el contenido del Git Folder
repo_files = dbutils.fs.ls("/Workspace/Repos/TU_USUARIO/github-databricks")
for f in repo_files:
    print(f.name)

# COMMAND ----------
# MAGIC %md ## Consultar la API de GitHub (commits recientes)

import requests

REPO = "TU_USUARIO/github-databricks"
r = requests.get(f"https://api.github.com/repos/{REPO}/commits",
                 headers={"Accept": "application/vnd.github+json"})
if r.status_code == 200:
    for c in r.json()[:5]:
        print(c["sha"][:7], "-", c["commit"]["message"].split("\n")[0])
else:
    print("Repo no accesible (privado o sin token). Usar token para repos privados.")
