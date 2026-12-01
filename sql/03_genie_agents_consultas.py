# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Genie Agents — 5 Consultas SQL
# MAGIC **Tabla:** ggrrr.s11_campanas.interesados_gold  
# MAGIC **Estudiante:** Tatiana Conde | ASE242_FIA
# MAGIC
# MAGIC > **Cómo usar con Genie Agents:**  
# MAGIC > 1. Ve a **Genie** en el menú lateral de Databricks  
# MAGIC > 2. Crea un nuevo **Space**  
# MAGIC > 3. Agrega la tabla `ggrrr.s11_campanas.interesados_gold`  
# MAGIC > 4. Escribe las preguntas en lenguaje natural que aparecen en cada sección

# COMMAND ----------
# MAGIC %md
# MAGIC ## Consulta 1 — Efectividad por canal de captación
# MAGIC **Pregunta a Genie:** *"¿Cuál canal de captación tiene mayor tasa de conversión a postulantes?"*

# MAGIC %sql
SELECT
    canal_captacion,
    tipo_canal,
    COUNT(*)                              AS total_leads,
    SUM(convirtio)                        AS total_postulantes,
    ROUND(AVG(convirtio) * 100, 2)       AS tasa_conversion_pct
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY canal_captacion, tipo_canal
ORDER BY tasa_conversion_pct DESC;

# COMMAND ----------
# MAGIC %md
# MAGIC ## Consulta 2 — Ranking de campañas por cantidad de leads
# MAGIC **Pregunta a Genie:** *"¿Qué campañas generaron más leads y cuántos postulantes lograron?"*

# MAGIC %sql
SELECT
    cod_campana,
    COUNT(*)                              AS total_leads,
    SUM(convirtio)                        AS postulantes,
    ROUND(AVG(convirtio) * 100, 2)       AS tasa_conversion_pct,
    RANK() OVER (ORDER BY SUM(convirtio) DESC) AS ranking
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY cod_campana
ORDER BY ranking;

# COMMAND ----------
# MAGIC %md
# MAGIC ## Consulta 3 — Distribución de leads por distrito
# MAGIC **Pregunta a Genie:** *"¿Qué distritos generan más interesados en nuestras campañas?"*

# MAGIC %sql
SELECT
    cod_distrito,
    COUNT(*)                              AS total_leads,
    SUM(convirtio)                        AS postulantes,
    COUNT(DISTINCT cod_campana)           AS campanas_activas
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY cod_distrito
ORDER BY total_leads DESC
LIMIT 15;

# COMMAND ----------
# MAGIC %md
# MAGIC ## Consulta 4 — Tendencia mensual de leads por semestre
# MAGIC **Pregunta a Genie:** *"¿Cómo varió la captación de leads mes a mes en cada semestre?"*

# MAGIC %sql
SELECT
    anio_registro,
    semestre,
    mes_registro,
    COUNT(*)                              AS total_leads,
    SUM(convirtio)                        AS postulantes,
    ROUND(AVG(convirtio) * 100, 2)       AS tasa_conversion_pct
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY anio_registro, semestre, mes_registro
ORDER BY anio_registro, mes_registro;

# COMMAND ----------
# MAGIC %md
# MAGIC ## Consulta 5 — Escuelas con mayor demanda por canal digital
# MAGIC **Pregunta a Genie:** *"¿Qué escuelas reciben más interesados por canales digitales vs presenciales?"*

# MAGIC %sql
SELECT
    cod_escuela_interes,
    tipo_canal,
    COUNT(*)                              AS leads,
    SUM(convirtio)                        AS postulantes,
    ROUND(AVG(convirtio) * 100, 2)       AS tasa_conversion_pct
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY cod_escuela_interes, tipo_canal
ORDER BY cod_escuela_interes, leads DESC;
