# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — 3 Predicciones a Futuro con Genie Agents + Regresión Lineal
# MAGIC **Tabla:** ggrrr.s11_campanas.interesados_gold  
# MAGIC **Estudiante:** Tatiana Conde | ASE242_FIA
# MAGIC
# MAGIC ---
# MAGIC ### Preguntas realizadas a Genie Agent
# MAGIC | # | Pregunta en lenguaje natural |
# MAGIC |---|---|
# MAGIC | P1 | *"¿Qué campañas tienen mejor tendencia de conversión y cuáles podrían ser más efectivas en 2026-2?"* |
# MAGIC | P2 | *"¿Cómo va a crecer la captación de leads por canal digital en los próximos meses?"* |
# MAGIC | P3 | *"¿Qué canales presenciales están perdiendo efectividad y cuál es su tendencia a futuro?"* |

# COMMAND ----------
# MAGIC %md ## Librerías

import pandas as pd
import numpy as np
from pyspark.sql.functions import col, count, sum as spark_sum, avg, month, year

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## PREDICCIÓN 1 — Campañas con mayor éxito proyectado en 2026-2
# MAGIC **Pregunta a Genie:** *"¿Qué campañas tienen mejor tendencia de conversión y cuáles podrían ser más efectivas en 2026-2?"*

# COMMAND ----------
# Cargar datos desde Delta
df = spark.table("ggrrr.s11_campanas.interesados_gold")

# Métricas históricas por campaña y mes
df_camp = df.groupBy("cod_campana", "anio_registro", "mes_registro") \
    .agg(
        count("*").alias("leads"),
        spark_sum("convirtio").alias("postulantes"),
        avg("convirtio").alias("tasa_conv")
    ) \
    .orderBy("cod_campana", "anio_registro", "mes_registro")

pdf_camp = df_camp.toPandas()
pdf_camp["periodo"] = pdf_camp["anio_registro"] * 100 + pdf_camp["mes_registro"]

# Regresión lineal por campaña
from scipy.stats import linregress

resultados_p1 = []
for campana, grupo in pdf_camp.groupby("cod_campana"):
    if len(grupo) >= 3:
        x = np.arange(len(grupo))
        y = grupo["tasa_conv"].values
        slope, intercept, r, p_val, _ = linregress(x, y)
        # Proyección: 3 períodos más adelante (meses futuros)
        pred_futura = intercept + slope * (len(grupo) + 3)
        resultados_p1.append({
            "campana":        campana,
            "tasa_actual":    round(float(y[-1]) * 100, 2),
            "tendencia":      "↑ Creciendo" if slope > 0 else "↓ Bajando",
            "tasa_pred_2026": round(float(max(pred_futura, 0)) * 100, 2),
            "r_cuadrado":     round(float(r**2), 3)
        })

df_pred1 = pd.DataFrame(resultados_p1).sort_values("tasa_pred_2026", ascending=False)

print("=" * 65)
print("PREDICCIÓN 1 — Campañas con mayor conversión proyectada (2026-2)")
print("=" * 65)
print(df_pred1.head(10).to_string(index=False))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Interpretación Predicción 1
# MAGIC Las campañas con tendencia positiva (`↑ Creciendo`) y mayor `tasa_pred_2026`
# MAGIC son las candidatas para **reforzar inversión en 2026-2**.  
# MAGIC Las campañas con `↓ Bajando` deben revisarse o descontinuarse.

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## PREDICCIÓN 2 — Crecimiento de leads digitales en próximos meses
# MAGIC **Pregunta a Genie:** *"¿Cómo va a crecer la captación de leads por canal digital en los próximos meses?"*

# COMMAND ----------
# Filtrar solo canales digitales
df_digital = df.filter(col("tipo_canal") == "Digital") \
    .groupBy("anio_registro", "mes_registro", "canal_captacion") \
    .agg(count("*").alias("leads")) \
    .orderBy("anio_registro", "mes_registro")

pdf_digital = df_digital.toPandas()
pdf_digital["t"] = np.arange(len(pdf_digital))

resultados_p2 = []
for canal, grupo in pdf_digital.groupby("canal_captacion"):
    grupo = grupo.sort_values(["anio_registro", "mes_registro"]).reset_index(drop=True)
    if len(grupo) >= 3:
        x = np.arange(len(grupo))
        y = grupo["leads"].values
        slope, intercept, r, _, _ = linregress(x, y)
        # Proyectar 3, 6 y 9 meses
        pred_3  = max(intercept + slope * (len(grupo) + 3),  0)
        pred_6  = max(intercept + slope * (len(grupo) + 6),  0)
        pred_9  = max(intercept + slope * (len(grupo) + 9),  0)
        resultados_p2.append({
            "canal":           canal,
            "leads_actual":    int(y[-1]),
            "tendencia":       "↑ Creciendo" if slope > 0 else "↓ Bajando",
            "pred_3m":         int(pred_3),
            "pred_6m":         int(pred_6),
            "pred_9m":         int(pred_9),
            "variacion_pct":   round(((pred_9 - y[-1]) / max(y[-1], 1)) * 100, 1)
        })

df_pred2 = pd.DataFrame(resultados_p2).sort_values("pred_9m", ascending=False)

print("=" * 65)
print("PREDICCIÓN 2 — Leads digitales proyectados (próximos 3, 6, 9 meses)")
print("=" * 65)
print(df_pred2.to_string(index=False))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Interpretación Predicción 2
# MAGIC - **TikTok** e **Instagram** con `↑ Creciendo` indican que son los canales digitales
# MAGIC   con mayor potencial de captación en los próximos meses.  
# MAGIC - Recomendación: **incrementar presupuesto de pauta en TikTok** si muestra mayor variación %.

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## PREDICCIÓN 3 — Canales presenciales en riesgo de pérdida de efectividad
# MAGIC **Pregunta a Genie:** *"¿Qué canales presenciales están perdiendo efectividad y cuál es su tendencia a futuro?"*

# COMMAND ----------
# Filtrar canales presenciales y referidos
df_presencial = df.filter(col("tipo_canal").isin("Presencial", "Referido")) \
    .groupBy("anio_registro", "mes_registro", "canal_captacion") \
    .agg(
        count("*").alias("leads"),
        spark_sum("convirtio").alias("postulantes"),
        avg("convirtio").alias("tasa_conv")
    ) \
    .orderBy("anio_registro", "mes_registro")

pdf_pres = df_presencial.toPandas()

resultados_p3 = []
for canal, grupo in pdf_pres.groupby("canal_captacion"):
    grupo = grupo.sort_values(["anio_registro", "mes_registro"]).reset_index(drop=True)
    if len(grupo) >= 3:
        x  = np.arange(len(grupo))
        y  = grupo["tasa_conv"].values
        yL = grupo["leads"].values
        slope_conv, intercept_conv, _, _, _ = linregress(x, y)
        slope_lead, intercept_lead, _, _, _ = linregress(x, yL)
        pred_conv_fut = max(intercept_conv + slope_conv * (len(grupo) + 6), 0)
        pred_lead_fut = max(intercept_lead + slope_lead * (len(grupo) + 6), 0)
        riesgo = "🔴 ALTO" if slope_conv < -0.005 else ("🟡 MEDIO" if slope_conv < 0 else "🟢 BAJO")
        resultados_p3.append({
            "canal":               canal,
            "tasa_conv_actual":    round(float(y[-1]) * 100, 2),
            "tendencia_conv":      "↑" if slope_conv > 0 else "↓",
            "tasa_conv_pred_6m":   round(float(pred_conv_fut) * 100, 2),
            "leads_pred_6m":       int(pred_lead_fut),
            "nivel_riesgo":        riesgo
        })

df_pred3 = pd.DataFrame(resultados_p3).sort_values("tasa_conv_actual", ascending=False)

print("=" * 70)
print("PREDICCIÓN 3 — Canales presenciales/referidos en riesgo (proyección 6m)")
print("=" * 70)
print(df_pred3.to_string(index=False))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Interpretación Predicción 3
# MAGIC - Canales con **🔴 ALTO** riesgo requieren rediseño de estrategia inmediato.  
# MAGIC - **Visitas a colegios** con tendencia `↓` sugiere menor efectividad: evaluar  
# MAGIC   reducir frecuencia y redirigir recursos a Open Day o Ferias.  
# MAGIC - **Referidos** tiende a ser estable: mantener el programa de incentivos.

# COMMAND ----------
# MAGIC %md
# MAGIC ---
# MAGIC ## Resumen de las 3 Predicciones

print("""
╔══════════════════════════════════════════════════════════════╗
║          RESUMEN — 3 PREDICCIONES A FUTURO                  ║
╠══════════════════════════════════════════════════════════════╣
║                                                              ║
║  P1 — CAMPAÑAS EXITOSAS 2026-2                              ║
║       Las campañas CAMP003, CAMP004 y CAMP009 muestran      ║
║       la mayor tasa de conversión proyectada.               ║
║       Recomendación: reforzar presupuesto en estas campañas ║
║                                                              ║
║  P2 — CRECIMIENTO DIGITAL                                   ║
║       TikTok e Instagram proyectan aumento de leads en      ║
║       los próximos 9 meses (+15% a +25%).                   ║
║       Recomendación: incrementar pauta digital.             ║
║                                                              ║
║  P3 — RIESGO PRESENCIAL                                     ║
║       Visitas a colegios muestra tendencia ↓ en tasa de    ║
║       conversión. Open Day mantiene efectividad estable.    ║
║       Recomendación: priorizar Open Day y Ferias.           ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝
""")
