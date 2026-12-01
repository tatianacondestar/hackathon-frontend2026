-- ============================================================
-- S11 — 5 Consultas SQL Puras
-- Ejecutar en: Databricks SQL Editor
-- Tabla: ggrrr.s11_campanas.interesados_gold
-- Estudiante: Tatiana Conde | ASE242_FIA
-- ============================================================

-- ─── CONSULTA 1 ─────────────────────────────────────────────
-- Efectividad por canal de captación
-- ¿Qué canal convierte más leads en postulantes?
-- ─────────────────────────────────────────────────────────────
SELECT
    canal_captacion,
    tipo_canal,
    COUNT(*)                        AS total_leads,
    SUM(convirtio)                  AS total_postulantes,
    ROUND(AVG(convirtio) * 100, 2) AS tasa_conversion_pct
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY canal_captacion, tipo_canal
ORDER BY tasa_conversion_pct DESC;


-- ─── CONSULTA 2 ─────────────────────────────────────────────
-- Ranking de campañas con mayor impacto
-- Top campañas por postulantes generados
-- ─────────────────────────────────────────────────────────────
SELECT
    cod_campana,
    COUNT(*)                                        AS total_leads,
    SUM(convirtio)                                  AS postulantes,
    ROUND(AVG(convirtio) * 100, 2)                 AS tasa_conversion_pct,
    RANK() OVER (ORDER BY SUM(convirtio) DESC)      AS ranking
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY cod_campana
ORDER BY ranking;


-- ─── CONSULTA 3 ─────────────────────────────────────────────
-- Top 15 distritos con más leads
-- ─────────────────────────────────────────────────────────────
SELECT
    cod_distrito,
    COUNT(*)                              AS total_leads,
    SUM(convirtio)                        AS postulantes,
    COUNT(DISTINCT cod_campana)           AS campanas_activas,
    ROUND(AVG(convirtio) * 100, 2)       AS tasa_conversion_pct
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY cod_distrito
ORDER BY total_leads DESC
LIMIT 15;


-- ─── CONSULTA 4 ─────────────────────────────────────────────
-- Tendencia mensual de captación por semestre
-- ─────────────────────────────────────────────────────────────
SELECT
    anio_registro,
    semestre,
    mes_registro,
    COUNT(*)                              AS total_leads,
    SUM(convirtio)                        AS postulantes,
    ROUND(AVG(convirtio) * 100, 2)       AS tasa_conversion_pct,
    SUM(COUNT(*)) OVER (
        PARTITION BY anio_registro, semestre
        ORDER BY mes_registro
    )                                     AS leads_acumulados_semestre
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY anio_registro, semestre, mes_registro
ORDER BY anio_registro, mes_registro;


-- ─── CONSULTA 5 ─────────────────────────────────────────────
-- Escuelas con mayor demanda por tipo de canal
-- (Digital vs Presencial vs Referido vs Web)
-- ─────────────────────────────────────────────────────────────
SELECT
    cod_escuela_interes,
    tipo_canal,
    COUNT(*)                              AS leads,
    SUM(convirtio)                        AS postulantes,
    ROUND(AVG(convirtio) * 100, 2)       AS tasa_conversion_pct,
    RANK() OVER (
        PARTITION BY tipo_canal
        ORDER BY SUM(convirtio) DESC
    )                                     AS ranking_por_canal
FROM ggrrr.s11_campanas.interesados_gold
GROUP BY cod_escuela_interes, tipo_canal
ORDER BY tipo_canal, ranking_por_canal;
