-- ============================================================
-- S11 — Crear Catalog, Schema y Tabla Delta
-- Dataset: Interesados Campañas Sintéticos
-- Estudiante: Tatiana Conde | ASE242_FIA
-- Ejecutar en: Databricks SQL Editor
-- ============================================================

-- 1. Crear el Catalog (si no existe)
-- En Unity Catalog se crea desde la UI:
--   Catalog → + Add → Create catalog → nombre: ggrrr
-- O si tienes permisos de Metastore Admin:
CREATE CATALOG IF NOT EXISTS ggrrr
  COMMENT 'Catalog principal - Tatiana Conde - ASE242 FIA';

-- 2. Crear el Schema
CREATE SCHEMA IF NOT EXISTS ggrrr.s11_campanas
  COMMENT 'Schema S11 - Datos de Campañas e Interesados - FIA';

-- 3. Crear la tabla Delta principal (capa Gold)
CREATE TABLE IF NOT EXISTS ggrrr.s11_campanas.interesados_gold (
    id_interesado       STRING    COMMENT 'ID único del interesado',
    fecha_registro      DATE      COMMENT 'Fecha de registro del lead',
    id_proceso_objetivo STRING    COMMENT 'Proceso de admisión objetivo',
    cod_campana         STRING    COMMENT 'Código de la campaña',
    canal_captacion     STRING    COMMENT 'Canal por el que llegó el lead',
    tipo_canal          STRING    COMMENT 'Categoría del canal: Digital, Presencial, Referido, Web',
    cod_escuela_interes BIGINT    COMMENT 'Código de la escuela de interés',
    id_colegio          STRING    COMMENT 'ID del colegio de procedencia',
    cod_distrito        STRING    COMMENT 'Código del distrito',
    estado_conversion   STRING    COMMENT 'Estado final del interesado',
    convirtio           INT       COMMENT '1 si postuló, 0 si no',
    id_postulante       STRING    COMMENT 'ID de postulante (si convirtió)',
    anio_registro       INT       COMMENT 'Año de registro',
    mes_registro        INT       COMMENT 'Mes de registro',
    semestre            STRING    COMMENT 'Semestre 1 o Semestre 2'
)
USING DELTA
COMMENT 'Tabla Gold - Interesados Campañas Sintéticos procesados'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
);

-- 4. Crear tabla Gold de métricas por campaña
CREATE TABLE IF NOT EXISTS ggrrr.s11_campanas.metricas_campana (
    cod_campana             STRING,
    tipo_canal              STRING,
    total_leads             BIGINT,
    total_postulantes       BIGINT,
    tasa_conversion_pct     DECIMAL(5,2)
)
USING DELTA
COMMENT 'Métricas agregadas por campaña - capa Gold';

-- 5. Verificar que se crearon
SHOW TABLES IN ggrrr.s11_campanas;
