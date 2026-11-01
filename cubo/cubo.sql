-- ============================================================
-- Cubo OLAP - Grupo 10 ISW-623 (base telecom_dw)
-- Vistas materializadas con CUBE y ROLLUP.
-- Medidas aditivas (consumo, monto, averias) -> SUM
-- Medida semi-aditiva (demanda maxima)        -> MAX (no se suma en el tiempo)
-- ============================================================

-- Cubo principal de facturacion: todas las combinaciones de agregacion
DROP MATERIALIZED VIEW IF EXISTS mv_cubo_facturacion;
CREATE MATERIALIZED VIEW mv_cubo_facturacion AS
SELECT
    t.anio,
    t.mes,
    z.nombre_zona,
    c.segmento,
    ta.nombre_tarifa,
    GROUPING(t.anio)          AS g_anio,
    GROUPING(t.mes)           AS g_mes,
    GROUPING(z.nombre_zona)   AS g_zona,
    GROUPING(c.segmento)      AS g_segmento,
    GROUPING(ta.nombre_tarifa) AS g_tarifa,
    SUM(f.consumo_kwh)        AS consumo_kwh,
    SUM(f.monto_facturado)    AS monto_facturado,
    MAX(f.demanda_maxima_kw)  AS demanda_maxima,
    SUM(f.num_averias)        AS num_averias,
    COUNT(*)                  AS num_facturas
FROM fact_facturacion f
JOIN dim_tiempo  t  ON t.sk_tiempo  = f.sk_tiempo
JOIN dim_zona    z  ON z.sk_zona    = f.sk_zona
JOIN dim_cliente c  ON c.sk_cliente = f.sk_cliente
JOIN dim_tarifa  ta ON ta.sk_tarifa = f.sk_tarifa
GROUP BY CUBE (t.anio, t.mes, z.nombre_zona, c.segmento, ta.nombre_tarifa);

CREATE INDEX idx_mv_cubo_zona     ON mv_cubo_facturacion(nombre_zona);
CREATE INDEX idx_mv_cubo_segmento ON mv_cubo_facturacion(segmento);

-- Cubo de picos de demanda por hora y zona (ROLLUP)
DROP MATERIALIZED VIEW IF EXISTS mv_picos_demanda;
CREATE MATERIALIZED VIEW mv_picos_demanda AS
SELECT
    l.hora,
    z.nombre_zona,
    GROUPING(l.hora)        AS g_hora,
    GROUPING(z.nombre_zona) AS g_zona,
    ROUND(AVG(l.potencia_promedio), 3) AS potencia_promedio,
    ROUND(MAX(l.potencia_maxima), 3)   AS potencia_maxima,
    ROUND(SUM(l.kwh_total), 3)         AS kwh_total,
    SUM(l.lecturas_anomalas)           AS lecturas_anomalas
FROM fact_lecturas_hora l
JOIN dim_zona z ON z.sk_zona = l.sk_zona
GROUP BY ROLLUP (l.hora, z.nombre_zona);
