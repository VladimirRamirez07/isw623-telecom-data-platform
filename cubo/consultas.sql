-- ============================================================
-- Consultas OLAP de ejemplo - Grupo 10 ISW-623
-- ============================================================

-- 1) ROLLUP: consumo por zona con subtotal general
SELECT COALESCE(z.nombre_zona, 'TOTAL GENERAL') AS zona,
       ROUND(SUM(f.consumo_kwh)) AS consumo_kwh,
       SUM(f.num_averias)        AS averias
FROM fact_facturacion f
JOIN dim_zona z ON z.sk_zona = f.sk_zona
GROUP BY ROLLUP (z.nombre_zona)
ORDER BY averias DESC NULLS LAST;

-- 2) CUBE: consumo y monto por segmento y tarifa (todas las combinaciones)
SELECT COALESCE(c.segmento, '(todos)')       AS segmento,
       COALESCE(ta.nombre_tarifa, '(todas)') AS tarifa,
       ROUND(SUM(f.consumo_kwh))     AS consumo_kwh,
       ROUND(SUM(f.monto_facturado)) AS monto
FROM fact_facturacion f
JOIN dim_cliente c  ON c.sk_cliente = f.sk_cliente
JOIN dim_tarifa  ta ON ta.sk_tarifa = f.sk_tarifa
GROUP BY CUBE (c.segmento, ta.nombre_tarifa)
ORDER BY segmento, tarifa;

-- 3) Picos de demanda por hora (totales por hora desde el cubo de lecturas)
SELECT hora,
       ROUND(potencia_maxima, 2) AS demanda_maxima_kw,
       lecturas_anomalas
FROM mv_picos_demanda
WHERE g_zona = 1 AND g_hora = 0
ORDER BY demanda_maxima_kw DESC;
