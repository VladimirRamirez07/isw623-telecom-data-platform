# Guion del video y lista de capturas - Grupo 10 ISW-623

## Guion del video (maximo 10 minutos, participan los 4 integrantes)

1. Introduccion (30 s) - integrante 1
   Presentar el grupo y el caso (distribuidora de telecomunicaciones), las 3 preguntas de decision y
   mencionar que, por ser grupo de 4, se incluye el requisito adicional (alertas y gobernanza).

2. Fuentes y datos propios (1.5 min) - integrante 1
   Mostrar el generador con la semilla del grupo, `docker compose ps` con todos los servicios arriba,
   y los datos en pgAdmin (tablas), Mongo Express (averias) y Kafka UI (topic lecturas-medidores).

3. Ingesta y data lake (1.5 min) - integrante 2
   Mostrar el lienzo de NiFi con el flujo de las 4 fuentes, la zona raw en la consola de MinIO con la
   convencion de rutas, y el streaming llegando en micro-lotes.

4. Calidad (1 min) - integrante 2
   Mostrar el reporte de calidad (rechazos por motivo y marcas), la zona curated en Parquet y la zona
   rejected particionada por motivo.

5. Data warehouse y cubo (1.5 min) - integrante 3
   Mostrar el esquema estrella en pgAdmin, una consulta con ROLLUP y otra con CUBE, y el DAG de Airflow
   pipeline_dw_telecom con estado success.

6. Tableros de decision (1.5 min) - integrante 3
   Mostrar los tres tableros de Metabase (17 graficos y filtros de zona y anio): el de decisiones, el de
   operaciones y demanda, y el de clientes y facturacion, y leer la hoja de decisiones.

7. Seguridad y seleccion de SGBD (1 min) - integrante 4
   Mostrar el enmascarado (vista publica), el analista recibiendo permission denied sobre cliente, el
   respaldo con verificacion de checksum, y la matriz de seleccion de SGBD con las mediciones propias.

8. Requisito adicional de grupo de cuatro (1.5 min) - integrante 4
   Alertas en tiempo real: correr `docker compose --profile tools run --rm alertas` y mostrar las
   alertas por umbral (voltaje bajo, sobreconsumo, posible fraude) con su notificacion simulada y el
   resumen. Retencion y anonimizacion: correr `docker compose --profile tools run --rm retencion` y
   mostrar la politica de retencion por zona y el conjunto anonimizado (seudonimos ANON- sin datos
   personales), y el DAG retencion_anonimizacion programado @daily en Airflow.

9. Cierre (30 s) - integrante 4
   Mostrar que todo levanta desde cero con docker compose y mencionar las limitaciones.

## Lista de capturas para el documento

Tomar estas pantallas (en este orden) e incluirlas en el informe:

1. `docker compose ps` con los servicios en estado running.
2. pgAdmin: tablas de telecom_origen (cliente, factura, etc.) con datos.
3. Mongo Express: coleccion averias en la base telecom.
4. Kafka UI: topic lecturas-medidores con mensajes.
5. NiFi (http://localhost:8090/nifi): el flujo de ingesta completo.
6. MinIO (http://localhost:9001): bucket raw con las carpetas por fuente y fecha.
7. Salida del reporte de calidad (rechazos por motivo y marcas).
8. MinIO: buckets curated (Parquet) y rejected (por motivo).
9. pgAdmin: diagrama o tablas del esquema estrella en telecom_dw.
10. Resultado de una consulta ROLLUP y una CUBE (cubo-build o pgAdmin).
11. Airflow (http://localhost:8088): el DAG pipeline_dw_telecom con run success (grafo de tareas).
12. Metabase (http://localhost:3000): el tablero de decisiones con los 6 graficos y los 2 filtros.
13. Enmascarado: salida de vw_cliente_publico y el permission denied del analista.
14. Respaldo: salida con el checksum SHA-256 verificado y la restauracion probada.
15. Los diagramas de arquitectura y modelo estrella exportados de Draw.io a PNG.
16. Metabase: tablero de operaciones y demanda (demanda, averias, kWh y lecturas anomalas por zona, potencia por hora).
17. Metabase: tablero de clientes y facturacion (monto por zona y tarifa, consumo por segmento, clientes por segmento, ingreso mensual).
18. Alertas: salida del servicio alertas con las alertas por umbral y el resumen por tipo.
19. Retencion y anonimizacion: salida del job con la politica de retencion por zona y el conjunto anonimizado sin datos personales.
20. Airflow: el DAG retencion_anonimizacion programado @daily y con corridas success.

## Preparacion para la defensa (cambio en vivo)

El docente puede pedir un cambio en vivo. Estar listos para:
- Agregar una regla de calidad: editar calidad/reglas.py y re-ejecutar el servicio calidad.
- Cambiar la granularidad de un indicador o agregar un grafico: ajustar metabase/configurar_metabase.py
  y re-ejecutar `docker compose --profile setup run --rm metabase-setup`.
- Crear un rol nuevo: un CREATE ROLE y GRANT en seguridad, aplicado con psql.
- Re-ejecutar el DAG pipeline_dw_telecom para recargar el DW.
- Cambiar un umbral de alerta: ajustar UMBRAL_VOLTAJE_MIN (o el umbral de potencia por segmento en
  alertas/alertas_consumer.py) y re-ejecutar `docker compose --profile tools run --rm alertas`.
- Disparar el DAG retencion_anonimizacion y mostrar el conjunto anonimizado resultante.
