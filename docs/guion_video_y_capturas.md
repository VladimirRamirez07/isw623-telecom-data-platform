# Guion del video y lista de capturas - Grupo 10 ISW-623

## Guion del video (maximo 10 minutos, participan los 4 integrantes)

1. Introduccion (30 s) - integrante 1
   Presentar el grupo y el caso (distribuidora de telecomunicaciones) y las 3 preguntas de decision.

2. Fuentes y datos propios (1.5 min) - integrante 1
   Mostrar el generador con la semilla del grupo, `docker compose ps` con todos los servicios arriba,
   y los datos en pgAdmin (tablas), Mongo Express (averias) y Kafka UI (topic lecturas-medidores).

3. Ingesta y data lake (2 min) - integrante 2
   Mostrar el lienzo de NiFi con el flujo de las 4 fuentes, la zona raw en la consola de MinIO con la
   convencion de rutas, y el streaming llegando en micro-lotes.

4. Calidad (1.5 min) - integrante 2
   Mostrar el reporte de calidad (rechazos por motivo y marcas), la zona curated en Parquet y la zona
   rejected particionada por motivo.

5. Data warehouse y cubo (1.5 min) - integrante 3
   Mostrar el esquema estrella en pgAdmin, una consulta con ROLLUP y otra con CUBE, y el DAG de Airflow
   con estado success.

6. Dashboard y decisiones (1.5 min) - integrante 3
   Mostrar el dashboard de Metabase con los 6 graficos y los 2 filtros (zona y anio), y leer la hoja de
   decisiones.

7. Seguridad y seleccion de SGBD (1 min) - integrante 4
   Mostrar el enmascarado (vista publica), el analista recibiendo permission denied sobre cliente, el
   respaldo con verificacion de checksum, y la matriz de seleccion de SGBD con las mediciones propias.

8. Cierre (30 s) - integrante 4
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
12. Metabase (http://localhost:3000): el dashboard con los 6 graficos y los 2 filtros.
13. Enmascarado: salida de vw_cliente_publico y el permission denied del analista.
14. Respaldo: salida con el checksum SHA-256 verificado y la restauracion probada.
15. Los diagramas de arquitectura y modelo estrella exportados de Draw.io a PNG.

## Preparacion para la defensa (cambio en vivo)

El docente puede pedir un cambio en vivo. Estar listos para:
- Agregar una regla de calidad: editar calidad/reglas.py y re-ejecutar el servicio calidad.
- Cambiar la granularidad de un indicador: ajustar una consulta del cubo o una card de Metabase.
- Crear un rol nuevo: un CREATE ROLE y GRANT en seguridad, aplicado con psql.
- Re-ejecutar el DAG de Airflow para recargar el DW.
