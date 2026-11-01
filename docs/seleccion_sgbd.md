# Matriz de seleccion de SGBD - Grupo 10 ISW-623

Se evalua cada motor del proyecto frente a alternativas, con criterios ponderados
(peso total = 1.0) y puntajes de 1 a 5. Las mediciones propias que respaldan el
rendimiento estan en docs/mediciones_sgbd.md (script seleccion_sgbd/medir_sgbd.py).

## 1. Fuente relacional y Data Warehouse: PostgreSQL

| Criterio | Peso | PostgreSQL | MySQL | SQL Server |
|----------|------|-----------|-------|------------|
| Modelo relacional e integridad | 0.20 | 5 | 4 | 5 |
| Soporte analitico (ROLLUP/CUBE, vistas materializadas) | 0.25 | 5 | 3 | 5 |
| Costo / licencia | 0.15 | 5 | 5 | 2 |
| Ecosistema e integracion (NiFi, Airflow, Metabase) | 0.15 | 5 | 4 | 3 |
| Rendimiento en el caso | 0.15 | 4 | 4 | 5 |
| Madurez y comunidad | 0.10 | 5 | 5 | 5 |
| **Total ponderado** | **1.00** | **4.85** | **4.00** | **4.25** |

Conclusion: se elige PostgreSQL. Gana por su soporte nativo de ROLLUP, CUBE y vistas
materializadas (clave para el cubo OLAP), su costo nulo de licencia y su integracion
directa con NiFi, Airflow y Metabase mediante JDBC.

## 2. Fuente semiestructurada: MongoDB

| Criterio | Peso | MongoDB | Redis | JSONB en PostgreSQL |
|----------|------|---------|-------|---------------------|
| Flexibilidad de esquema documental | 0.25 | 5 | 3 | 4 |
| Consultas sobre documentos | 0.20 | 5 | 2 | 4 |
| Integracion con la ingesta | 0.15 | 4 | 4 | 5 |
| Persistencia y durabilidad | 0.15 | 5 | 2 | 5 |
| Costo | 0.10 | 5 | 5 | 5 |
| Rendimiento de lectura | 0.15 | 4 | 5 | 4 |
| **Total ponderado** | **1.00** | **4.70** | **3.30** | **4.40** |

Conclusion: se elige MongoDB para los reportes de averias e incidencias (documentos de
estructura variable con metadatos anidados). Redis se descarta por ser principalmente
cache en memoria (menor durabilidad); JSONB en PostgreSQL es competitivo pero MongoDB da
mayor flexibilidad documental para esta fuente.

## 3. Eventos / streaming: Apache Kafka

| Criterio | Peso | Kafka | RabbitMQ | Redis Streams |
|----------|------|-------|----------|---------------|
| Throughput de streaming | 0.25 | 5 | 4 | 4 |
| Reproceso y retencion de eventos | 0.20 | 5 | 2 | 3 |
| Integracion (NiFi, ecosistema) | 0.15 | 5 | 4 | 3 |
| Durabilidad y particionado | 0.20 | 5 | 4 | 3 |
| Costo | 0.10 | 4 | 4 | 5 |
| Facilidad de operacion | 0.10 | 3 | 4 | 4 |
| **Total ponderado** | **1.00** | **4.70** | **3.60** | **3.55** |

Conclusion: se elige Apache Kafka para las lecturas de medidores en vivo. Gana por su
throughput, la retencion de eventos (permite reproceso desde el offset) y el particionado,
que son necesarios para un flujo continuo de telemetria consumido por NiFi en micro-lotes.

## Almacen de objetos del data lake: MinIO

Para el data lake se usa MinIO por ser compatible con la API S3 (estandar de facto),
desplegable localmente y suficiente para las zonas raw, curated y rejected. Alternativas
como un sistema de archivos local no ofrecen la API de objetos ni el versionado, y HDFS
seria sobredimensionado para la escala del proyecto.
