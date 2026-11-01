# Checklist contra la rubrica (100 puntos) - Grupo 10 ISW-623

| Criterio | Pts | Evidencia en el proyecto |
|----------|-----|--------------------------|
| Fuentes y datos propios | 10 | 4 fuentes (PostgreSQL, MongoDB, CSV, Kafka); generador con semilla del grupo (generadores/) |
| Ingesta y data lake | 10 | NiFi a raw con rutas por fuente/fecha, extraccion incremental (factura.fecha_registro), streaming por Kafka en micro-lotes (nifi/) |
| Calidad y zona curated | 12 | 9 reglas documentadas, Parquet particionado, rejected con motivo, reporte, idempotente (calidad/) |
| Data warehouse dimensional | 15 | Esquema estrella, claves sustitutas, grano definido, carga idempotente y validada (dw/) |
| Cubo y orquestacion | 12 | Vistas materializadas con CUBE/ROLLUP (cubo/), DAG de Airflow con validacion y refresco (airflow/) |
| Dashboard y decisiones | 15 | Metabase con 6 graficos y 2 filtros, hoja de decisiones con 4 hallazgos (metabase/, docs/) |
| Seleccion de SGBD justificada | 8 | Matriz ponderada + mediciones propias (seleccion_sgbd/, docs/) |
| Seguridad, respaldo y normativa | 10 | Roles, enmascarado, Ley 8968, respaldo con checksum, retencion (seguridad/) |
| Documentacion y reproducibilidad | 4 | docker compose levanta todo, README con pasos y tiempos, informe (README.md, docs/) |
| Defensa oral | 4 | Dominio individual y cambio en vivo (preparacion en guion_video_y_capturas.md) |

Nota: el Grupo 10 trabaja con 4 integrantes por autorizacion del docente; aplica el alcance base
(los dos requisitos adicionales son solo para el grupo numerado 13 en el enunciado).
