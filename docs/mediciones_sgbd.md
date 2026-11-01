# Mediciones propias de desempeno - Grupo 10 ISW-623

Promedio de 5 repeticiones (salvo Kafka, que mide throughput de 5000 mensajes).
Entorno: contenedores Docker locales del proyecto.

| Metrica | Valor |
|---------|-------|
| PostgreSQL consulta analitica (ROLLUP) | 14.9 ms (prom) / 1.68 ms (min) |
| PostgreSQL consulta puntual (por clave) | 0.71 ms (prom) / 0.11 ms (min) |
| MongoDB conteo de documentos | 54.2 ms (prom) / 0.76 ms (min) |
| MongoDB agregacion por tipo | 3.8 ms (prom) / 1.0 ms (min) |
| MinIO subir objeto 1MB | 34.68 ms (prom) / 16.68 ms (min) |
| MinIO leer objeto 1MB | 19.59 ms (prom) / 7.46 ms (min) |
| Kafka throughput de produccion (msgs/seg) | 5418 msgs/seg |
