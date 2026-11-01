# Plataforma de datos integrada - Empresa de telecomunicaciones

Proyecto final del curso ISW-623 Base de Datos Avanzadas, Universidad Tecnica Nacional, Sede San Carlos.
Plataforma de datos de extremo a extremo: ingesta de cuatro fuentes heterogeneas, data lake, calidad,
data warehouse dimensional, cubo OLAP, dashboard de decisiones, seguridad y normativa.

## Grupo 10

- Axel Vladimir Ramirez - 208520981
- Juan Pablo Murillo Aragon - 504600217
- Anthony Martinez Ruiz - 604980082
- Kendall Gomez Alvarado - 208340698

## Caso

Distribuidora de telecomunicaciones con clientes, medidores inteligentes, tarifas y facturacion.
Preguntas de decision que responde el dashboard:
- Cuando ocurren los picos de demanda.
- Que zonas tienen perdidas anomalas.
- Que clientes tienen consumo atipico.

Todos los datos son sinteticos, generados de forma determinista con una semilla derivada de los carnes
del grupo (suma = 1526441978). No se usan datos personales reales.

## Arquitectura

Ver docs/arquitectura.drawio (diagrama de arquitectura) y docs/modelo_estrella.drawio (modelo dimensional).

| Capa | Fuente / funcion | Tecnologia |
|------|------------------|------------|
| Relacional | clientes, medidores, tarifas, facturas | PostgreSQL |
| Semiestructurada | reportes de averias e incidencias | MongoDB |
| Archivo | clima y tarifas vigentes (CSV) | CSV |
| Streaming | lecturas de medidores en vivo | Apache Kafka |
| Ingesta | de las fuentes a raw | Apache NiFi |
| Data lake | zonas raw / curated / rejected | MinIO (S3) |
| Calidad | reglas, curated en Parquet, rejected | Python (pandas, pyarrow) |
| Data warehouse | esquema estrella | PostgreSQL (telecom_dw) |
| Cubo OLAP | CUBE / ROLLUP, vistas materializadas | PostgreSQL |
| Orquestacion | carga del DW y refresco del cubo | Apache Airflow |
| BI | dashboard y decisiones | Metabase |

## Requisitos

- Docker Desktop con Docker Compose (probado en Windows con WSL2).
- Memoria recomendada para Docker: 6 GB o mas.

## Puesta en marcha desde cero

Los pasos usan perfiles de Compose: los servicios permanentes se levantan con `up`, y los trabajos
puntuales (generar, ingesta, calidad, DW, cubo, dashboard) se corren con `--profile setup` o
`--profile tools`. Tiempos aproximados en la primera ejecucion (incluyen descarga de imagenes).

```bash
# 1. Generar los datos sinteticos en datos/origen  (~5 s)
docker compose --profile setup run --rm generar

# 2. Levantar toda la infraestructura               (~3-5 min la primera vez)
docker compose up -d

# 3. Construir el flujo de ingesta de NiFi (4 fuentes -> raw)  (~1 min)
docker compose --profile setup run --rm nifi-setup

# 4. Ejecutar la capa de calidad (raw -> curated + rejected)  (~40 s)
docker compose --profile setup run --rm calidad

# 5. Cargar el data warehouse estrella               (~40 s)
docker compose --profile setup run --rm dw-load

# 6. Construir el cubo OLAP (vistas materializadas)  (~15 s)
docker compose --profile setup run --rm cubo-build

# 7. Aplicar seguridad (roles, enmascarado) y permisos del DW
Get-Content seguridad/seguridad.sql    | docker exec -i telecom-postgres psql -U telecom -d telecom_origen
Get-Content seguridad/seguridad_dw.sql | docker exec -i telecom-postgres psql -U telecom -d telecom_dw

# 8. Configurar el dashboard de Metabase             (~30 s, Metabase debe haber iniciado)
docker compose --profile setup run --rm metabase-setup
```

El pipeline del DW tambien se orquesta con Airflow (DAG `pipeline_dw_telecom`): activarlo y dispararlo
reemplaza los pasos 5 y 6.

```bash
docker exec telecom-airflow airflow dags unpause pipeline_dw_telecom
docker exec telecom-airflow airflow dags trigger pipeline_dw_telecom
```

Utilitarios (perfil tools): `lake-ls` (resumen del lake), `lake-peek` (ver un objeto),
`lake-purge` (vaciar un bucket), `medir-sgbd` (mediciones de desempeno), `backup` (respaldo con checksum).

## Servicios e interfaces

| Servicio | URL | Credenciales |
|----------|-----|--------------|
| NiFi | http://localhost:8090/nifi | sin login (modo HTTP) |
| MinIO (consola) | http://localhost:9001 | minioadmin / minioadmin123 |
| Kafka UI | http://localhost:8080 | - |
| pgAdmin | http://localhost:5050 | admin@telecom.cr / admin123 |
| Mongo Express | http://localhost:8081 | - |
| Airflow | http://localhost:8088 | admin / (ver nota) |
| Metabase | http://localhost:3000 | admin@telecom.cr / GrupoDiez2026! |

Nota Airflow: la clave de admin se obtiene con
`docker exec telecom-airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated`
o de los logs del contenedor. El pipeline tambien se opera por CLI sin necesidad de la interfaz.

Conexion a PostgreSQL (desde pgAdmin o un cliente): host `postgres` (dentro de Docker) o `localhost`,
puerto 5432, usuario `telecom`, clave `telecom123`, bases `telecom_origen` (fuente) y `telecom_dw` (DW).

## Estructura del repositorio

- generadores: generadores de datos (semilla del grupo) y productor de streaming
- nifi: constructor del flujo de NiFi por API y diagnostico
- calidad: reglas de calidad, job de calidad y reporte
- dw: DDL y carga del data warehouse estrella
- airflow/dags: DAG de orquestacion
- cubo: SQL del cubo OLAP (CUBE/ROLLUP) y constructor
- dashboard: (dashboard en Metabase, configurado por API)
- metabase: constructor del dashboard por API
- seguridad: roles, enmascarado, respaldo con checksum, clasificacion y normativa (Ley 8968)
- seleccion_sgbd: matriz de seleccion y mediciones de desempeno
- scripts: utilitarios del data lake
- docs: diagramas, hoja de decisiones, informe

## Reproducibilidad

- Los datos se regeneran con el paso 1 (deterministas por la semilla del grupo); no se versionan.
- El flujo de NiFi, el DW, el cubo y el dashboard se construyen por codigo/API, de forma idempotente
  (se pueden reconstruir sin estado previo).
- El driver JDBC de PostgreSQL para NiFi esta incluido en docker/nifi/drivers.
