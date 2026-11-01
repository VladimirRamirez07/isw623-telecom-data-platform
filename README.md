# Plataforma de datos integrada - Empresa de telecomunicaciones

Proyecto final del curso ISW-623 Base de Datos Avanzadas, Universidad Tecnica Nacional, Sede San Carlos.

## Grupo 10

- Axel Vladimir Ramirez - 208520981
- Juan Pablo Murillo Aragon - 504600217
- Anthony Martinez Ruiz - 604980082
- Kendall Gomez Alvarado - 208340698

## Caso

Distribuidora de telecomunicaciones con clientes, medidores inteligentes, tarifas y facturacion.
Plataforma de datos de extremo a extremo: ingesta de cuatro fuentes heterogeneas, data lake,
depuracion, data warehouse dimensional, cubo OLAP y dashboard de decisiones.

## Preguntas de decision

- Cuando ocurren los picos de demanda.
- Que zonas tienen perdidas anomalas.
- Que clientes tienen consumo atipico.

## Arquitectura

| Capa | Fuente / funcion | Tecnologia |
|------|------------------|------------|
| Relacional | clientes, medidores, tarifas, facturas | PostgreSQL |
| Semiestructurada | reportes de averias e incidencias | MongoDB |
| Archivo | clima y tarifas vigentes | CSV |
| Streaming | lecturas de medidores en vivo | Apache Kafka |
| Ingesta y lake | zonas raw / curated / rejected | Apache NiFi + MinIO |
| Data warehouse | esquema estrella | PostgreSQL |
| Orquestacion | carga y refresco | Apache Airflow |
| BI | dashboard y decisiones | Metabase |

## Semilla del grupo

Los datos sinteticos se generan con una semilla derivada de los carnes del grupo (suma): 1526441978.
Esto hace los datos reproducibles y propios del Grupo 10.

## Como levantar el entorno

Pendiente. Todo el entorno se levanta con un solo comando docker compose up.

## Estructura del repositorio

- generadores: generadores de datos en Python (semilla del grupo)
- nifi: flujos de NiFi exportados
- calidad: reglas y reportes de calidad
- dw: DDL y scripts de carga del data warehouse
- airflow: DAG de orquestacion
- cubo: consultas OLAP y vista materializada
- dashboard: export de Metabase y hoja de decisiones
- seguridad: roles, enmascarado, respaldo y matriz de seleccion de SGBD
- docs: informe tecnico y diagrama de arquitectura
