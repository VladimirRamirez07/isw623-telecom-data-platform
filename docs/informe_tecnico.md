# Informe tecnico - Plataforma de datos integrada

Curso: ISW-623 Base de Datos Avanzadas. Universidad Tecnica Nacional, Sede San Carlos.
Grupo 10: Axel Vladimir Ramirez (208520981), Juan Pablo Murillo Aragon (504600217),
Anthony Martinez Ruiz (604980082), Kendall Gomez Alvarado (208340698).

## 1. El caso

El caso asignado es una distribuidora de telecomunicaciones que opera con clientes, medidores
inteligentes, tarifas y facturacion. La plataforma debe integrar cuatro fuentes heterogeneas,
depurarlas, consolidarlas en un data warehouse dimensional, construir un cubo OLAP y publicar un
dashboard que responda tres preguntas de decision: cuando ocurren los picos de demanda, que zonas
tienen perdidas anomalas y que clientes tienen consumo atipico.

Todos los datos son sinteticos y se generan de forma determinista con una semilla derivada de la
suma de los carnes del grupo (1526441978), de modo que los datos y resultados son propios del grupo.

## 2. Arquitectura

La arquitectura sigue un flujo de extremo a extremo (ver diagrama docs/arquitectura.drawio):

fuentes -> Apache NiFi -> MinIO (raw) -> capa de calidad -> MinIO (curated / rejected)
-> data warehouse en PostgreSQL -> cubo OLAP -> Metabase. Apache Airflow orquesta la carga del
data warehouse y el refresco del cubo. Todo el entorno se despliega con Docker Compose.

Fuentes:
- Relacional (PostgreSQL): cinco tablas relacionadas (zona, tarifa, cliente, medidor, factura).
- Semiestructurada (MongoDB): documentos de averias e incidencias con metadatos anidados.
- Archivo (CSV): clima diario por zona y tarifas vigentes.
- Streaming (Apache Kafka): lecturas de medidores en vivo producidas por un generador propio.

## 3. Decisiones de diseno

- Semilla del grupo: toda la generacion de datos es determinista; cualquier integrante reproduce
  exactamente el mismo conjunto de datos.
- Ingesta reproducible: el flujo de NiFi se construye por su API REST (script versionado), no de
  forma manual, de modo que se puede reconstruir desde cero de forma identica.
- Convencion de rutas del lake: raw/<fuente>/<fecha>/<archivo>, separando por fuente y fecha.
- Extraccion incremental: la tabla factura incluye una marca fecha_registro usada como columna de
  valor maximo en NiFi; las dimensiones usan su clave como valor maximo para evitar duplicados.
- Micro-lotes de streaming: NiFi agrupa las lecturas de Kafka con MergeContent antes de escribir a raw.
- Calidad idempotente: la capa de calidad purga el prefijo de cada dataset antes de escribir, por lo
  que se puede re-ejecutar sin duplicar.
- Granularidad del DW: fact_facturacion tiene grano cliente por periodo; fact_lecturas_hora tiene
  grano zona por fecha y hora, para analizar los picos de demanda.
- Medidas aditivas y semi-aditivas: consumo, monto y averias se suman; la demanda maxima se trata con
  MAX (no se suma en el tiempo) por ser semi-aditiva.

## 4. Generacion de datos

Volumenes generados: 8 zonas, 5 tarifas, 300 clientes, 335 medidores, 5011 facturas (18 periodos),
420 averias y 4472 filas de clima. El streaming produce lecturas de forma continua.

Para probar la capa de calidad se inyecta una fraccion controlada de datos sucios: 75 facturas con
defectos (consumo negativo, monto cero, periodo invalido), 3 clientes con numero de servicio
malformado, 10 averias con fechas incoherentes y 6 registros de clima con temperatura absurda.

## 5. Reglas de calidad y resultados

Se definieron nueve reglas documentadas con tres acciones: rechazar (a la zona rejected con motivo),
marcar (columna marca_calidad) y corregir (deduplicar y normalizar).

| Regla | Dataset | Accion | Resultado |
|-------|---------|--------|-----------|
| consumo_kwh < 0 | factura | rechazar | 25 rechazados |
| monto <= 0 | factura | rechazar | 25 rechazados |
| periodo invalido (YYYY-MM) | factura | rechazar | 25 rechazados |
| numero_servicio invalido | cliente | rechazar | 3 rechazados |
| fecha_resolucion < fecha_reporte | averia | rechazar | 10 rechazados |
| temperatura fuera de [0,50] | clima | rechazar | 6 rechazados |
| consumo sobre percentil 99 | factura | marcar | 50 marcados consumo_atipico |
| lectura anomala (voltaje bajo / alerta) | lecturas | marcar | 39 marcados anomalia_medidor |
| averia tipo Fraude | averia | marcar | 164 marcados fraude_revisar |
| duplicados y espacios | todos | corregir | dedupe + strip |

En total se rechazaron 94 registros, que quedaron en la zona rejected particionados por motivo. La
zona curated se escribe en Parquet particionado (factura por periodo, clima por mes, etc.).

## 6. Modelo dimensional

Esquema estrella en la base telecom_dw (ver docs/modelo_estrella.drawio):

- Dimensiones: dim_tiempo (18 filas), dim_zona (8), dim_cliente (297), dim_tarifa (5). Usan claves
  sustitutas (surrogate keys).
- Hechos: fact_facturacion (4882 filas; grano cliente por periodo) y fact_lecturas_hora (grano zona
  por fecha y hora).

La carga es idempotente (recrea el esquema y reemplaza los datos) y validada contra la zona curated.
La validacion de cuadre confirma que no hay claves foraneas nulas y que la suma de consumo coincide
con la zona curated; la diferencia de 54 filas respecto a curated corresponde a las facturas de los 3
clientes rechazados por calidad (trazabilidad correcta).

## 7. Cubo OLAP

Se construyen dos vistas materializadas:
- mv_cubo_facturacion: GROUP BY CUBE sobre anio, mes, zona, segmento y tarifa (3993 filas con todas
  las combinaciones de agregacion), con indicadores de nivel GROUPING.
- mv_picos_demanda: GROUP BY ROLLUP sobre hora y zona, para los picos de demanda.

Las consultas de ejemplo (cubo/consultas.sql) muestran ROLLUP (consumo y averias por zona con total
general) y CUBE (consumo por segmento y tarifa con subtotales).

## 8. Orquestacion

El DAG de Airflow pipeline_dw_telecom ejecuta cinco tareas en orden: preparar_dw, cargar_dimensiones,
cargar_hechos, validar_cuadre y refrescar_cubo. La tarea de validacion falla el DAG si el cuadre no
es correcto. El DAG se ejecuto con estado success.

## 9. Seleccion de SGBD

Se evaluo cada motor con matrices ponderadas (criterios con peso, puntajes de 1 a 5):
- Fuente relacional y DW: PostgreSQL (total 4.85) frente a MySQL (4.00) y SQL Server (4.25).
- Fuente semiestructurada: MongoDB (4.70) frente a Redis (3.30) y JSONB en PostgreSQL (4.40).
- Eventos / streaming: Apache Kafka (4.70) frente a RabbitMQ (3.60) y Redis Streams (3.55).

Mediciones propias de desempeno (promedio de 5 repeticiones; entorno Docker local):
- PostgreSQL: consulta analitica (ROLLUP) 14.9 ms, consulta puntual 0.71 ms.
- MongoDB: conteo 54.2 ms, agregacion por tipo 3.8 ms.
- MinIO: subir objeto de 1 MB 34.7 ms, leer 19.6 ms.
- Kafka: throughput de produccion 5418 mensajes por segundo.

Detalle en docs/seleccion_sgbd.md y docs/mediciones_sgbd.md.

## 10. Seguridad y normativa

- Roles con minimo privilegio: rol_analista (sin acceso a la tabla con datos personales, solo la
  vista enmascarada), rol_etl (lectura del origen) y rol_auditor (lectura total autorizada).
- Enmascarado de datos personales: la vista vw_cliente_publico enmascara nombre (iniciales), numero
  de servicio (ultimos tres digitos) y direccion (solo zona general).
- Clasificacion de datos y Ley 8968: el data warehouse no replica datos personales en claro
  (minimizacion); el acceso a la tabla cliente esta restringido (seguridad); los datos son sinteticos.
- Respaldo y restauracion: respaldo logico del DW con verificacion por suma de comprobacion SHA-256 y
  prueba de restauracion en una base temporal.
- Politica de retencion documentada por zona del lake y por tipo de dato.

Detalle en seguridad/clasificacion_y_normativa.md.

## 11. Tableros de decision

El analisis se publica en Metabase en tres tableros, con 17 graficos y filtros de zona y anio,
construidos por API de forma reproducible (metabase/configurar_metabase.py):

- Tablero de decisiones: consumo y averias por zona (zonas con perdidas), picos de demanda por hora,
  top de clientes por consumo (consumo atipico), tendencia de consumo mensual y monto por segmento.
- Tablero de operaciones y demanda: demanda maxima por zona, averias por mes, kWh total y lecturas
  anomalas por zona, y potencia promedio y maxima por hora.
- Tablero de clientes y facturacion: monto por zona y por tarifa, consumo promedio por segmento,
  clientes por segmento, ingreso mensual y precio por kWh de cada tarifa.

Hallazgos principales (ver docs/hoja_de_decisiones.md):
- Aguas Zarcas (93 averias) y Venecia (91) concentran el 53.6 por ciento de las averias: priorizar
  inspeccion anti-fraude.
- El segmento Industrial consume el 57.9 por ciento del total: enfocar la gestion de grandes clientes.
- 50 facturas marcadas con consumo atipico: auditar medidores de esos clientes.

## 12. Requisito adicional (grupo de cuatro integrantes)

Por ser un grupo de cuatro personas se implementa el requisito adicional del enunciado.

- Alertas en tiempo real por umbral: el servicio alertas (alertas/alertas_consumer.py) consume el
  stream de lecturas de medidores desde Kafka y evalua cada lectura contra umbrales (voltaje bajo,
  sobreconsumo por segmento y posible fraude). Al cruzar un umbral dispara una notificacion simulada
  en consola y en alertas/registro_alertas.log, con severidad y detalle.
- Retencion y anonimizacion automatizada: el job seguridad/retencion_anonimizacion.py aplica la
  politica de retencion del lake (raw 30 dias, curated 365, rejected 90) y anonimiza los datos
  personales del cliente (elimina nombre y numero de servicio, generaliza la direccion y sustituye el
  id por un seudonimo SHA-256 con sal aleatoria no almacenada, por lo que es irreversible). El
  conjunto anonimizado se guarda en la tabla cliente_anonimizado y se exporta a curated. Se automatiza
  con el DAG de Airflow retencion_anonimizacion, programado a diario.

## 13. Limitaciones

- Las perdidas por zona se aproximan con el conteo de averias; falta una medicion directa de kWh
  registrado contra facturado.
- El analisis de picos de demanda por hora depende de la ventana de streaming capturada; una ventana
  corta reduce la cantidad de horas observadas.
- Los umbrales de consumo atipico son estadisticos (percentil 99) sobre el periodo cargado, y los
  umbrales de las alertas son valores fijos configurables.
- El entorno es de escala local (un nodo por motor); un despliegue productivo requeriria replicacion
  y particionado adicionales.
