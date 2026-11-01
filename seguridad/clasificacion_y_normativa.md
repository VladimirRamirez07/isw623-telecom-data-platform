# Clasificacion de datos, Ley 8968, respaldo y retencion - Grupo 10 ISW-623

## Clasificacion de datos

| Dato | Tabla / origen | Clasificacion | Tratamiento |
|------|----------------|---------------|-------------|
| nombre | cliente | Dato personal (sensible por identificacion) | Enmascarado en vista; solo auditor ve el valor |
| direccion | cliente | Dato personal | Enmascarado (solo zona general) |
| numero_servicio | cliente | Dato personal | Enmascarado (ultimos 3 digitos) |
| segmento | cliente | Interno | Visible para analista |
| id_zona, zona | zona | Publico/Interno | Visible |
| consumo_kwh, demanda, monto | factura/DW | Interno | Visible para analista |
| tarifas | tarifa | Publico | Visible |
| averias/incidencias | mongo | Interno | Visible; sin PII en claro |

## Justificacion segun la Ley N.o 8968 (Costa Rica)

La Ley 8968 de Proteccion de la Persona frente al tratamiento de sus datos personales obliga a
tratar los datos personales con los principios de finalidad, consentimiento, calidad, seguridad y
minimizacion. En este proyecto:

- Minimizacion: el data warehouse NO replica nombre, direccion ni numero de servicio; la dimension
  de cliente solo guarda identificador interno y segmento. El analisis se hace sin datos personales.
- Seguridad: el acceso a la tabla con datos personales (cliente) esta restringido; el rol analista
  solo consulta una vista enmascarada. Solo el rol auditor, de uso autorizado, ve el dato en claro.
- Finalidad y proporcionalidad: los datos personales se usan solo para identificar el servicio, no
  para el analisis agregado del dashboard.
- Datos sinteticos: todos los datos del proyecto son generados (sinteticos); no se usan datos
  personales reales de personas, conforme a la integridad academica del curso.

## Politica de respaldo y restauracion

- Respaldo diario logico del DW (pg_dump) y verificacion de integridad con suma de comprobacion
  SHA-256 almacenada junto al respaldo.
- Prueba de restauracion: el respaldo se restaura en una base temporal y se recalcula el checksum
  para confirmar que coincide antes de darlo por valido.
- Scripts: seguridad/respaldo.py (genera dump + checksum) y seguridad/restaurar.py (restaura y verifica).

## Politica de retencion

| Zona / dato | Retencion | Justificacion |
|-------------|-----------|---------------|
| raw (MinIO) | 30 dias | Trazabilidad de ingesta reciente; luego se purga |
| curated (MinIO) | 12 meses | Soporta el reproceso del DW del ultimo ano |
| rejected (MinIO) | 90 dias | Tiempo para corregir en el origen y auditar |
| Data warehouse | 5 anos | Analisis historico y tendencias |
| Datos personales (cliente) | Mientras exista el servicio activo | Principio de finalidad (Ley 8968) |
