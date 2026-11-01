# Hoja de decisiones del dashboard - Grupo 10 ISW-623

Caso: distribuidora de telecomunicaciones (medidores inteligentes, tarifas, facturacion).
Fuente de las cifras: data warehouse telecom_dw (esquema estrella) y reporte de calidad.

## Hallazgo 1: dos zonas concentran las anomalias (posibles perdidas)
Cifra: Aguas Zarcas (93 averias) y Venecia (91 averias) suman 184 de 343 averias totales
(53.6 por ciento), muy por encima del resto de zonas (la siguiente, Florencia, tiene 33).
Accion recomendada: priorizar inspeccion de medidores y campana anti-fraude en Aguas Zarcas
y Venecia, cruzando con los reportes de incidencias tipo Fraude.
Limitacion: se usa el conteo de averias como proxy de perdidas; falta una medicion directa de
kWh registrado contra kWh facturado por zona para cuantificar la perdida tecnica/no tecnica.

## Hallazgo 2: el segmento Industrial domina el consumo
Cifra: el segmento Industrial consume 3,822,542 kWh (57.9 por ciento del total de 6,596,088 kWh),
seguido de Comercial (1,805,961 kWh, 27.4 por ciento) y Residencial (967,586 kWh, 14.7 por ciento).
Accion recomendada: enfocar la gestion de grandes clientes (contratos, mantenimiento preventivo
de medidores industriales) donde se concentra el mayor volumen e ingreso.
Limitacion: pocos clientes industriales explican mucho consumo; un corte o fraude en uno de ellos
tiene alto impacto, por lo que conviene monitoreo individualizado.

## Hallazgo 3: clientes con consumo atipico detectados por calidad
Cifra: la capa de calidad marco 50 facturas con consumo atipico (sobre el percentil 99 de consumo).
Accion recomendada: auditar los medidores de esos clientes para descartar errores de medicion o
consumos irregulares antes de la facturacion.
Limitacion: el umbral es estadistico (percentil 99) sobre el periodo cargado; un umbral por segmento
o estacional podria afinar la deteccion.

## Hallazgo 4: gobernanza de datos de ingesta
Cifra: de los datos ingeridos, la capa de calidad rechazo 94 registros (25 consumo negativo,
25 monto no positivo, 25 periodo invalido, 3 numero de servicio invalido, 10 fechas incoherentes,
6 temperatura fuera de rango) y los aislo en la zona rejected con su motivo.
Accion recomendada: corregir en el origen las reglas de captura (validacion de periodo y de numero
de servicio) para reducir el reproceso.
Limitacion: el analisis asume que las reglas cubren los defectos conocidos; defectos nuevos
requieren agregar reglas.
