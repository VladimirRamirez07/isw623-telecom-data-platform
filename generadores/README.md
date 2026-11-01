# Generadores de datos - Grupo 10

Todos los datos son sinteticos y se generan de forma determinista con la semilla
del grupo (suma de carnes = 1526441978), definida en `config.py`.

## Fuentes batch

    python generar_fuentes.py

Produce en `datos/origen/`:

- `seed_origen.sql` : DDL + datos de la fuente relacional (PostgreSQL): zona, tarifa, cliente, medidor, factura.
- `averias.json` : documentos de averias e incidencias para MongoDB.
- `clima_diario.csv` : clima diario por zona (fuente de archivo).
- `tarifas_vigentes.csv` : snapshot de tarifas vigentes (fuente de archivo).
- `medidores_catalogo.csv` : catalogo usado por el productor de streaming.

Tambien escribe `generadores/sql/schema_origen.sql` (solo DDL, versionado).

## Flujo de streaming (Kafka)

    pip install -r requirements.txt
    python producer_lecturas.py            # flujo continuo
    python producer_lecturas.py --max 500  # lote de prueba

Publica lecturas de medidores en el topic `lecturas-medidores`.
Configurable con las variables de entorno KAFKA_BOOTSTRAP y KAFKA_TOPIC.

## Notas de coherencia

- Zonas 3 y 6 concentran mas fraude y perdidas (para la pregunta de zonas con perdidas anomalas).
- Un porcentaje de clientes tiene consumo atipico (para la pregunta de consumo atipico).
- La demanda del streaming sigue un patron por hora con picos al mediodia y en la noche.
