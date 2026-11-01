"""
Productor de streaming (Grupo 10 - ISW-623).
Simula lecturas de medidores inteligentes en vivo y las publica en Kafka,
topic 'lecturas-medidores'. Los medidores, clientes y zonas provienen del
catalogo generado por generar_fuentes.py, de modo que el streaming es
consistente con la fuente relacional.

Variables de entorno:
  KAFKA_BOOTSTRAP  servidores de Kafka (default: localhost:9092)
  KAFKA_TOPIC      topic de salida    (default: lecturas-medidores)

Uso:
  python producer_lecturas.py                # flujo continuo (demo en vivo)
  python producer_lecturas.py --max 500      # emite 500 eventos y termina
  python producer_lecturas.py --rate 50      # ~50 eventos por segundo
"""
import os
import csv
import json
import time
import random
import argparse
from datetime import datetime, timezone

import config as C

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "lecturas-medidores")
CATALOGO = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                        "..", "datos", "origen", "medidores_catalogo.csv")

# Demanda base instantanea (kW) por segmento
DEMANDA_BASE = {"Residencial": (0.4, 2.0), "Comercial": (4.0, 25.0), "Industrial": (40.0, 280.0)}

# Factor de demanda por hora del dia (picos: mediodia y 18-21h)
FACTOR_HORA = {h: 0.5 for h in range(24)}
FACTOR_HORA.update({7: 0.8, 8: 0.9, 12: 1.1, 13: 1.1,
                    18: 1.3, 19: 1.5, 20: 1.5, 21: 1.3, 22: 0.9})

VOLTAJE_NOMINAL = 120.0


def cargar_catalogo():
    medidores = []
    with open(CATALOGO, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            medidores.append({
                "id_medidor": int(row["id_medidor"]),
                "id_cliente": int(row["id_cliente"]),
                "id_zona": int(row["id_zona"]),
                "segmento": row["segmento"],
            })
    return medidores


def construir_lectura(m, rng):
    ahora = datetime.now(timezone.utc)
    factor = FACTOR_HORA.get(ahora.hour, 0.5)
    base_min, base_max = DEMANDA_BASE[m["segmento"]]
    base = rng.uniform(base_min, base_max)
    potencia = base * factor * rng.uniform(0.85, 1.15)

    estado = "OK"
    voltaje = round(rng.gauss(VOLTAJE_NOMINAL, 1.5), 1)

    # Picos atipicos ocasionales
    if rng.random() < 0.01:
        potencia *= rng.uniform(2.5, 4.0)
        estado = "ConsumoAtipico"

    # Zonas con perdidas: caidas de voltaje y posible fraude
    if m["id_zona"] in C.ZONAS_CON_PERDIDAS and rng.random() < 0.05:
        voltaje = round(rng.uniform(95, 108), 1)
        estado = "PosibleFraude"
    elif voltaje < 112 and estado == "OK":
        estado = "AlertaVoltaje"

    potencia = round(potencia, 3)
    # kWh consumidos en el intervalo (se asume lectura cada ~5 s)
    kwh_intervalo = round(potencia * (5.0 / 3600.0), 6)

    return {
        "id_medidor": m["id_medidor"],
        "id_cliente": m["id_cliente"],
        "id_zona": m["id_zona"],
        "segmento": m["segmento"],
        "timestamp": ahora.isoformat(),
        "potencia_kw": potencia,
        "kwh_intervalo": kwh_intervalo,
        "voltaje": voltaje,
        "estado": estado,
        "fuente": "medidor_inteligente",
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--max", type=int, default=0, help="numero maximo de eventos (0 = infinito)")
    ap.add_argument("--rate", type=float, default=20.0, help="eventos por segundo aprox.")
    args = ap.parse_args()

    try:
        from kafka import KafkaProducer
    except ImportError:
        raise SystemExit("Falta kafka-python. Instala con: pip install -r requirements.txt")

    medidores = cargar_catalogo()
    rng = random.Random(C.SEED)
    print("[producer] medidores en catalogo:", len(medidores))
    print("[producer] bootstrap:", BOOTSTRAP, "| topic:", TOPIC)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=50,
    )
    print("[producer] conectado a Kafka. Enviando eventos...")

    intervalo = 1.0 / args.rate if args.rate > 0 else 0
    enviados = 0
    try:
        while True:
            m = rng.choice(medidores)
            lectura = construir_lectura(m, rng)
            producer.send(TOPIC, key=lectura["id_medidor"], value=lectura)
            enviados += 1
            if enviados % 100 == 0:
                print("[producer] enviados:", enviados, "ultimo estado:", lectura["estado"])
            if args.max and enviados >= args.max:
                break
            if intervalo:
                time.sleep(intervalo)
    except KeyboardInterrupt:
        print("\n[producer] detenido por el usuario.")
    finally:
        producer.flush()
        producer.close()
        print("[producer] total enviados:", enviados)


if __name__ == "__main__":
    main()
