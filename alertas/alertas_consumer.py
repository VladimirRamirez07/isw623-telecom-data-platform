"""
Alertas en tiempo real por umbral (Grupo 10 - ISW-623, requisito adicional a).

Consume el stream de lecturas de medidores desde Kafka (topic 'lecturas-medidores')
y, cuando una lectura cruza un umbral, dispara una ALERTA con notificacion simulada
(se imprime en consola y se registra en alertas/registro_alertas.log).

Reglas de umbral:
  - VOLTAJE_BAJO   : voltaje por debajo de UMBRAL_VOLTAJE_MIN (caida de tension / posible perdida)
  - SOBRECONSUMO   : potencia_kw por encima del umbral del segmento del cliente
  - POSIBLE_FRAUDE : el medidor reporta estado 'PosibleFraude' (baja tension sostenida en zona de perdidas)

Variables de entorno:
  KAFKA_BOOTSTRAP      servidores de Kafka (default: localhost:9092)
  KAFKA_TOPIC          topic de entrada   (default: lecturas-medidores)
  UMBRAL_VOLTAJE_MIN   umbral de voltaje  (default: 110)

Uso:
  python alertas_consumer.py                 # continuo (demo en vivo)
  python alertas_consumer.py --duracion 45   # corre 45 s y termina con resumen
  python alertas_consumer.py --max-eventos 1000
"""
import os
import json
import time
import argparse
from datetime import datetime, timezone

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "lecturas-medidores")
UMBRAL_VOLTAJE_MIN = float(os.environ.get("UMBRAL_VOLTAJE_MIN", "110"))

# Umbral de potencia instantanea (kW) por segmento. Sobre este valor se considera sobreconsumo.
UMBRAL_POTENCIA = {"Residencial": 4.0, "Comercial": 30.0, "Industrial": 300.0}

LOG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "registro_alertas.log")
DESTINO_SIMULADO = "operaciones@telecom.cr"


def evaluar(lectura):
    """Devuelve la lista de alertas (tipo, severidad, detalle) que dispara la lectura."""
    alertas = []
    voltaje = float(lectura.get("voltaje", 120.0))
    potencia = float(lectura.get("potencia_kw", 0.0))
    segmento = lectura.get("segmento", "Residencial")

    if voltaje < UMBRAL_VOLTAJE_MIN:
        alertas.append(("VOLTAJE_BAJO", "ALTA",
                        "voltaje %.1f V por debajo del umbral %.1f V" % (voltaje, UMBRAL_VOLTAJE_MIN)))

    umbral_p = UMBRAL_POTENCIA.get(segmento)
    if umbral_p is not None and potencia > umbral_p:
        alertas.append(("SOBRECONSUMO", "MEDIA",
                        "potencia %.1f kW sobre el umbral %.1f kW del segmento %s" % (potencia, umbral_p, segmento)))

    if lectura.get("estado") == "PosibleFraude":
        alertas.append(("POSIBLE_FRAUDE", "ALTA", "el medidor reporta posible fraude"))

    return alertas


def notificar(lectura, tipo, severidad, detalle, fh):
    """Notificacion simulada: imprime en consola y registra en el log."""
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    linea = ("[ALERTA][%s] %s medidor=%s cliente=%s zona=%s segmento=%s tipo=%s :: %s"
             % (severidad, ts, lectura.get("id_medidor"), lectura.get("id_cliente"),
                lectura.get("id_zona"), lectura.get("segmento"), tipo, detalle))
    aviso = "    -> notificacion simulada enviada a %s (canal: correo/SMS)" % DESTINO_SIMULADO
    print(linea)
    print(aviso)
    fh.write(linea + "\n")
    fh.write(aviso + "\n")
    fh.flush()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duracion", type=float, default=0, help="segundos de ejecucion (0 = infinito)")
    ap.add_argument("--max-eventos", type=int, default=0, help="maximo de eventos a procesar (0 = sin limite)")
    args = ap.parse_args()

    try:
        from kafka import KafkaConsumer
    except ImportError:
        raise SystemExit("Falta kafka-python. Instala con: pip install -r requirements.txt")

    print("[alertas] bootstrap:", BOOTSTRAP, "| topic:", TOPIC)
    print("[alertas] umbrales -> voltaje_min: %.1f V | potencia(kW): %s" % (UMBRAL_VOLTAJE_MIN, UMBRAL_POTENCIA))

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP.split(","),
        group_id="alertas-g10",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=1000,
    )
    print("[alertas] escuchando el stream en tiempo real...\n")

    eventos = 0
    total_alertas = 0
    por_tipo = {}
    inicio = time.time()
    fh = open(LOG, "a", encoding="utf-8")
    fh.write("==== Sesion de alertas iniciada %s UTC ====\n"
             % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    try:
        while True:
            if args.duracion and (time.time() - inicio) >= args.duracion:
                break
            if args.max_eventos and eventos >= args.max_eventos:
                break
            for msg in consumer:
                eventos += 1
                for tipo, sev, detalle in evaluar(msg.value):
                    notificar(msg.value, tipo, sev, detalle, fh)
                    total_alertas += 1
                    por_tipo[tipo] = por_tipo.get(tipo, 0) + 1
                if args.duracion and (time.time() - inicio) >= args.duracion:
                    break
                if args.max_eventos and eventos >= args.max_eventos:
                    break
    except KeyboardInterrupt:
        print("\n[alertas] detenido por el usuario.")
    finally:
        resumen = ("\n===== RESUMEN DE ALERTAS =====\n"
                   "Eventos procesados: %d\n"
                   "Alertas disparadas: %d\n"
                   "Por tipo: %s\n" % (eventos, total_alertas, por_tipo))
        print(resumen)
        fh.write(resumen)
        fh.close()
        consumer.close()


if __name__ == "__main__":
    main()
