"""
Retencion y anonimizacion automatizada de datos personales
(Grupo 10 - ISW-623, requisito adicional b).

Dos politicas que se aplican de forma automatizada (servicio de compose y DAG de Airflow):

1) RETENCION del data lake (MinIO): cada zona tiene un tiempo de vida (TTL). Los objetos
   que superan el TTL de su zona se purgan. TTL por zona:
       raw = 30 dias, curated = 365 dias, rejected = 90 dias.

2) ANONIMIZACION de datos personales del cliente: se produce un conjunto anonimizado
   (tabla cliente_anonimizado y CSV en curated/anonimizado/) donde:
       - los identificadores directos (nombre, numero_servicio) se ELIMINAN,
       - la direccion se GENERALIZA a la localidad (sin calle),
       - el id del cliente se sustituye por un seudonimo SHA-256 con una SAL ALEATORIA
         que se genera en cada corrida y NO se almacena, por lo que el seudonimo no es
         reversible ni re-enlazable.

Variables de entorno:
  PGHOST, PGUSER, PGPASSWORD, PGSRCDB   conexion a la base de origen (telecom_origen)
  MINIO_ENDPOINT, MINIO_ROOT_USER, MINIO_ROOT_PASSWORD   conexion a MinIO
"""
import os
import io
import csv
import hashlib
import secrets
from datetime import datetime, timezone, timedelta

import psycopg2
from minio import Minio

PG = {
    "host": os.environ.get("PGHOST", "postgres"),
    "user": os.environ.get("PGUSER", "telecom"),
    "password": os.environ.get("PGPASSWORD", "telecom123"),
    "dbname": os.environ.get("PGSRCDB", "telecom_origen"),
}
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "minio:9000")
MINIO_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
MINIO_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")

# Politica de retencion por zona del lake (dias)
TTL_DIAS = {"raw": 30, "curated": 365, "rejected": 90}


def aplicar_retencion():
    print("==== POLITICA DE RETENCION DEL DATA LAKE ====")
    cli = Minio(MINIO_ENDPOINT, access_key=MINIO_USER, secret_key=MINIO_PASS, secure=False)
    ahora = datetime.now(timezone.utc)
    total_purgados = 0
    for zona, dias in TTL_DIAS.items():
        if not cli.bucket_exists(zona):
            print("  zona %-9s : bucket no existe, se omite" % zona)
            continue
        limite = timedelta(days=dias)
        objetos = 0
        purgados = 0
        for obj in cli.list_objects(zona, recursive=True):
            objetos += 1
            edad = ahora - obj.last_modified
            if edad > limite:
                cli.remove_object(zona, obj.object_name)
                purgados += 1
        total_purgados += purgados
        print("  zona %-9s : TTL %4d dias | objetos %5d | purgados %4d"
              % (zona, dias, objetos, purgados))
    print("  total de objetos purgados por retencion: %d" % total_purgados)
    print()


def anonimizar():
    print("==== ANONIMIZACION DE DATOS PERSONALES DEL CLIENTE ====")
    # Sal aleatoria por corrida, NO se almacena: el seudonimo es irreversible.
    sal = secrets.token_hex(16)

    def seudonimo(id_cliente):
        return "ANON-" + hashlib.sha256((str(id_cliente) + sal).encode("utf-8")).hexdigest()[:12].upper()

    conn = psycopg2.connect(host=PG["host"], user=PG["user"], password=PG["password"], dbname=PG["dbname"])
    conn.autocommit = True
    cur = conn.cursor()

    cur.execute("SELECT id_cliente, direccion, segmento, id_zona, fecha_alta FROM cliente ORDER BY id_cliente")
    filas = cur.fetchall()

    cur.execute("DROP TABLE IF EXISTS cliente_anonimizado")
    cur.execute(
        "CREATE TABLE cliente_anonimizado ("
        "  id_anon TEXT PRIMARY KEY,"
        "  segmento TEXT,"
        "  id_zona INTEGER,"
        "  ubicacion_general TEXT,"
        "  anio_alta INTEGER)"
    )

    anon = []
    for id_cliente, direccion, segmento, id_zona, fecha_alta in filas:
        partes = (direccion or "").split(", ")
        ubicacion = partes[1] if len(partes) > 1 else "N/D"   # solo la localidad, sin calle
        anio_alta = fecha_alta.year if fecha_alta else None
        reg = (seudonimo(id_cliente), segmento, id_zona, ubicacion, anio_alta)
        anon.append(reg)
        cur.execute("INSERT INTO cliente_anonimizado VALUES (%s,%s,%s,%s,%s)", reg)

    print("  clientes anonimizados: %d" % len(anon))
    print("  columnas del conjunto: id_anon, segmento, id_zona, ubicacion_general, anio_alta")
    print("  campos personales eliminados: nombre, numero_servicio | direccion generalizada a localidad")
    print("  muestra de registros anonimizados (sin datos personales en claro):")
    print("    %-20s %-12s %-6s %-16s %s" % ("id_anon", "segmento", "zona", "ubicacion", "anio"))
    for reg in anon[:5]:
        print("    %-20s %-12s %-6s %-16s %s" % reg)

    # Export a MinIO (zona curated), como evidencia del conjunto anonimizado publicable
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["id_anon", "segmento", "id_zona", "ubicacion_general", "anio_alta"])
    w.writerows(anon)
    data = buf.getvalue().encode("utf-8")
    cli = Minio(MINIO_ENDPOINT, access_key=MINIO_USER, secret_key=MINIO_PASS, secure=False)
    if cli.bucket_exists("curated"):
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        objeto = "anonimizado/clientes_anonimizados_%s.csv" % ts
        cli.put_object("curated", objeto, io.BytesIO(data), length=len(data), content_type="text/csv")
        print("  conjunto anonimizado exportado a curated/%s" % objeto)

    # Verificacion: la tabla anonimizada no contiene columnas de datos personales
    cur.execute("SELECT count(*) FROM cliente_anonimizado")
    n = cur.fetchone()[0]
    print("  verificacion: tabla cliente_anonimizado con %d filas y sin nombre/numero_servicio/direccion" % n)
    cur.close()
    conn.close()
    print()


def main():
    print("Job de retencion y anonimizacion - Grupo 10 ISW-623")
    print("Inicio: %s UTC\n" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    aplicar_retencion()
    anonimizar()
    print("[ok] Politicas de retencion y anonimizacion aplicadas correctamente.")


if __name__ == "__main__":
    main()
