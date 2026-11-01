"""
Mediciones propias de desempeno de los motores del proyecto (Grupo 10 - ISW-623).
Mide PostgreSQL (DW), MongoDB, Kafka y MinIO, y escribe docs/mediciones_sgbd.md.
"""
import io
import os
import time
import json
import statistics

RES = {}


def cronometrar(fn, reps=5):
    tiempos = []
    for _ in range(reps):
        t0 = time.perf_counter()
        fn()
        tiempos.append((time.perf_counter() - t0) * 1000.0)
    return round(statistics.mean(tiempos), 2), round(min(tiempos), 2)


def medir_postgres():
    import psycopg2
    con = psycopg2.connect(host="postgres", user=os.environ["PGUSER"],
                           password=os.environ["PGPASSWORD"], dbname="telecom_dw")
    cur = con.cursor()

    def analitico():
        cur.execute("""SELECT z.nombre_zona, SUM(f.consumo_kwh)
                       FROM fact_facturacion f JOIN dim_zona z ON z.sk_zona=f.sk_zona
                       GROUP BY ROLLUP (z.nombre_zona)""")
        cur.fetchall()

    def puntual():
        cur.execute("SELECT * FROM dim_cliente WHERE id_cliente=150")
        cur.fetchall()

    RES["PostgreSQL consulta analitica (ROLLUP)"] = cronometrar(analitico)
    RES["PostgreSQL consulta puntual (por clave)"] = cronometrar(puntual)
    con.close()


def medir_mongo():
    from pymongo import MongoClient
    cli = MongoClient("mongodb://%s:%s@mongo:27017/?authSource=admin" %
                      (os.environ["MONGO_USER"], os.environ["MONGO_PASSWORD"]))
    col = cli["telecom"]["averias"]

    def conteo():
        col.count_documents({})

    def agregacion():
        list(col.aggregate([{"$group": {"_id": "$tipo_incidencia", "n": {"$sum": 1}}}]))

    RES["MongoDB conteo de documentos"] = cronometrar(conteo)
    RES["MongoDB agregacion por tipo"] = cronometrar(agregacion)
    cli.close()


def medir_minio():
    from minio import Minio
    cli = Minio("minio:9000", access_key=os.environ["MINIO_ROOT_USER"],
                secret_key=os.environ["MINIO_ROOT_PASSWORD"], secure=False)
    if not cli.bucket_exists("benchmark"):
        cli.make_bucket("benchmark")
    datos = b"x" * (1024 * 1024)  # 1 MB

    def subir():
        cli.put_object("benchmark", "test.bin", io.BytesIO(datos), len(datos))

    def bajar():
        cli.get_object("benchmark", "test.bin").read()

    RES["MinIO subir objeto 1MB"] = cronometrar(subir)
    RES["MinIO leer objeto 1MB"] = cronometrar(bajar)


def medir_kafka():
    from kafka import KafkaProducer
    prod = KafkaProducer(bootstrap_servers="kafka:9092",
                         value_serializer=lambda v: v, acks=1, linger_ms=5)
    n = 5000
    msg = json.dumps({"benchmark": True, "valor": 123.45}).encode("utf-8")
    t0 = time.perf_counter()
    for _ in range(n):
        prod.send("benchmark-eventos", msg)
    prod.flush()
    dur = time.perf_counter() - t0
    prod.close()
    RES["Kafka throughput de produccion (msgs/seg)"] = (round(n / dur), n)


def escribir_md():
    salida = os.environ.get("OUT", "/docs/mediciones_sgbd.md")
    lineas = ["# Mediciones propias de desempeno - Grupo 10 ISW-623", "",
              "Promedio de 5 repeticiones (salvo Kafka, que mide throughput de 5000 mensajes).",
              "Entorno: contenedores Docker locales del proyecto.", "",
              "| Metrica | Valor |", "|---------|-------|"]
    for k, v in RES.items():
        if "throughput" in k:
            lineas.append(f"| {k} | {v[0]} msgs/seg |")
        else:
            lineas.append(f"| {k} | {v[0]} ms (prom) / {v[1]} ms (min) |")
    texto = "\n".join(lineas) + "\n"
    with open(salida, "w", encoding="utf-8") as f:
        f.write(texto)
    print(texto)
    print("Escrito en", salida)


def main():
    medir_postgres()
    medir_mongo()
    medir_minio()
    medir_kafka()
    escribir_md()


if __name__ == "__main__":
    main()
