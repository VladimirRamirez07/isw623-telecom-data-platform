"""
Capa de calidad (Grupo 10 - ISW-623).
Lee la zona raw de MinIO, aplica las reglas de reglas.py, escribe:
  - curated/  : Parquet particionado (datos que pasan, con marcas)
  - rejected/ : Parquet particionado por motivo (datos que no pasan)
  - reporte_calidad.json / .txt (local, para el informe) y a curated/_reporte/
Es idempotente: purga el prefijo de cada dataset antes de escribir.
"""
import io
import os
import json
import datetime as dt

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs
from minio import Minio
from minio.deleteobjects import DeleteObject

import reglas

ENDPOINT = os.environ.get("MINIO_ENDPOINT", "minio:9000")
AK = os.environ["MINIO_ROOT_USER"]
SK = os.environ["MINIO_ROOT_PASSWORD"]

cli = Minio(ENDPOINT, access_key=AK, secret_key=SK, secure=False)
s3 = fs.S3FileSystem(access_key=AK, secret_key=SK, endpoint_override=ENDPOINT,
                     scheme="http", region="us-east-1")


# ------------- Lectura de raw -------------
def _read(key):
    return cli.get_object("raw", key).read()


def _objs(prefix):
    return sorted(cli.list_objects("raw", prefix=prefix, recursive=True), key=lambda o: o.object_name)


def leer_postgres():
    latest = {}
    for o in _objs("postgres/"):
        tabla = o.object_name.split("/")[-1].split("_")[0]
        latest[tabla] = o.object_name
    return {t: pd.DataFrame(json.loads(_read(k))) for t, k in latest.items()}


def leer_mongo():
    objs = _objs("mongo/")
    if not objs:
        return pd.DataFrame()
    return pd.DataFrame(json.loads(_read(objs[-1].object_name)))


def leer_csv(nombre):
    for o in _objs("archivo/"):
        if o.object_name.endswith(nombre):
            return pd.read_csv(io.BytesIO(_read(o.object_name)))
    return pd.DataFrame()


def leer_streaming():
    filas = []
    for o in _objs("streaming/"):
        for linea in _read(o.object_name).decode("utf-8").splitlines():
            linea = linea.strip()
            if linea:
                filas.append(json.loads(linea))
    return pd.DataFrame(filas)


# ------------- Escritura idempotente -------------
def _purgar(bucket, prefix):
    objs = [DeleteObject(o.object_name) for o in cli.list_objects(bucket, prefix=prefix, recursive=True)]
    if objs:
        list(cli.remove_objects(bucket, objs))


def escribir(df, bucket, dataset, particion):
    _purgar(bucket, dataset + "/")
    if df is None or df.empty:
        return 0
    tabla = pa.Table.from_pandas(df, preserve_index=False)
    cols = [particion] if particion else None
    pq.write_to_dataset(tabla, root_path=f"{bucket}/{dataset}", partition_cols=cols, filesystem=s3)
    return len(df)


# ------------- Proceso -------------
def main():
    print("Leyendo zona raw...")
    pg = leer_postgres()
    averias = leer_mongo()
    clima = leer_csv("clima_diario.csv")
    lecturas = leer_streaming()
    print("  factura:", len(pg.get("factura", [])), "| cliente:", len(pg.get("cliente", [])),
          "| averias:", len(averias), "| clima:", len(clima), "| lecturas:", len(lecturas))

    reporte = {"generado": dt.datetime.now().isoformat(timespec="seconds"), "datasets": {}}

    # dataset -> (curado, rechazado, stats, particion_curated)
    trabajos = []
    cf, rf, sf = reglas.calidad_factura(pg["factura"]); trabajos.append(("factura", cf, rf, sf, "periodo"))
    cc, rc, sc = reglas.calidad_cliente(pg["cliente"]); trabajos.append(("cliente", cc, rc, sc, "segmento"))
    ca, ra, sa = reglas.calidad_averia(averias);        trabajos.append(("averia", ca, ra, sa, "tipo_incidencia"))
    ck, rk, sk = reglas.calidad_clima(clima);           trabajos.append(("clima", ck, rk, sk, "anio_mes"))
    cl, rl, sl = reglas.calidad_lecturas(lecturas);     trabajos.append(("lecturas", cl, rl, sl, "fecha"))

    # dimensiones sin regla de rechazo propia -> curated directo (zona, tarifa, medidor)
    for t in ("zona", "tarifa", "medidor"):
        if t in pg:
            escribir(pg[t], "curated", t, None)

    for nombre, curado, rechazado, stats, part in trabajos:
        n_cur = escribir(curado, "curated", nombre, part)
        n_rej = escribir(rechazado, "rejected", nombre, "motivo_rechazo")
        stats["escritos_curated"] = n_cur
        stats["escritos_rejected"] = n_rej
        reporte["datasets"][nombre] = stats
        print(f"  {nombre:9} curated={n_cur:6} rejected={n_rej:4} "
              f"rechazos={stats['rechazados']} marcas={stats['marcados']} corregidos={stats['corregidos']}")

    # ------------- Reporte -------------
    with open("reporte_calidad.json", "w", encoding="utf-8") as f:
        json.dump(reporte, f, ensure_ascii=False, indent=2)

    lineas = ["REPORTE DE CALIDAD - Grupo 10 ISW-623", "Generado: " + reporte["generado"], ""]
    tot_rej = 0
    for ds, st in reporte["datasets"].items():
        lineas.append(f"[{ds}] leidos={st['leidos']} curados={st['curados']} corregidos={st['corregidos']}")
        for mot, n in st["rechazados"].items():
            if n:
                lineas.append(f"    RECHAZADO {mot}: {n}")
                tot_rej += n
        for mar, n in st["marcados"].items():
            if n:
                lineas.append(f"    MARCADO   {mar}: {n}")
    lineas.append("")
    lineas.append(f"Total registros rechazados: {tot_rej}")
    texto = "\n".join(lineas)
    with open("reporte_calidad.txt", "w", encoding="utf-8") as f:
        f.write(texto + "\n")

    # subir reporte al lake
    data = json.dumps(reporte, ensure_ascii=False, indent=2).encode("utf-8")
    cli.put_object("curated", "_reporte/reporte_calidad.json", io.BytesIO(data), len(data),
                   content_type="application/json")

    print("\n" + texto)
    print("\nReporte escrito en calidad/reporte_calidad.(json|txt) y en curated/_reporte/")


if __name__ == "__main__":
    main()
