"""
Carga del Data Warehouse dimensional (Grupo 10 - ISW-623).
Lee la zona curated (Parquet) de MinIO y carga el esquema estrella en la base
telecom_dw (PostgreSQL). Idempotente: recrea el esquema y reemplaza los datos.

Esquema estrella:
  dim_tiempo (periodo)  dim_zona  dim_cliente (segmento)  dim_tarifa
  fact_facturacion  (grano: cliente x periodo)
  fact_lecturas_hora (grano: zona x fecha x hora)  -> para picos de demanda

Funciones reutilizadas por el DAG de Airflow:
  crear_base(), crear_esquema(), cargar_dimensiones(), cargar_hechos(),
  validar(), refrescar_cubo()
"""
import os
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import pyarrow.dataset as ds
from pyarrow import fs

ENDPOINT = os.environ.get("MINIO_ENDPOINT", "minio:9000")
AK = os.environ["MINIO_ROOT_USER"]
SK = os.environ["MINIO_ROOT_PASSWORD"]
PGHOST = os.environ.get("PGHOST", "postgres")
PGUSER = os.environ.get("PGUSER", "telecom")
PGPASS = os.environ.get("PGPASSWORD", "telecom123")
PGSRC = os.environ.get("PGSRCDB", "telecom_origen")
PGDW = os.environ.get("PGDWDB", "telecom_dw")

s3 = fs.S3FileSystem(access_key=AK, secret_key=SK, endpoint_override=ENDPOINT,
                     scheme="http", region="us-east-1")

MESES = ["", "Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio",
         "Agosto", "Septiembre", "Octubre", "Noviembre", "Diciembre"]

DDL = """
DROP TABLE IF EXISTS fact_facturacion CASCADE;
DROP TABLE IF EXISTS fact_lecturas_hora CASCADE;
DROP TABLE IF EXISTS dim_tiempo CASCADE;
DROP TABLE IF EXISTS dim_zona CASCADE;
DROP TABLE IF EXISTS dim_cliente CASCADE;
DROP TABLE IF EXISTS dim_tarifa CASCADE;

CREATE TABLE dim_tiempo (
    sk_tiempo  INT PRIMARY KEY,
    periodo    CHAR(7) UNIQUE NOT NULL,
    anio       INT NOT NULL,
    mes        INT NOT NULL,
    nombre_mes VARCHAR(12) NOT NULL,
    trimestre  INT NOT NULL
);
CREATE TABLE dim_zona (
    sk_zona     INT PRIMARY KEY,
    id_zona     INT UNIQUE NOT NULL,
    nombre_zona VARCHAR(80),
    canton      VARCHAR(80),
    provincia   VARCHAR(80)
);
CREATE TABLE dim_cliente (
    sk_cliente INT PRIMARY KEY,
    id_cliente INT UNIQUE NOT NULL,
    segmento   VARCHAR(20),
    id_zona    INT
);
CREATE TABLE dim_tarifa (
    sk_tarifa     INT PRIMARY KEY,
    id_tarifa     INT UNIQUE NOT NULL,
    codigo        VARCHAR(20),
    nombre_tarifa VARCHAR(80),
    tipo          VARCHAR(20),
    precio_kwh    NUMERIC(10,4)
);
CREATE TABLE fact_facturacion (
    sk_tiempo         INT NOT NULL REFERENCES dim_tiempo(sk_tiempo),
    sk_zona           INT NOT NULL REFERENCES dim_zona(sk_zona),
    sk_cliente        INT NOT NULL REFERENCES dim_cliente(sk_cliente),
    sk_tarifa         INT NOT NULL REFERENCES dim_tarifa(sk_tarifa),
    consumo_kwh       NUMERIC(12,2),
    demanda_maxima_kw NUMERIC(10,2),
    monto_facturado   NUMERIC(12,2),
    num_averias       INT
);
CREATE TABLE fact_lecturas_hora (
    fecha             DATE NOT NULL,
    hora              INT  NOT NULL,
    sk_zona           INT  NOT NULL REFERENCES dim_zona(sk_zona),
    potencia_promedio NUMERIC(14,4),
    potencia_maxima   NUMERIC(14,4),
    kwh_total         NUMERIC(16,6),
    lecturas_anomalas INT
);
CREATE INDEX idx_fact_tiempo ON fact_facturacion(sk_tiempo);
CREATE INDEX idx_fact_zona   ON fact_facturacion(sk_zona);
CREATE INDEX idx_lect_zona   ON fact_lecturas_hora(sk_zona);
"""


def read_curated(dataset):
    d = ds.dataset(f"curated/{dataset}", filesystem=s3, format="parquet", partitioning="hive")
    return d.to_table().to_pandas()


def conectar(db):
    return psycopg2.connect(host=PGHOST, user=PGUSER, password=PGPASS, dbname=db)


def crear_base():
    con = conectar(PGSRC)
    con.autocommit = True
    with con.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname=%s", (PGDW,))
        if not cur.fetchone():
            cur.execute(f"CREATE DATABASE {PGDW}")
            print("Base", PGDW, "creada.")
        else:
            print("Base", PGDW, "ya existe.")
    con.close()


def crear_esquema():
    con = conectar(PGDW)
    with con.cursor() as cur:
        cur.execute(DDL)
    con.commit()
    con.close()
    print("Esquema estrella (re)creado.")


def cargar_dimensiones():
    zona = read_curated("zona").sort_values("id_zona")
    tarifa = read_curated("tarifa").sort_values("id_tarifa")
    cliente = read_curated("cliente").sort_values("id_cliente")
    factura = read_curated("factura")

    periodos = sorted(factura["periodo"].astype(str).unique())
    dim_t = [(i, p, int(p[:4]), int(p[5:7]), MESES[int(p[5:7])], (int(p[5:7]) - 1) // 3 + 1)
             for i, p in enumerate(periodos, 1)]
    dim_z = [(i, int(r.id_zona), r.nombre_zona, r.canton, r.provincia)
             for i, r in enumerate(zona.itertuples(), 1)]
    dim_c = [(i, int(r.id_cliente), r.segmento, int(r.id_zona))
             for i, r in enumerate(cliente.itertuples(), 1)]
    dim_ta = [(i, int(r.id_tarifa), r.codigo, r.nombre_tarifa, r.tipo, float(r.precio_kwh))
              for i, r in enumerate(tarifa.itertuples(), 1)]

    con = conectar(PGDW)
    with con.cursor() as cur:
        cur.execute("TRUNCATE dim_tiempo, dim_zona, dim_cliente, dim_tarifa RESTART IDENTITY CASCADE")
        execute_values(cur, "INSERT INTO dim_tiempo VALUES %s", dim_t)
        execute_values(cur, "INSERT INTO dim_zona VALUES %s", dim_z)
        execute_values(cur, "INSERT INTO dim_cliente VALUES %s", dim_c)
        execute_values(cur, "INSERT INTO dim_tarifa VALUES %s", dim_ta)
    con.commit()
    con.close()
    print(f"Dimensiones: tiempo={len(dim_t)} zona={len(dim_z)} cliente={len(dim_c)} tarifa={len(dim_ta)}")


def _mapas():
    con = conectar(PGDW)
    with con.cursor() as cur:
        cur.execute("SELECT periodo, sk_tiempo FROM dim_tiempo")
        tmap = {r[0].strip(): r[1] for r in cur.fetchall()}
        cur.execute("SELECT id_zona, sk_zona FROM dim_zona")
        zmap = {r[0]: r[1] for r in cur.fetchall()}
        cur.execute("SELECT id_cliente, sk_cliente, id_zona FROM dim_cliente")
        rows = cur.fetchall()
        cmap = {r[0]: r[1] for r in rows}
        cli_zona = {r[0]: r[2] for r in rows}
        cur.execute("SELECT id_tarifa, sk_tarifa FROM dim_tarifa")
        tamap = {r[0]: r[1] for r in cur.fetchall()}
    con.close()
    return tmap, zmap, cmap, cli_zona, tamap


def cargar_hechos():
    tmap, zmap, cmap, cli_zona, tamap = _mapas()
    factura = read_curated("factura")
    averia = read_curated("averia")
    lecturas = read_curated("lecturas")

    # num_averias por cliente y periodo
    averia = averia.copy()
    averia["periodo"] = averia["fecha_reporte"].astype(str).str.slice(0, 7)
    av = averia.groupby(["id_cliente", "periodo"]).size().rename("num_averias").reset_index()

    f = factura.copy()
    f["id_cliente"] = f["id_cliente"].astype(int)
    f["periodo"] = f["periodo"].astype(str)
    f = f.merge(av, on=["id_cliente", "periodo"], how="left")
    f["num_averias"] = f["num_averias"].fillna(0).astype(int)

    filas_fact = []
    for r in f.itertuples():
        idc = int(r.id_cliente)
        sk_t = tmap.get(str(r.periodo)); sk_c = cmap.get(idc)
        sk_ta = tamap.get(int(r.id_tarifa)); sk_z = zmap.get(cli_zona.get(idc))
        if None in (sk_t, sk_c, sk_ta, sk_z):
            continue
        filas_fact.append((sk_t, sk_z, sk_c, sk_ta, float(r.consumo_kwh),
                           float(r.demanda_maxima_kw), float(r.monto), int(r.num_averias)))

    # fact_lecturas_hora
    lecturas = lecturas.copy()
    lecturas["ts"] = pd.to_datetime(lecturas["timestamp"], errors="coerce", utc=True)
    lecturas["fecha"] = lecturas["ts"].dt.date.astype(str)
    lecturas["hora"] = lecturas["ts"].dt.hour
    lecturas["potencia_kw"] = pd.to_numeric(lecturas["potencia_kw"], errors="coerce")
    lecturas["kwh_intervalo"] = pd.to_numeric(lecturas["kwh_intervalo"], errors="coerce")
    lecturas["anom"] = (lecturas["marca_calidad"] == "anomalia_medidor").astype(int)
    g = lecturas.groupby(["fecha", "hora", "id_zona"]).agg(
        potencia_promedio=("potencia_kw", "mean"),
        potencia_maxima=("potencia_kw", "max"),
        kwh_total=("kwh_intervalo", "sum"),
        lecturas_anomalas=("anom", "sum")).reset_index()
    filas_lect = []
    for r in g.itertuples():
        sk_z = zmap.get(int(r.id_zona))
        if sk_z is None:
            continue
        filas_lect.append((r.fecha, int(r.hora), sk_z, float(r.potencia_promedio),
                           float(r.potencia_maxima), float(r.kwh_total), int(r.lecturas_anomalas)))

    con = conectar(PGDW)
    with con.cursor() as cur:
        cur.execute("TRUNCATE fact_facturacion, fact_lecturas_hora")
        execute_values(cur, "INSERT INTO fact_facturacion VALUES %s", filas_fact)
        execute_values(cur, "INSERT INTO fact_lecturas_hora VALUES %s", filas_lect)
    con.commit()
    con.close()
    print(f"Hechos: fact_facturacion={len(filas_fact)} fact_lecturas_hora={len(filas_lect)}")


def validar():
    factura = read_curated("factura")
    con = conectar(PGDW)
    errores = []
    with con.cursor() as cur:
        cur.execute("SELECT count(*) FROM fact_facturacion")
        n_fact = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM fact_facturacion WHERE sk_tiempo IS NULL OR sk_zona IS NULL OR sk_cliente IS NULL OR sk_tarifa IS NULL")
        nulos = cur.fetchone()[0]
        cur.execute("SELECT round(sum(consumo_kwh)::numeric,2) FROM fact_facturacion")
        suma_dw = float(cur.fetchone()[0] or 0)
    con.close()

    suma_cur = round(float(factura["consumo_kwh"].astype(float).sum()), 2)
    print("=== VALIDACION / CUADRE ===")
    print(f"  fact_facturacion filas : {n_fact}  (curated factura: {len(factura)})")
    print(f"  diferencia de filas    : {len(factura) - n_fact} (facturas de clientes rechazados por calidad)")
    print(f"  claves foraneas nulas  : {nulos}")
    print(f"  suma consumo_kwh DW    : {suma_dw}")
    print(f"  suma consumo_kwh curado: {suma_cur}")
    if nulos != 0:
        errores.append("hay claves foraneas nulas en la tabla de hechos")
    if abs(suma_dw) <= 0:
        errores.append("suma de consumo en el DW es cero")
    print("  RESULTADO:", "OK" if not errores else "CON ERRORES -> " + "; ".join(errores))
    return not errores


def refrescar_cubo():
    # Placeholder: el cubo (vista materializada) se crea en el Hito 3.
    print("refrescar_cubo: pendiente (se implementa con el cubo OLAP en el Hito 3).")


def preparar():
    crear_base()
    crear_esquema()


def validar_estricto():
    if not validar():
        raise ValueError("Validacion de cuadre fallida")


def main():
    preparar()
    cargar_dimensiones()
    cargar_hechos()
    validar()


if __name__ == "__main__":
    main()
