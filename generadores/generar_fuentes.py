"""
Generador de las fuentes batch del proyecto (Grupo 10 - ISW-623).
Produce, de forma determinista con la semilla del grupo:

  1. Relacional (PostgreSQL)  -> datos/origen/seed_origen.sql  (DDL + datos)
                                 generadores/sql/schema_origen.sql (solo DDL, versionado)
  2. Semiestructurada (Mongo) -> datos/origen/averias.json
  3. Archivo / API (CSV)      -> datos/origen/clima_diario.csv
                                 datos/origen/tarifas_vigentes.csv

El flujo de streaming (Kafka) se genera con producer_lecturas.py (aparte).
"""
import os
import csv
import json
import random
from datetime import date, timedelta, datetime

import config as C

random.seed(C.SEED)

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(REPO, "datos", "origen")
SQL_DIR = os.path.join(REPO, "generadores", "sql")
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(SQL_DIR, exist_ok=True)


def q(txt):
    """Escapa comillas simples para SQL."""
    return str(txt).replace("'", "''")


def periodos(fecha_fin, n):
    """Lista de n periodos 'YYYY-MM' terminando en fecha_fin, mas antiguos primero."""
    out = []
    y, m = fecha_fin.year, fecha_fin.month
    for _ in range(n):
        out.append(date(y, m, 1))
        m -= 1
        if m == 0:
            m = 12
            y -= 1
    return list(reversed(out))


# ----------------------------------------------------------------------------
# DDL del esquema de origen
# ----------------------------------------------------------------------------
DDL = """-- Esquema de la fuente relacional (PostgreSQL) - Grupo 10 ISW-623
DROP TABLE IF EXISTS factura CASCADE;
DROP TABLE IF EXISTS medidor CASCADE;
DROP TABLE IF EXISTS cliente CASCADE;
DROP TABLE IF EXISTS tarifa CASCADE;
DROP TABLE IF EXISTS zona CASCADE;

CREATE TABLE zona (
    id_zona     INT PRIMARY KEY,
    nombre_zona VARCHAR(80) NOT NULL,
    canton      VARCHAR(80) NOT NULL,
    provincia   VARCHAR(80) NOT NULL
);

CREATE TABLE tarifa (
    id_tarifa     INT PRIMARY KEY,
    codigo        VARCHAR(20)  NOT NULL,
    nombre_tarifa VARCHAR(80)  NOT NULL,
    tipo          VARCHAR(20)  NOT NULL,
    precio_kwh    NUMERIC(10,4) NOT NULL,
    cargo_fijo    NUMERIC(10,2) NOT NULL,
    vigente_desde DATE NOT NULL
);

CREATE TABLE cliente (
    id_cliente      INT PRIMARY KEY,
    nombre          VARCHAR(120) NOT NULL,
    direccion       VARCHAR(200) NOT NULL,          -- dato personal
    numero_servicio VARCHAR(30)  NOT NULL UNIQUE,   -- dato personal
    segmento        VARCHAR(20)  NOT NULL,
    id_zona         INT NOT NULL REFERENCES zona(id_zona),
    fecha_alta      DATE NOT NULL
);

CREATE TABLE medidor (
    id_medidor        INT PRIMARY KEY,
    id_cliente        INT NOT NULL REFERENCES cliente(id_cliente),
    serie             VARCHAR(30) NOT NULL UNIQUE,
    tipo              VARCHAR(30) NOT NULL,
    fecha_instalacion DATE NOT NULL
);

CREATE TABLE factura (
    id_factura        INT PRIMARY KEY,
    id_cliente        INT NOT NULL REFERENCES cliente(id_cliente),
    id_tarifa         INT NOT NULL REFERENCES tarifa(id_tarifa),
    periodo           CHAR(7) NOT NULL,             -- YYYY-MM
    consumo_kwh       NUMERIC(12,2) NOT NULL,
    demanda_maxima_kw NUMERIC(10,2) NOT NULL,
    monto             NUMERIC(12,2) NOT NULL,
    fecha_emision     DATE NOT NULL,
    fecha_registro    TIMESTAMP NOT NULL,           -- marca para extraccion incremental
    estado            VARCHAR(20) NOT NULL
);

CREATE INDEX idx_factura_periodo  ON factura(periodo);
CREATE INDEX idx_factura_cliente  ON factura(id_cliente);
CREATE INDEX idx_factura_registro ON factura(fecha_registro);
CREATE INDEX idx_cliente_zona     ON cliente(id_zona);
"""


def generar():
    lista_periodos = periodos(C.FECHA_FIN, C.MESES_HISTORIA)

    # ---------------- Zonas ----------------
    zonas = [{"id_zona": z[0], "nombre_zona": z[1], "canton": z[2], "provincia": z[3]}
             for z in C.ZONAS]

    # ---------------- Tarifas ----------------
    tarifas = [{"id_tarifa": t[0], "codigo": t[1], "nombre_tarifa": t[2], "tipo": t[3],
                "precio_kwh": t[4], "cargo_fijo": t[5], "vigente_desde": t[6]}
               for t in C.TARIFAS]

    # ---------------- Clientes ----------------
    clientes = []
    usados_nis = set()
    atipicos = set()
    n_atipicos = max(1, int(C.N_CLIENTES * C.PCT_CONSUMO_ATIPICO))
    for i in range(1, C.N_CLIENTES + 1):
        segmento = random.choices(C.SEGMENTOS, weights=C.PESO_SEGMENTO, k=1)[0]
        zona = random.choice(C.ZONAS)
        nombre = random.choice(C.NOMBRES) + " " + random.choice(C.APELLIDOS) + " " + random.choice(C.APELLIDOS)
        while True:
            nis = "NIS-%07d" % random.randint(1000000, 9999999)
            if nis not in usados_nis:
                usados_nis.add(nis)
                break
        direccion = "%s %s, %s" % (random.choice(C.TIPO_VIA), random.choice(C.APELLIDOS), zona[1])
        fecha_alta = C.FECHA_FIN - timedelta(days=random.randint(60, 2200))
        clientes.append({
            "id_cliente": i, "nombre": nombre, "direccion": direccion,
            "numero_servicio": nis, "segmento": segmento, "id_zona": zona[0],
            "fecha_alta": fecha_alta,
        })
    for c in random.sample(clientes, n_atipicos):
        atipicos.add(c["id_cliente"])

    # ---------------- Medidores ----------------
    medidores = []
    mid = 1
    for c in clientes:
        n_med = 2 if random.random() < 0.10 else 1
        for _ in range(n_med):
            inst = c["fecha_alta"] + timedelta(days=random.randint(0, 40))
            medidores.append({
                "id_medidor": mid, "id_cliente": c["id_cliente"],
                "serie": "MED-%08d" % (10000000 + mid),
                "tipo": "Inteligente",
                "fecha_instalacion": inst,
            })
            mid += 1

    # ---------------- Facturas ----------------
    # Patron estacional simple: factor por mes (clima caliente = mas consumo)
    factor_mes = {1:1.05,2:1.08,3:1.12,4:1.10,5:0.98,6:0.95,7:0.93,8:0.95,9:0.97,10:1.00,11:1.02,12:1.06}
    facturas = []
    fid = 1
    for c in clientes:
        tarifa_id = random.choice(C.TARIFA_POR_SEGMENTO[c["segmento"]])
        tarifa = next(t for t in tarifas if t["id_tarifa"] == tarifa_id)
        base_min, base_max = C.CONSUMO_BASE[c["segmento"]]
        base = random.uniform(base_min, base_max)
        es_atipico = c["id_cliente"] in atipicos
        for p in lista_periodos:
            if date(p.year, p.month, 1) < date(c["fecha_alta"].year, c["fecha_alta"].month, 1):
                continue
            consumo = base * factor_mes[p.month] * random.uniform(0.85, 1.15)
            if es_atipico and random.random() < 0.5:
                consumo *= random.uniform(2.5, 4.0)   # pico atipico
            consumo = round(consumo, 2)
            # demanda maxima (kW): consumo mensual repartido con factor de carga
            demanda = round((consumo / (30 * 24)) * random.uniform(2.5, 4.5), 2)
            monto = round(consumo * tarifa["precio_kwh"] + tarifa["cargo_fijo"], 2)
            fecha_emision = date(p.year, p.month, 1) + timedelta(days=random.randint(28, 32))
            fecha_registro = datetime(fecha_emision.year, fecha_emision.month, fecha_emision.day,
                                      random.randint(0, 23), random.randint(0, 59))
            if p == lista_periodos[-1]:
                estado = random.choices(["Pagada", "Pendiente"], weights=[0.5, 0.5])[0]
            else:
                estado = random.choices(["Pagada", "Pendiente", "Anulada"], weights=[0.9, 0.07, 0.03])[0]
            facturas.append({
                "id_factura": fid, "id_cliente": c["id_cliente"], "id_tarifa": tarifa_id,
                "periodo": "%04d-%02d" % (p.year, p.month), "consumo_kwh": consumo,
                "demanda_maxima_kw": demanda, "monto": monto,
                "fecha_emision": fecha_emision, "fecha_registro": fecha_registro, "estado": estado,
            })
            fid += 1

    # ---------------- Averias (MongoDB) ----------------
    averias = []
    n_averias = 420
    cli_por_zona = {}
    for c in clientes:
        cli_por_zona.setdefault(c["id_zona"], []).append(c)
    for i in range(1, n_averias + 1):
        # zonas con perdidas concentran mas fraude
        if random.random() < 0.35:
            id_zona = random.choice(C.ZONAS_CON_PERDIDAS)
        else:
            id_zona = random.choice(C.ZONAS)[0]
        if id_zona in C.ZONAS_CON_PERDIDAS and random.random() < 0.45:
            tipo = "Fraude"
        else:
            tipo = random.choice(C.TIPOS_INCIDENCIA)
        med = random.choice([m for m in medidores
                             if next(cc for cc in clientes if cc["id_cliente"] == m["id_cliente"])["id_zona"] == id_zona]
                            ) if any(cc["id_zona"] == id_zona for cc in clientes) else random.choice(medidores)
        f_rep = C.FECHA_FIN - timedelta(days=random.randint(0, 540))
        resuelta = random.random() < 0.8
        f_res = (f_rep + timedelta(days=random.randint(1, 20))) if resuelta else None
        doc = {
            "id_reporte": "AVR-%06d" % i,
            "id_medidor": med["id_medidor"],
            "id_cliente": med["id_cliente"],
            "id_zona": id_zona,
            "tipo_incidencia": tipo,
            "severidad": random.choices(C.SEVERIDADES, weights=[0.35, 0.35, 0.22, 0.08])[0],
            "canal_reporte": random.choice(C.CANALES),
            "estado": "Resuelta" if resuelta else random.choice(["Abierta", "EnProceso"]),
            "fecha_reporte": f_rep.isoformat(),
            "fecha_resolucion": f_res.isoformat() if f_res else None,
            "descripcion": "Reporte de %s en zona %d" % (tipo, id_zona),
            "metadatos": {
                "prioridad": random.randint(1, 5),
                "reincidente": random.random() < 0.2,
            },
        }
        averias.append(doc)

    # ---------------- Clima (CSV archivo) ----------------
    clima = []
    dia = C.FECHA_FIN - timedelta(days=C.MESES_HISTORIA * 31)
    while dia <= C.FECHA_FIN:
        for z in C.ZONAS:
            temp = round(random.uniform(21, 31) + (3 if dia.month in (2, 3, 4) else 0) * random.random(), 1)
            hum = random.randint(70, 98)
            prec = round(max(0.0, random.gauss(8, 12)), 1)
            clima.append({
                "fecha": dia.isoformat(), "id_zona": z[0],
                "temperatura_media": temp, "humedad": hum, "precipitacion_mm": prec,
            })
        dia += timedelta(days=1)

    # ---------------- Inyeccion controlada de datos sucios (para la capa de calidad) ----------------
    sucios = {"factura": 0, "cliente": 0, "averia": 0, "clima": 0}
    # Facturas: ~1.5% con defectos (consumo negativo, monto cero, periodo invalido)
    n_fact = max(3, int(len(facturas) * 0.015))
    for i, fa in enumerate(random.sample(facturas, n_fact)):
        d = i % 3
        if d == 0:
            fa["consumo_kwh"] = -abs(fa["consumo_kwh"])
        elif d == 1:
            fa["monto"] = 0.0
        else:
            fa["periodo"] = fa["periodo"][:5] + "13"   # mes invalido
        sucios["factura"] += 1
    # Clientes: ~1% con numero_servicio malformado (no cumple patron NIS)
    for c in random.sample(clientes, max(2, int(len(clientes) * 0.01))):
        c["numero_servicio"] = "SINID%05d" % c["id_cliente"]
        sucios["cliente"] += 1
    # Averias: ~10 con fechas incoherentes (resolucion antes del reporte)
    candidatas = [a for a in averias if a["fecha_resolucion"]]
    for a in random.sample(candidatas, min(10, len(candidatas))):
        a["fecha_reporte"], a["fecha_resolucion"] = a["fecha_resolucion"], a["fecha_reporte"]
        sucios["averia"] += 1
    # Clima: ~6 con temperatura absurda
    for row in random.sample(clima, min(6, len(clima))):
        row["temperatura_media"] = 999.9
        sucios["clima"] += 1
    print("Datos sucios inyectados:", sucios)

    # ============================================================
    # Escritura de archivos
    # ============================================================

    # DDL versionado (solo esquema)
    with open(os.path.join(SQL_DIR, "schema_origen.sql"), "w", encoding="utf-8") as f:
        f.write(DDL)

    # seed_origen.sql (DDL + datos) para /docker-entrypoint-initdb.d
    path_sql = os.path.join(DATA_DIR, "seed_origen.sql")
    with open(path_sql, "w", encoding="utf-8") as f:
        f.write(DDL)
        f.write("\n-- ============ DATOS ============\n")
        f.write("BEGIN;\n")
        for z in zonas:
            f.write("INSERT INTO zona VALUES (%d,'%s','%s','%s');\n" %
                    (z["id_zona"], q(z["nombre_zona"]), q(z["canton"]), q(z["provincia"])))
        for t in tarifas:
            f.write("INSERT INTO tarifa VALUES (%d,'%s','%s','%s',%.4f,%.2f,'%s');\n" %
                    (t["id_tarifa"], q(t["codigo"]), q(t["nombre_tarifa"]), q(t["tipo"]),
                     t["precio_kwh"], t["cargo_fijo"], t["vigente_desde"].isoformat()))
        for c in clientes:
            f.write("INSERT INTO cliente VALUES (%d,'%s','%s','%s','%s',%d,'%s');\n" %
                    (c["id_cliente"], q(c["nombre"]), q(c["direccion"]), q(c["numero_servicio"]),
                     q(c["segmento"]), c["id_zona"], c["fecha_alta"].isoformat()))
        for m in medidores:
            f.write("INSERT INTO medidor VALUES (%d,%d,'%s','%s','%s');\n" %
                    (m["id_medidor"], m["id_cliente"], q(m["serie"]), q(m["tipo"]),
                     m["fecha_instalacion"].isoformat()))
        for fa in facturas:
            f.write("INSERT INTO factura VALUES (%d,%d,%d,'%s',%.2f,%.2f,%.2f,'%s','%s','%s');\n" %
                    (fa["id_factura"], fa["id_cliente"], fa["id_tarifa"], fa["periodo"],
                     fa["consumo_kwh"], fa["demanda_maxima_kw"], fa["monto"],
                     fa["fecha_emision"].isoformat(), fa["fecha_registro"].isoformat(sep=" "), q(fa["estado"])))
        f.write("COMMIT;\n")

    # averias.json (Mongo)
    with open(os.path.join(DATA_DIR, "averias.json"), "w", encoding="utf-8") as f:
        json.dump(averias, f, ensure_ascii=False, indent=2)

    # clima_diario.csv
    with open(os.path.join(DATA_DIR, "clima_diario.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["fecha", "id_zona", "temperatura_media", "humedad", "precipitacion_mm"])
        w.writeheader()
        w.writerows(clima)

    # tarifas_vigentes.csv
    with open(os.path.join(DATA_DIR, "tarifas_vigentes.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["id_tarifa", "codigo", "nombre_tarifa", "tipo", "precio_kwh", "cargo_fijo", "vigente_desde"])
        for t in tarifas:
            w.writerow([t["id_tarifa"], t["codigo"], t["nombre_tarifa"], t["tipo"],
                        t["precio_kwh"], t["cargo_fijo"], t["vigente_desde"].isoformat()])

    # medidores_catalogo.csv (para el productor de streaming)
    cli_idx = {c["id_cliente"]: c for c in clientes}
    with open(os.path.join(DATA_DIR, "medidores_catalogo.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["id_medidor", "id_cliente", "id_zona", "segmento"])
        for m in medidores:
            c = cli_idx[m["id_cliente"]]
            w.writerow([m["id_medidor"], m["id_cliente"], c["id_zona"], c["segmento"]])

    # Resumen
    print("Semilla usada:", C.SEED)
    print("Zonas:      ", len(zonas))
    print("Tarifas:    ", len(tarifas))
    print("Clientes:   ", len(clientes), "| atipicos:", len(atipicos))
    print("Medidores:  ", len(medidores))
    print("Facturas:   ", len(facturas))
    print("Averias:    ", len(averias))
    print("Clima filas:", len(clima))
    print("Archivos escritos en:", DATA_DIR)


if __name__ == "__main__":
    generar()
