"""
Configura Metabase por API (Grupo 10 - ISW-623), de forma reproducible:
  - setup del admin (o login si ya existe)
  - conexion a la base telecom_dw
  - 17 preguntas/graficos repartidos en 3 dashboards:
      1) Decisiones (picos de demanda, zonas con perdidas, consumo atipico)
      2) Operaciones y Demanda (telemetria de la red)
      3) Clientes y Facturacion (analisis comercial)
  - cada dashboard con filtros de Zona y Anio (field filters) donde aplica
"""
import os
import time
import uuid
import requests

BASE = os.environ.get("MB_URL", "http://metabase:3000")
ADMIN_EMAIL = os.environ.get("MB_ADMIN_EMAIL", "admin@telecom.cr")
ADMIN_PASS = os.environ.get("MB_ADMIN_PASSWORD", "GrupoDiez2026!")

PG = {
    "host": "postgres", "port": 5432, "dbname": "telecom_dw",
    "user": os.environ.get("PGUSER", "telecom"),
    "password": os.environ.get("PGPASSWORD", "telecom123"),
}
S = requests.Session()

NOMBRES_DASH = [
    "Dashboard Telecom - Grupo 10",
    "Dashboard Operaciones y Demanda - Grupo 10",
    "Dashboard Clientes y Facturacion - Grupo 10",
]


def esperar():
    for _ in range(60):
        try:
            if S.get(f"{BASE}/api/health", timeout=5).json().get("status") == "ok":
                return
        except Exception:
            pass
        time.sleep(3)
    raise SystemExit("Metabase no respondio")


def sesion():
    props = S.get(f"{BASE}/api/session/properties").json()
    token = props.get("setup-token")
    if token:
        print("Haciendo setup inicial de Metabase...")
        r = S.post(f"{BASE}/api/setup", json={
            "token": token,
            "user": {"first_name": "Axel", "last_name": "Ramirez",
                     "email": ADMIN_EMAIL, "password": ADMIN_PASS, "site_name": "Telecom Grupo 10"},
            "prefs": {"site_name": "Telecom Grupo 10", "allow_tracking": False},
        })
        r.raise_for_status()
        sid = r.json()["id"]
    else:
        print("Metabase ya configurado, iniciando sesion...")
        r = S.post(f"{BASE}/api/session", json={"username": ADMIN_EMAIL, "password": ADMIN_PASS})
        r.raise_for_status()
        sid = r.json()["id"]
    S.headers.update({"X-Metabase-Session": sid})


def obtener_db():
    dbs = S.get(f"{BASE}/api/database").json()
    lista = dbs["data"] if isinstance(dbs, dict) else dbs
    for d in lista:
        if d["name"] == "Telecom DW":
            print("Base Telecom DW ya existe (id=%s)" % d["id"])
            return d["id"]
    r = S.post(f"{BASE}/api/database", json={
        "name": "Telecom DW", "engine": "postgres",
        "details": {"host": PG["host"], "port": PG["port"], "dbname": PG["dbname"],
                    "user": PG["user"], "password": PG["password"], "ssl": False},
    })
    r.raise_for_status()
    dbid = r.json()["id"]
    print("Base Telecom DW creada (id=%s)" % dbid)
    return dbid


def campos(dbid):
    S.post(f"{BASE}/api/database/{dbid}/sync_schema")
    objetivo = {("dim_zona", "nombre_zona"): None, ("dim_tiempo", "anio"): None}
    for _ in range(40):
        meta = S.get(f"{BASE}/api/database/{dbid}/metadata").json()
        for t in meta.get("tables", []):
            for fld in t.get("fields", []):
                key = (t["name"], fld["name"])
                if key in objetivo:
                    objetivo[key] = fld["id"]
        if all(objetivo.values()):
            break
        time.sleep(2)
    if not all(objetivo.values()):
        raise SystemExit("No se encontraron los campos para los filtros: " + str(objetivo))
    print("Campos de filtro: zona=%s anio=%s" % (objetivo[("dim_zona", "nombre_zona")], objetivo[("dim_tiempo", "anio")]))
    return objetivo[("dim_zona", "nombre_zona")], objetivo[("dim_tiempo", "anio")]


def limpiar():
    for c in S.get(f"{BASE}/api/card").json():
        if c["name"].startswith("G10 -"):
            S.delete(f"{BASE}/api/card/{c['id']}")
    for d in S.get(f"{BASE}/api/dashboard").json():
        if d["name"] in NOMBRES_DASH:
            S.delete(f"{BASE}/api/dashboard/{d['id']}")


def tag_zona(fid):
    return {"id": str(uuid.uuid4()), "name": "zona", "display-name": "Zona",
            "type": "dimension", "dimension": ["field", fid, None], "widget-type": "string/="}


def tag_anio(fid):
    return {"id": str(uuid.uuid4()), "name": "anio", "display-name": "Anio",
            "type": "dimension", "dimension": ["field", fid, None], "widget-type": "number/="}


def crear_card(dbid, nombre, sql, display, viz, tags):
    body = {"name": nombre, "display": display, "visualization_settings": viz,
            "dataset_query": {"type": "native", "database": dbid,
                              "native": {"query": sql, "template-tags": tags}}}
    r = S.post(f"{BASE}/api/card", json=body)
    r.raise_for_status()
    return r.json()["id"]


def construir_dashboard(nombre, descripcion, cards):
    """cards: lista de tuplas (card_id, filtro) donde filtro es True (zona+anio),
    'zona' (solo zona) o None (sin filtro). Coloca 2 graficos por fila."""
    r = S.post(f"{BASE}/api/dashboard", json={"name": nombre, "description": descripcion})
    r.raise_for_status()
    dash = r.json()["id"]
    params = [
        {"id": "p_zona", "name": "Zona", "slug": "zona", "type": "string/=", "sectionId": "string"},
        {"id": "p_anio", "name": "Anio", "slug": "anio", "type": "number/=", "sectionId": "number"},
    ]
    dashcards = []
    for i, (cid, filtro) in enumerate(cards):
        row, col = (i // 2) * 6, (i % 2) * 12
        pm = []
        if filtro in (True, "zona"):
            pm.append({"parameter_id": "p_zona", "card_id": cid, "target": ["dimension", ["template-tag", "zona"]]})
        if filtro is True:
            pm.append({"parameter_id": "p_anio", "card_id": cid, "target": ["dimension", ["template-tag", "anio"]]})
        dashcards.append({"id": -(i + 1), "card_id": cid, "row": row, "col": col,
                          "size_x": 12, "size_y": 6, "parameter_mappings": pm})
    r = S.put(f"{BASE}/api/dashboard/{dash}", json={"parameters": params, "dashcards": dashcards})
    r.raise_for_status()
    print("Dashboard '%s' creado (id=%s) con %d graficos." % (nombre, dash, len(dashcards)))
    print("URL: http://localhost:3000/dashboard/%s" % dash)
    return dash


def main():
    esperar()
    sesion()
    dbid = obtener_db()
    zona_f, anio_f = campos(dbid)
    limpiar()

    tz = tag_zona(zona_f)
    ta = tag_anio(anio_f)

    # ===================== Dashboard 1: Decisiones =====================
    d1 = []
    d1.append((crear_card(dbid, "G10 - Consumo kWh por zona",
        "SELECT dim_zona.nombre_zona AS zona, SUM(fact_facturacion.consumo_kwh) AS consumo_kwh "
        "FROM fact_facturacion JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_zona.nombre_zona ORDER BY consumo_kwh DESC",
        "bar", {"graph.dimensions": ["zona"], "graph.metrics": ["consumo_kwh"]},
        {"zona": tz, "anio": ta}), True))
    d1.append((crear_card(dbid, "G10 - Averias por zona",
        "SELECT dim_zona.nombre_zona AS zona, SUM(fact_facturacion.num_averias) AS averias "
        "FROM fact_facturacion JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_zona.nombre_zona ORDER BY averias DESC",
        "bar", {"graph.dimensions": ["zona"], "graph.metrics": ["averias"]},
        {"zona": tz, "anio": ta}), True))
    d1.append((crear_card(dbid, "G10 - Picos de demanda por hora",
        "SELECT fact_lecturas_hora.hora AS hora, MAX(fact_lecturas_hora.potencia_maxima) AS demanda_maxima_kw "
        "FROM fact_lecturas_hora JOIN dim_zona ON dim_zona.sk_zona=fact_lecturas_hora.sk_zona "
        "WHERE 1=1 [[ AND {{zona}} ]] "
        "GROUP BY fact_lecturas_hora.hora ORDER BY fact_lecturas_hora.hora",
        "line", {"graph.dimensions": ["hora"], "graph.metrics": ["demanda_maxima_kw"]},
        {"zona": tz}), "zona"))
    d1.append((crear_card(dbid, "G10 - Top 10 clientes por consumo",
        "SELECT dim_cliente.id_cliente, dim_cliente.segmento, dim_zona.nombre_zona AS zona, "
        "ROUND(SUM(fact_facturacion.consumo_kwh)) AS consumo_kwh "
        "FROM fact_facturacion JOIN dim_cliente ON dim_cliente.sk_cliente=fact_facturacion.sk_cliente "
        "JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_cliente.id_cliente, dim_cliente.segmento, dim_zona.nombre_zona "
        "ORDER BY consumo_kwh DESC LIMIT 10",
        "table", {}, {"zona": tz, "anio": ta}), True))
    d1.append((crear_card(dbid, "G10 - Tendencia de consumo mensual",
        "SELECT dim_tiempo.periodo AS periodo, SUM(fact_facturacion.consumo_kwh) AS consumo_kwh "
        "FROM fact_facturacion JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_tiempo.periodo ORDER BY dim_tiempo.periodo",
        "line", {"graph.dimensions": ["periodo"], "graph.metrics": ["consumo_kwh"]},
        {"zona": tz, "anio": ta}), True))
    d1.append((crear_card(dbid, "G10 - Monto facturado por segmento",
        "SELECT dim_cliente.segmento AS segmento, ROUND(SUM(fact_facturacion.monto_facturado)) AS monto "
        "FROM fact_facturacion JOIN dim_cliente ON dim_cliente.sk_cliente=fact_facturacion.sk_cliente "
        "JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_cliente.segmento ORDER BY monto DESC",
        "pie", {"pie.dimension": "segmento", "pie.metric": "monto"},
        {"zona": tz, "anio": ta}), True))
    construir_dashboard("Dashboard Telecom - Grupo 10",
                        "Decisiones: picos de demanda, zonas con perdidas, consumo atipico", d1)

    # ============ Dashboard 2: Operaciones y Demanda ============
    d2 = []
    d2.append((crear_card(dbid, "G10 - Demanda maxima por zona",
        "SELECT dim_zona.nombre_zona AS zona, ROUND(MAX(fact_facturacion.demanda_maxima_kw), 2) AS demanda_maxima_kw "
        "FROM fact_facturacion JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_zona.nombre_zona ORDER BY demanda_maxima_kw DESC",
        "bar", {"graph.dimensions": ["zona"], "graph.metrics": ["demanda_maxima_kw"]},
        {"zona": tz, "anio": ta}), True))
    d2.append((crear_card(dbid, "G10 - Averias por mes",
        "SELECT dim_tiempo.periodo AS periodo, SUM(fact_facturacion.num_averias) AS averias "
        "FROM fact_facturacion JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_tiempo.periodo ORDER BY dim_tiempo.periodo",
        "line", {"graph.dimensions": ["periodo"], "graph.metrics": ["averias"]},
        {"zona": tz, "anio": ta}), True))
    d2.append((crear_card(dbid, "G10 - kWh total por zona (lecturas)",
        "SELECT dim_zona.nombre_zona AS zona, ROUND(SUM(fact_lecturas_hora.kwh_total), 2) AS kwh_total "
        "FROM fact_lecturas_hora JOIN dim_zona ON dim_zona.sk_zona=fact_lecturas_hora.sk_zona "
        "WHERE 1=1 [[ AND {{zona}} ]] "
        "GROUP BY dim_zona.nombre_zona ORDER BY kwh_total DESC",
        "bar", {"graph.dimensions": ["zona"], "graph.metrics": ["kwh_total"]},
        {"zona": tz}), "zona"))
    d2.append((crear_card(dbid, "G10 - Lecturas anomalas por zona",
        "SELECT dim_zona.nombre_zona AS zona, SUM(fact_lecturas_hora.lecturas_anomalas) AS lecturas_anomalas "
        "FROM fact_lecturas_hora JOIN dim_zona ON dim_zona.sk_zona=fact_lecturas_hora.sk_zona "
        "WHERE 1=1 [[ AND {{zona}} ]] "
        "GROUP BY dim_zona.nombre_zona ORDER BY lecturas_anomalas DESC",
        "bar", {"graph.dimensions": ["zona"], "graph.metrics": ["lecturas_anomalas"]},
        {"zona": tz}), "zona"))
    d2.append((crear_card(dbid, "G10 - Potencia promedio y maxima por hora",
        "SELECT fact_lecturas_hora.hora AS hora, "
        "ROUND(AVG(fact_lecturas_hora.potencia_promedio), 2) AS potencia_promedio, "
        "ROUND(MAX(fact_lecturas_hora.potencia_maxima), 2) AS potencia_maxima "
        "FROM fact_lecturas_hora JOIN dim_zona ON dim_zona.sk_zona=fact_lecturas_hora.sk_zona "
        "WHERE 1=1 [[ AND {{zona}} ]] "
        "GROUP BY fact_lecturas_hora.hora ORDER BY fact_lecturas_hora.hora",
        "line", {"graph.dimensions": ["hora"], "graph.metrics": ["potencia_promedio", "potencia_maxima"]},
        {"zona": tz}), "zona"))
    construir_dashboard("Dashboard Operaciones y Demanda - Grupo 10",
                        "Telemetria de la red: demanda, lecturas por hora y calidad de medicion", d2)

    # ============ Dashboard 3: Clientes y Facturacion ============
    d3 = []
    d3.append((crear_card(dbid, "G10 - Monto facturado por zona",
        "SELECT dim_zona.nombre_zona AS zona, ROUND(SUM(fact_facturacion.monto_facturado)) AS monto "
        "FROM fact_facturacion JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_zona.nombre_zona ORDER BY monto DESC",
        "bar", {"graph.dimensions": ["zona"], "graph.metrics": ["monto"]},
        {"zona": tz, "anio": ta}), True))
    d3.append((crear_card(dbid, "G10 - Consumo promedio por segmento",
        "SELECT dim_cliente.segmento AS segmento, ROUND(AVG(fact_facturacion.consumo_kwh), 2) AS consumo_promedio_kwh "
        "FROM fact_facturacion JOIN dim_cliente ON dim_cliente.sk_cliente=fact_facturacion.sk_cliente "
        "JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_cliente.segmento ORDER BY consumo_promedio_kwh DESC",
        "bar", {"graph.dimensions": ["segmento"], "graph.metrics": ["consumo_promedio_kwh"]},
        {"zona": tz, "anio": ta}), True))
    d3.append((crear_card(dbid, "G10 - Monto facturado por tarifa",
        "SELECT dim_tarifa.nombre_tarifa AS tarifa, ROUND(SUM(fact_facturacion.monto_facturado)) AS monto "
        "FROM fact_facturacion JOIN dim_tarifa ON dim_tarifa.sk_tarifa=fact_facturacion.sk_tarifa "
        "JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_tarifa.nombre_tarifa ORDER BY monto DESC",
        "bar", {"graph.dimensions": ["tarifa"], "graph.metrics": ["monto"]},
        {"zona": tz, "anio": ta}), True))
    d3.append((crear_card(dbid, "G10 - Clientes por segmento",
        "SELECT dim_cliente.segmento AS segmento, COUNT(*) AS clientes "
        "FROM dim_cliente JOIN dim_zona ON dim_zona.id_zona=dim_cliente.id_zona "
        "WHERE 1=1 [[ AND {{zona}} ]] "
        "GROUP BY dim_cliente.segmento ORDER BY clientes DESC",
        "pie", {"pie.dimension": "segmento", "pie.metric": "clientes"},
        {"zona": tz}), "zona"))
    d3.append((crear_card(dbid, "G10 - Ingreso mensual",
        "SELECT dim_tiempo.periodo AS periodo, ROUND(SUM(fact_facturacion.monto_facturado)) AS monto "
        "FROM fact_facturacion JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_tiempo.periodo ORDER BY dim_tiempo.periodo",
        "line", {"graph.dimensions": ["periodo"], "graph.metrics": ["monto"]},
        {"zona": tz, "anio": ta}), True))
    d3.append((crear_card(dbid, "G10 - Precio por kWh de cada tarifa",
        "SELECT dim_tarifa.nombre_tarifa AS tarifa, dim_tarifa.precio_kwh AS precio_kwh "
        "FROM dim_tarifa ORDER BY dim_tarifa.precio_kwh DESC",
        "bar", {"graph.dimensions": ["tarifa"], "graph.metrics": ["precio_kwh"]},
        {}), None))
    construir_dashboard("Dashboard Clientes y Facturacion - Grupo 10",
                        "Analisis comercial: facturacion por zona, tarifa y segmento", d3)

    print("Listo: 3 dashboards (17 graficos) configurados.")


if __name__ == "__main__":
    main()
