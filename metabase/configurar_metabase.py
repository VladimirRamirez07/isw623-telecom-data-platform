"""
Configura Metabase por API (Grupo 10 - ISW-623), de forma reproducible:
  - setup del admin (o login si ya existe)
  - conexion a la base telecom_dw
  - 6 preguntas/graficos que responden las preguntas de decision
  - dashboard con 2 filtros (Zona y Anio) via field filters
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
        if d["name"] == "Dashboard Telecom - Grupo 10":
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


def main():
    esperar()
    sesion()
    dbid = obtener_db()
    zona_f, anio_f = campos(dbid)
    limpiar()

    tz = tag_zona(zona_f)
    ta = tag_anio(anio_f)

    cards = []
    # 1) Consumo por zona (barras) - zonas con perdidas
    cards.append(("za", crear_card(dbid, "G10 - Consumo kWh por zona",
        "SELECT dim_zona.nombre_zona AS zona, SUM(fact_facturacion.consumo_kwh) AS consumo_kwh "
        "FROM fact_facturacion JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_zona.nombre_zona ORDER BY consumo_kwh DESC",
        "bar", {"graph.dimensions": ["zona"], "graph.metrics": ["consumo_kwh"]},
        {"zona": tz, "anio": ta}), True))
    # 2) Averias por zona (barras) - zonas anomalas
    cards.append(("av", crear_card(dbid, "G10 - Averias por zona",
        "SELECT dim_zona.nombre_zona AS zona, SUM(fact_facturacion.num_averias) AS averias "
        "FROM fact_facturacion JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_zona.nombre_zona ORDER BY averias DESC",
        "bar", {"graph.dimensions": ["zona"], "graph.metrics": ["averias"]},
        {"zona": tz, "anio": ta}), True))
    # 3) Picos de demanda por hora (linea)
    cards.append(("pk", crear_card(dbid, "G10 - Picos de demanda por hora",
        "SELECT fact_lecturas_hora.hora AS hora, MAX(fact_lecturas_hora.potencia_maxima) AS demanda_maxima_kw "
        "FROM fact_lecturas_hora JOIN dim_zona ON dim_zona.sk_zona=fact_lecturas_hora.sk_zona "
        "WHERE 1=1 [[ AND {{zona}} ]] "
        "GROUP BY fact_lecturas_hora.hora ORDER BY fact_lecturas_hora.hora",
        "line", {"graph.dimensions": ["hora"], "graph.metrics": ["demanda_maxima_kw"]},
        {"zona": tz}), "zona"))
    # 4) Top 10 clientes por consumo (tabla) - consumo atipico
    cards.append(("tc", crear_card(dbid, "G10 - Top 10 clientes por consumo",
        "SELECT dim_cliente.id_cliente, dim_cliente.segmento, dim_zona.nombre_zona AS zona, "
        "ROUND(SUM(fact_facturacion.consumo_kwh)) AS consumo_kwh "
        "FROM fact_facturacion JOIN dim_cliente ON dim_cliente.sk_cliente=fact_facturacion.sk_cliente "
        "JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_cliente.id_cliente, dim_cliente.segmento, dim_zona.nombre_zona "
        "ORDER BY consumo_kwh DESC LIMIT 10",
        "table", {}, {"zona": tz, "anio": ta}), True))
    # 5) Tendencia de consumo mensual (linea)
    cards.append(("td", crear_card(dbid, "G10 - Tendencia de consumo mensual",
        "SELECT dim_tiempo.periodo AS periodo, SUM(fact_facturacion.consumo_kwh) AS consumo_kwh "
        "FROM fact_facturacion JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_tiempo.periodo ORDER BY dim_tiempo.periodo",
        "line", {"graph.dimensions": ["periodo"], "graph.metrics": ["consumo_kwh"]},
        {"zona": tz, "anio": ta}), True))
    # 6) Monto facturado por segmento (pie)
    cards.append(("mo", crear_card(dbid, "G10 - Monto facturado por segmento",
        "SELECT dim_cliente.segmento AS segmento, ROUND(SUM(fact_facturacion.monto_facturado)) AS monto "
        "FROM fact_facturacion JOIN dim_cliente ON dim_cliente.sk_cliente=fact_facturacion.sk_cliente "
        "JOIN dim_zona ON dim_zona.sk_zona=fact_facturacion.sk_zona "
        "JOIN dim_tiempo ON dim_tiempo.sk_tiempo=fact_facturacion.sk_tiempo "
        "WHERE 1=1 [[ AND {{zona}} ]] [[ AND {{anio}} ]] "
        "GROUP BY dim_cliente.segmento ORDER BY monto DESC",
        "pie", {"pie.dimension": "segmento", "pie.metric": "monto"},
        {"zona": tz, "anio": ta}), True))
    print("Cards creadas:", [c[1] for c in cards])

    # Dashboard
    r = S.post(f"{BASE}/api/dashboard", json={"name": "Dashboard Telecom - Grupo 10",
               "description": "Decisiones: picos de demanda, zonas con perdidas, consumo atipico"})
    r.raise_for_status()
    dash = r.json()["id"]

    params = [
        {"id": "p_zona", "name": "Zona", "slug": "zona", "type": "string/=", "sectionId": "string"},
        {"id": "p_anio", "name": "Anio", "slug": "anio", "type": "number/=", "sectionId": "number"},
    ]
    posiciones = [(0, 0), (0, 12), (6, 0), (6, 12), (12, 0), (12, 12)]
    dashcards = []
    for i, (k, cid, filtro) in enumerate(cards):
        row, col = posiciones[i]
        pm = [{"parameter_id": "p_zona", "card_id": cid, "target": ["dimension", ["template-tag", "zona"]]}]
        if filtro is True:
            pm.append({"parameter_id": "p_anio", "card_id": cid, "target": ["dimension", ["template-tag", "anio"]]})
        dashcards.append({"id": -(i + 1), "card_id": cid, "row": row, "col": col,
                          "size_x": 12, "size_y": 6, "parameter_mappings": pm})

    r = S.put(f"{BASE}/api/dashboard/{dash}", json={"parameters": params, "dashcards": dashcards})
    r.raise_for_status()
    print("Dashboard creado (id=%s) con %d graficos y 2 filtros." % (dash, len(dashcards)))
    print("URL: http://localhost:3000/dashboard/%s" % dash)


if __name__ == "__main__":
    main()
