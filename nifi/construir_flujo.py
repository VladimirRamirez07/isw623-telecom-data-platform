"""
Construye el flujo de ingesta en Apache NiFi via su API REST (reproducible).
Convencion de rutas en la zona raw de MinIO:  <fuente>/<fecha>/<archivo>

Fuentes:
  - archivo    : ListFile -> FetchFile -> PutS3 (raw/archivo/)
  - relacional : QueryDatabaseTableRecord (incremental) x5 tablas -> PutS3 (raw/postgres/)
  - mongo      : GetMongo -> PutS3 (raw/mongo/)
  - streaming  : ConsumeKafka_2_6 -> MergeContent (micro-lotes) -> PutS3 (raw/streaming/)
"""
import time
import requests

BASE = "http://nifi:8080/nifi-api"
CLIENT = "setup-grupo10"
PG_NAME = "Ingesta Telecom"
S = requests.Session()
S.headers.update({"Content-Type": "application/json"})

MINIO = {
    "endpoint": "http://minio:9000",
    "access": "minioadmin",
    "secret": "minioadmin123",
    "bucket": "raw",
    "region": "us-east-1",
}


def puts3_props(prefijo, nombre):
    return {
        "Bucket": MINIO["bucket"],
        "Object Key": "%s/${now():format('yyyy-MM-dd')}/%s" % (prefijo, nombre),
        "Region": MINIO["region"],
        "Access Key ID": MINIO["access"],
        "Secret Access Key": MINIO["secret"],
        "Endpoint Override URL": MINIO["endpoint"],
        "Use Path Style Access": "true",
    }


def wait_nifi():
    for _ in range(60):
        try:
            if S.get(BASE + "/flow/current-user", timeout=5).ok:
                print("NiFi disponible.")
                return
        except Exception:
            pass
        print("esperando a NiFi...")
        time.sleep(3)
    raise SystemExit("NiFi no respondio a tiempo")


def root_pg():
    return S.get(BASE + "/flow/process-groups/root").json()["processGroupFlow"]["id"]


def list_types(endpoint, key):
    return S.get(BASE + endpoint).json()[key]


def find_type(types, suffix):
    cands = [t for t in types if t["type"].split(".")[-1] == suffix]
    if not cands:
        raise SystemExit("Tipo no encontrado: " + suffix)
    return cands[0]["type"], cands[0]["bundle"]


def _empty_connections(pid):
    r = S.post(f"{BASE}/process-groups/{pid}/empty-all-connections-requests")
    if not r.ok:
        return
    req = r.json()["dropRequest"]["id"]
    for _ in range(30):
        dr = S.get(f"{BASE}/process-groups/{pid}/empty-all-connections-requests/{req}").json()["dropRequest"]
        if dr.get("finished"):
            break
        time.sleep(1)


def teardown(parent, name):
    groups = S.get(f"{BASE}/process-groups/{parent}/process-groups").json()["processGroups"]
    objetivo = [pg for pg in groups if pg["component"]["name"] == name]
    for pg in objetivo:
        pid = pg["id"]
        print("Eliminando PG previo:", pid)
        S.put(f"{BASE}/flow/process-groups/{pid}", json={"id": pid, "state": "STOPPED"})
        time.sleep(2)
        css = S.get(f"{BASE}/flow/process-groups/{pid}/controller-services").json()["controllerServices"]
        for cs in css:
            S.put(f"{BASE}/controller-services/{cs['id']}/run-status",
                  json={"revision": cs["revision"], "state": "DISABLED"})
        time.sleep(2)
        _empty_connections(pid)
        ok = False
        for _ in range(6):
            cur = S.get(f"{BASE}/process-groups/{pid}").json()
            r = S.delete(f"{BASE}/process-groups/{pid}?version={cur['revision']['version']}&clientId={CLIENT}")
            if r.ok:
                ok = True
                break
            time.sleep(2)
        print("  " + ("borrado" if ok else "NO se pudo borrar: " + r.text[:120]))


def create_pg(parent, name):
    body = {"revision": {"version": 0, "clientId": CLIENT},
            "component": {"name": name, "position": {"x": 200, "y": 80}}}
    r = S.post(f"{BASE}/process-groups/{parent}/process-groups", json=body)
    r.raise_for_status()
    return r.json()["id"]


def create_proc(pg, suffix, ptypes, name, x, y):
    ptype, bundle = find_type(ptypes, suffix)
    body = {"revision": {"version": 0, "clientId": CLIENT},
            "component": {"type": ptype, "bundle": bundle, "name": name, "position": {"x": x, "y": y}}}
    r = S.post(f"{BASE}/process-groups/{pg}/processors", json=body)
    r.raise_for_status()
    return r.json()["id"]


def _resolver(descriptors):
    res = {}
    for name, d in descriptors.items():
        res[name] = name
        res[d.get("displayName", name)] = name
    return res


def configure_proc(pid, props=None, auto_term=None, scheduling=None):
    cur = S.get(f"{BASE}/processors/{pid}").json()
    res = _resolver(cur["component"]["config"]["descriptors"])
    config = {}
    if props:
        rp = {}
        for k, v in props.items():
            if k in res:
                rp[res[k]] = v
            else:
                print("   (!) prop no encontrada en", cur["component"]["name"], "->", k)
        config["properties"] = rp
    if auto_term is not None:
        config["autoTerminatedRelationships"] = auto_term
    if scheduling:
        config["schedulingStrategy"] = scheduling[0]
        config["schedulingPeriod"] = scheduling[1]
    S.put(f"{BASE}/processors/{pid}",
          json={"revision": cur["revision"], "component": {"id": pid, "config": config}}).raise_for_status()


def create_cs(pg, suffix, cstypes, name):
    ctype, bundle = find_type(cstypes, suffix)
    body = {"revision": {"version": 0, "clientId": CLIENT},
            "component": {"type": ctype, "bundle": bundle, "name": name}}
    r = S.post(f"{BASE}/process-groups/{pg}/controller-services", json=body)
    r.raise_for_status()
    return r.json()["id"]


def configure_cs(cid, props):
    cur = S.get(f"{BASE}/controller-services/{cid}").json()
    res = _resolver(cur["component"]["descriptors"])
    rp = {}
    for k, v in props.items():
        if k in res:
            rp[res[k]] = v
        else:
            print("   (!) prop CS no encontrada ->", k)
    S.put(f"{BASE}/controller-services/{cid}",
          json={"revision": cur["revision"], "component": {"id": cid, "properties": rp}}).raise_for_status()


def enable_cs(cid):
    cur = S.get(f"{BASE}/controller-services/{cid}").json()
    S.put(f"{BASE}/controller-services/{cid}/run-status",
          json={"revision": cur["revision"], "state": "ENABLED"})


def wait_cs_enabled(cid):
    for _ in range(40):
        st = S.get(f"{BASE}/controller-services/{cid}").json()["component"]["state"]
        if st == "ENABLED":
            return
        time.sleep(1)
    print("   (!) CS no llego a ENABLED:", cid, st)


def connect(pg, src, dst, rels):
    body = {"revision": {"version": 0, "clientId": CLIENT},
            "component": {"source": {"id": src, "groupId": pg, "type": "PROCESSOR"},
                          "destination": {"id": dst, "groupId": pg, "type": "PROCESSOR"},
                          "selectedRelationships": rels}}
    S.post(f"{BASE}/process-groups/{pg}/connections", json=body).raise_for_status()


def start_proc(pid):
    cur = S.get(f"{BASE}/processors/{pid}").json()
    S.put(f"{BASE}/processors/{pid}/run-status",
          json={"revision": cur["revision"], "state": "RUNNING", "disconnectedNodeAcknowledged": False})


def main():
    wait_nifi()
    root = root_pg()
    ptypes = list_types("/flow/processor-types", "processorTypes")
    cstypes = list_types("/flow/controller-service-types", "controllerServiceTypes")
    teardown(root, PG_NAME)
    pg = create_pg(root, PG_NAME)
    print("PG creado:", pg)

    # ---------- Controller services ----------
    dbcp = create_cs(pg, "DBCPConnectionPool", cstypes, "Postgres DBCP")
    configure_cs(dbcp, {
        "Database Connection URL": "jdbc:postgresql://postgres:5432/telecom_origen",
        "Database Driver Class Name": "org.postgresql.Driver",
        "Database Driver Location(s)": "/opt/nifi/drivers/postgresql-42.7.4.jar",
        "Database User": "telecom",
        "Password": "telecom123",
    })
    jsonw = create_cs(pg, "JsonRecordSetWriter", cstypes, "JSON Writer")
    mongocs = create_cs(pg, "MongoDBControllerService", cstypes, "Mongo Client")
    configure_cs(mongocs, {"Mongo URI": "mongodb://admin:admin123@mongo:27017/?authSource=admin"})
    for cid in (dbcp, jsonw, mongocs):
        enable_cs(cid)
    for cid in (dbcp, jsonw, mongocs):
        wait_cs_enabled(cid)
    print("Controller services habilitados.")

    procesadores = []

    # ---------- ARCHIVO ----------
    listf = create_proc(pg, "ListFile", ptypes, "ListFile CSV", 0, 0)
    configure_proc(listf, props={"Input Directory": "/opt/nifi/datos/origen",
                                 "File Filter": "(clima_diario|tarifas_vigentes)\\.csv"},
                   scheduling=("TIMER_DRIVEN", "30 sec"))
    fetch = create_proc(pg, "FetchFile", ptypes, "FetchFile CSV", 0, 200)
    configure_proc(fetch, auto_term=["not.found", "permission.denied", "failure"])
    s3arch = create_proc(pg, "PutS3Object", ptypes, "PutS3 raw/archivo", 0, 400)
    configure_proc(s3arch, props=puts3_props("archivo", "${filename}"), auto_term=["success", "failure"])
    connect(pg, listf, fetch, ["success"])
    connect(pg, fetch, s3arch, ["success"])
    procesadores += [listf, fetch, s3arch]
    print("Fuente archivo lista.")

    # ---------- RELACIONAL (incremental) ----------
    s3pg = create_proc(pg, "PutS3Object", ptypes, "PutS3 raw/postgres", 650, 300)
    configure_proc(s3pg, props=puts3_props("postgres", "${tablename}_${now():format('HHmmss')}.json"),
                   auto_term=["success", "failure"])
    tablas = {"factura": "fecha_registro", "cliente": "id_cliente", "zona": "id_zona",
              "tarifa": "id_tarifa", "medidor": "id_medidor"}
    y = 0
    for tabla, maxcol in tablas.items():
        q = create_proc(pg, "QueryDatabaseTableRecord", ptypes, "QDT " + tabla, 400, y)
        configure_proc(q, props={
            "Database Connection Pooling Service": dbcp,
            "Record Writer": jsonw,
            "Table Name": tabla,
            "Maximum-value Columns": maxcol,
        }, scheduling=("TIMER_DRIVEN", "60 sec"))
        connect(pg, q, s3pg, ["success"])
        procesadores.append(q)
        y += 130
    procesadores.append(s3pg)
    print("Fuente relacional (incremental) lista.")

    # ---------- MONGO ----------
    getm = create_proc(pg, "GetMongo", ptypes, "GetMongo averias", 950, 0)
    configure_proc(getm, props={
        "Client Service": mongocs,
        "Mongo Database Name": "telecom",
        "Mongo Collection Name": "averias",
        "Results Per FlowFile": "100000",
    }, auto_term=["failure", "original"], scheduling=("TIMER_DRIVEN", "3600 sec"))
    s3mongo = create_proc(pg, "PutS3Object", ptypes, "PutS3 raw/mongo", 950, 300)
    configure_proc(s3mongo, props=puts3_props("mongo", "averias_${uuid}.json"),
                   auto_term=["success", "failure"])
    connect(pg, getm, s3mongo, ["success"])
    procesadores += [getm, s3mongo]
    print("Fuente mongo lista.")

    # ---------- STREAMING ----------
    consume = create_proc(pg, "ConsumeKafka_2_6", ptypes, "ConsumeKafka lecturas", 1300, 0)
    configure_proc(consume, props={
        "Kafka Brokers": "kafka:9092",
        "Topic Name(s)": "lecturas-medidores",
        "Group ID": "nifi-ingesta",
        "Offset Reset": "earliest",
    })
    merge = create_proc(pg, "MergeContent", ptypes, "MergeContent micro-lotes", 1300, 230)
    configure_proc(merge, props={
        "Minimum Number of Entries": "200",
        "Maximum Number of Entries": "1000",
        "Max Bin Age": "120 sec",
        "Delimiter Strategy": "Text",
        "Demarcator": "\n",
    }, auto_term=["original", "failure"])
    s3str = create_proc(pg, "PutS3Object", ptypes, "PutS3 raw/streaming", 1300, 480)
    configure_proc(s3str, props=puts3_props("streaming", "lecturas_${now():format('HHmmssSSS')}.json"),
                   auto_term=["success", "failure"])
    connect(pg, consume, merge, ["success"])
    connect(pg, merge, s3str, ["merged"])
    procesadores += [consume, merge, s3str]
    print("Fuente streaming lista.")

    # ---------- Iniciar ----------
    for p in procesadores:
        start_proc(p)
    print("Todos los procesadores iniciados. Flujo de ingesta completo activo.")


if __name__ == "__main__":
    main()
