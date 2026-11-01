"""
Construye el flujo de ingesta en Apache NiFi via su API REST (reproducible).
Convencion de rutas en la zona raw de MinIO:  <fuente>/<fecha>/<archivo>

Parte 1 (este script, incremental): fuente de ARCHIVO (CSV) -> raw/archivo/<fecha>/
Las fuentes relacional, Mongo y streaming se agregan sobre este mismo esqueleto.
"""
import time
import requests

BASE = "http://nifi:8080/nifi-api"
CLIENT = "setup-grupo10"
PG_NAME = "Ingesta Telecom"
S = requests.Session()
S.headers.update({"Content-Type": "application/json"})

# Credenciales/endpoint de MinIO (coinciden con el compose)
MINIO = {
    "endpoint": "http://minio:9000",
    "access": "minioadmin",
    "secret": "minioadmin123",
    "bucket": "raw",
    "region": "us-east-1",
}


def wait_nifi():
    for _ in range(60):
        try:
            r = S.get(BASE + "/flow/current-user", timeout=5)
            if r.ok:
                print("NiFi disponible.")
                return
        except Exception:
            pass
        print("esperando a NiFi...")
        time.sleep(3)
    raise SystemExit("NiFi no respondio a tiempo")


def root_pg():
    return S.get(BASE + "/flow/process-groups/root").json()["processGroupFlow"]["id"]


def proc_types():
    return S.get(BASE + "/flow/processor-types").json()["processorTypes"]


def find_type(types, suffix):
    cands = [t for t in types if t["type"].split(".")[-1] == suffix]
    if not cands:
        raise SystemExit("Tipo de procesador no encontrado: " + suffix)
    t = cands[0]
    return t["type"], t["bundle"]


def teardown(parent, name):
    groups = S.get(f"{BASE}/process-groups/{parent}/process-groups").json()["processGroups"]
    for pg in groups:
        if pg["component"]["name"] != name:
            continue
        pid = pg["id"]
        print("Eliminando PG previo:", pid)
        S.put(f"{BASE}/flow/process-groups/{pid}", json={"id": pid, "state": "STOPPED"})
        time.sleep(2)
        css = S.get(f"{BASE}/flow/process-groups/{pid}/controller-services").json()["controllerServices"]
        for cs in css:
            S.put(f"{BASE}/controller-services/{cs['id']}/run-status",
                  json={"revision": cs["revision"], "state": "DISABLED"})
        time.sleep(2)
        for attempt in range(5):
            cur = S.get(f"{BASE}/process-groups/{pid}").json()
            v = cur["revision"]["version"]
            r = S.delete(f"{BASE}/process-groups/{pid}?version={v}&clientId={CLIENT}")
            if r.ok:
                print("PG previo eliminado.")
                return
            print("reintentando borrado...", r.status_code)
            time.sleep(2)
        print("Advertencia: no se pudo borrar el PG previo:", r.text[:200])


def create_pg(parent, name, x, y):
    body = {"revision": {"version": 0, "clientId": CLIENT},
            "component": {"name": name, "position": {"x": x, "y": y}}}
    r = S.post(f"{BASE}/process-groups/{parent}/process-groups", json=body)
    r.raise_for_status()
    return r.json()["id"]


def create_proc(pg, suffix, types, name, x, y):
    ptype, bundle = find_type(types, suffix)
    body = {"revision": {"version": 0, "clientId": CLIENT},
            "component": {"type": ptype, "bundle": bundle, "name": name,
                          "position": {"x": x, "y": y}}}
    r = S.post(f"{BASE}/process-groups/{pg}/processors", json=body)
    r.raise_for_status()
    return r.json()["id"]


def configure_proc(pid, props=None, auto_term=None, scheduling=None):
    cur = S.get(f"{BASE}/processors/{pid}").json()
    desc = cur["component"]["config"]["descriptors"]
    # mapa displayName/name -> name real
    resolver = {}
    for name, d in desc.items():
        resolver[name] = name
        resolver[d.get("displayName", name)] = name
    config = {}
    if props:
        resolved = {}
        for k, v in props.items():
            if k in resolver:
                resolved[resolver[k]] = v
            else:
                print("   (!) propiedad no encontrada en", cur["component"]["name"], "->", k)
        config["properties"] = resolved
    if auto_term is not None:
        config["autoTerminatedRelationships"] = auto_term
    if scheduling:
        config["schedulingStrategy"] = scheduling[0]
        config["schedulingPeriod"] = scheduling[1]
    body = {"revision": cur["revision"],
            "component": {"id": pid, "config": config}}
    r = S.put(f"{BASE}/processors/{pid}", json=body)
    r.raise_for_status()


def connect(pg, src, dst, rels):
    body = {"revision": {"version": 0, "clientId": CLIENT},
            "component": {"source": {"id": src, "groupId": pg, "type": "PROCESSOR"},
                          "destination": {"id": dst, "groupId": pg, "type": "PROCESSOR"},
                          "selectedRelationships": rels}}
    r = S.post(f"{BASE}/process-groups/{pg}/connections", json=body)
    r.raise_for_status()


def start_proc(pid):
    cur = S.get(f"{BASE}/processors/{pid}").json()
    S.put(f"{BASE}/processors/{pid}/run-status",
          json={"revision": cur["revision"], "state": "RUNNING",
                "disconnectedNodeAcknowledged": False})


def main():
    wait_nifi()
    root = root_pg()
    types = proc_types()
    teardown(root, PG_NAME)
    pg = create_pg(root, PG_NAME, 300, 100)
    print("PG creado:", pg)

    # ---------------- Fuente ARCHIVO: ListFile -> FetchFile -> PutS3Object ----------------
    listf = create_proc(pg, "ListFile", types, "ListFile (CSV)", 100, 100)
    configure_proc(listf, props={
        "Input Directory": "/opt/nifi/datos/origen",
        "File Filter": "(clima_diario|tarifas_vigentes)\\.csv",
    }, scheduling=("TIMER_DRIVEN", "30 sec"))
    print("ListFile ok")

    fetch = create_proc(pg, "FetchFile", types, "FetchFile (CSV)", 100, 300)
    configure_proc(fetch, auto_term=["not.found", "permission.denied", "failure"])
    print("FetchFile ok")

    puts3 = create_proc(pg, "PutS3Object", types, "PutS3 raw/archivo", 100, 500)
    configure_proc(puts3, props={
        "Bucket": MINIO["bucket"],
        "Object Key": "archivo/${now():format('yyyy-MM-dd')}/${filename}",
        "Region": MINIO["region"],
        "Access Key ID": MINIO["access"],
        "Secret Access Key": MINIO["secret"],
        "Endpoint Override URL": MINIO["endpoint"],
        "Use Path Style Access": "true",
    }, auto_term=["success", "failure"])
    print("PutS3Object ok")

    connect(pg, listf, fetch, ["success"])
    connect(pg, fetch, puts3, ["success"])
    print("Conexiones creadas")

    for p in (listf, fetch, puts3):
        start_proc(p)
    print("Procesadores iniciados. Flujo ARCHIVO -> raw/archivo/ activo.")


if __name__ == "__main__":
    main()
