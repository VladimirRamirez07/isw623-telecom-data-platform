"""Diagnostico del flujo NiFi: estado y validacion de cada procesador + bulletins."""
import requests

BASE = "http://nifi:8080/nifi-api"
S = requests.Session()

root = S.get(BASE + "/flow/process-groups/root").json()["processGroupFlow"]["id"]
pgs = S.get(f"{BASE}/process-groups/{root}/process-groups").json()["processGroups"]
match = [p for p in pgs if p["component"]["name"] == "Ingesta Telecom"]
if not match:
    raise SystemExit("No existe el PG 'Ingesta Telecom'")
pg = match[0]["id"]

flow = S.get(f"{BASE}/flow/process-groups/{pg}").json()["processGroupFlow"]["flow"]
print("=== PROCESADORES ===")
for p in flow["processors"]:
    c = p["component"]
    status = p.get("status", {})
    run = status.get("runStatus") or status.get("aggregateSnapshot", {}).get("runStatus")
    vs = c.get("validationStatus")
    errs = c.get("validationErrors") or []
    linea = f"{c['name']:30} estado={run:10} valid={vs}"
    if errs:
        linea += "  ERRORES: " + " | ".join(errs)
    print(linea)

print("\n=== BULLETINS (ultimos) ===")
bb = S.get(BASE + "/flow/bulletin-board").json()["bulletinBoard"]["bulletins"]
if not bb:
    print("(sin bulletins)")
for x in bb[-25:]:
    bl = x["bulletin"]
    print(f"[{bl.get('level')}] {bl.get('sourceName')}: {bl.get('message','')[:180]}")
