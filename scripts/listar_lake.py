"""Resumen del contenido del data lake (raw, curated, rejected), agrupado por fuente."""
import os
import sys
from collections import defaultdict
from minio import Minio

cli = Minio(
    os.environ.get("MINIO_ENDPOINT", "minio:9000"),
    access_key=os.environ["MINIO_ROOT_USER"],
    secret_key=os.environ["MINIO_ROOT_PASSWORD"],
    secure=False,
)
buckets = sys.argv[1:] or ["raw", "curated", "rejected"]
for b in buckets:
    print(f"=== {b} ===")
    if not cli.bucket_exists(b):
        print("  (no existe)")
        continue
    grupos = defaultdict(lambda: [0, 0])
    ejemplo = {}
    total = 0
    for o in cli.list_objects(b, recursive=True):
        seg = o.object_name.split("/")[0]
        grupos[seg][0] += 1
        grupos[seg][1] += o.size
        ejemplo.setdefault(seg, o.object_name)
        total += 1
    if total == 0:
        print("  (vacio)")
        continue
    for seg, (n, sz) in sorted(grupos.items()):
        print(f"  {seg}/ : {n} objetos, {sz:,} bytes  (ej: {ejemplo[seg]})")
