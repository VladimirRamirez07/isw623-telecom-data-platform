"""Borra todos los objetos de los buckets indicados (por defecto raw, curated, rejected)."""
import os
import sys
from minio import Minio
from minio.deleteobjects import DeleteObject

cli = Minio(
    os.environ.get("MINIO_ENDPOINT", "minio:9000"),
    access_key=os.environ["MINIO_ROOT_USER"],
    secret_key=os.environ["MINIO_ROOT_PASSWORD"],
    secure=False,
)
buckets = sys.argv[1:] or ["raw", "curated", "rejected"]
for b in buckets:
    if not cli.bucket_exists(b):
        print(f"{b}: (no existe)")
        continue
    objs = [DeleteObject(o.object_name) for o in cli.list_objects(b, recursive=True)]
    errores = list(cli.remove_objects(b, objs))
    print(f"{b}: borrados {len(objs)} objetos, errores {len(errores)}")
    for e in errores:
        print("  error:", e)
