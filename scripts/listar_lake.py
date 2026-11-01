"""Lista el contenido de los buckets del data lake (raw, curated, rejected)."""
import os
import sys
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
    objs = list(cli.list_objects(b, recursive=True))
    if not objs:
        print("  (vacio)")
    for o in objs:
        print(f"  {o.object_name}  ({o.size} bytes)")
