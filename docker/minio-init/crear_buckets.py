"""Crea los buckets del data lake (raw, curated, rejected) en MinIO."""
import os
import time
from minio import Minio

endpoint = os.environ.get("MINIO_ENDPOINT", "minio:9000")
ak = os.environ["MINIO_ROOT_USER"]
sk = os.environ["MINIO_ROOT_PASSWORD"]

for intento in range(30):
    try:
        cli = Minio(endpoint, access_key=ak, secret_key=sk, secure=False)
        for b in ["raw", "curated", "rejected"]:
            if not cli.bucket_exists(b):
                cli.make_bucket(b)
                print("bucket creado:", b)
            else:
                print("bucket ya existe:", b)
        print("buckets actuales:", [x.name for x in cli.list_buckets()])
        break
    except Exception as e:
        print("esperando a minio...", repr(e))
        time.sleep(2)
else:
    raise SystemExit("No se pudo conectar a MinIO")
