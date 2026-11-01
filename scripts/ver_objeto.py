"""Muestra tamano y primeros bytes del ultimo objeto bajo un prefijo del lake.
Uso (dentro del contenedor): python ver_objeto.py <bucket> <prefijo>
Por defecto: raw mongo/
"""
import os
import sys
from minio import Minio

cli = Minio(
    os.environ.get("MINIO_ENDPOINT", "minio:9000"),
    access_key=os.environ["MINIO_ROOT_USER"],
    secret_key=os.environ["MINIO_ROOT_PASSWORD"],
    secure=False,
)
bucket = sys.argv[1] if len(sys.argv) > 1 else "raw"
prefijo = sys.argv[2] if len(sys.argv) > 2 else "mongo/"
objs = sorted(cli.list_objects(bucket, prefix=prefijo, recursive=True), key=lambda o: o.object_name)
print(f"Objetos bajo {bucket}/{prefijo}: {len(objs)}")
if not objs:
    raise SystemExit
o = objs[-1]
print("Ultimo:", o.object_name, "| size:", o.size, "bytes")
data = cli.get_object(bucket, o.object_name).read()
print("--- primeros 900 bytes ---")
print(data[:900].decode("utf-8", "replace"))
