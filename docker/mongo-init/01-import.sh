#!/bin/bash
set -e
echo "[mongo-init] Importando averias a la base telecom..."
mongoimport --username "$MONGO_INITDB_ROOT_USERNAME" --password "$MONGO_INITDB_ROOT_PASSWORD" \
  --authenticationDatabase admin \
  --db telecom --collection averias \
  --type json --jsonArray \
  --file /docker-entrypoint-initdb.d/averias.json
echo "[mongo-init] Importacion de averias completada."
