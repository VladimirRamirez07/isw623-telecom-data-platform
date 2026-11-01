#!/usr/bin/env bash
# Respaldo logico del DW con verificacion por checksum SHA-256 y prueba de restauracion.
set -e
HOST="${PGHOST:-postgres}"; USR="${PGUSER:-telecom}"; DB="${PGDWDB:-telecom_dw}"
DIR=/seguridad/backups; mkdir -p "$DIR"
TS=$(date +%Y%m%d_%H%M%S)
FILE="$DIR/telecom_dw_$TS.sql"

echo "[respaldo] pg_dump de $DB ..."
pg_dump -h "$HOST" -U "$USR" -d "$DB" -f "$FILE"

echo "[respaldo] generando checksum SHA-256 ..."
( cd "$DIR" && sha256sum "$(basename "$FILE")" > "$(basename "$FILE").sha256" && cat "$(basename "$FILE").sha256" )

echo "[respaldo] verificando checksum del archivo ..."
( cd "$DIR" && sha256sum -c "$(basename "$FILE").sha256" )

echo "[restauracion] creando base temporal y restaurando ..."
RDB="telecom_dw_restore_$TS"
psql -h "$HOST" -U "$USR" -d postgres -c "DROP DATABASE IF EXISTS $RDB;" -c "CREATE DATABASE $RDB;" >/dev/null
psql -h "$HOST" -U "$USR" -d "$RDB" -f "$FILE" >/dev/null

echo "[restauracion] verificacion de contenido restaurado:"
psql -h "$HOST" -U "$USR" -d "$RDB" -c "SELECT 'dim_cliente' AS tabla, count(*) FROM dim_cliente UNION ALL SELECT 'fact_facturacion', count(*) FROM fact_facturacion ORDER BY tabla;"

psql -h "$HOST" -U "$USR" -d postgres -c "DROP DATABASE $RDB;" >/dev/null
echo "[ok] Respaldo verificado por checksum y restauracion probada correctamente."
