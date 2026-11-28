#!/bin/sh
# Muestra los WAL y snapshots de un contenedor, esté vivo o caído.
#   sh tools/state.sh word_reducer_0            # todo /state
#   sh tools/state.sh word_reducer_0 --tail 5   # opciones de dump_state.py
# Lee el volumen /state del contenedor con un contenedor descartable (solo lectura).
set -e
c="$1"; [ -n "$c" ] || { echo "uso: sh tools/state.sh <contenedor> [opciones de dump_state.py]"; exit 2; }
shift
vol=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/state"}}{{.Name}}{{end}}{{end}}' "$c")
[ -n "$vol" ] || { echo "$c no tiene volumen /state"; exit 1; }
exec docker run --rm -v "$vol":/state:ro -v "$(pwd)/src":/src:ro -v "$(pwd)/tools":/tools:ro \
    -e PYTHONPATH=/src tpdist/base:latest python3 /tools/dump_state.py /state "$@"
