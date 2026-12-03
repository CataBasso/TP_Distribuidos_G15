#!/bin/sh
# Junta en un solo archivo lo necesario para entender por qué una corrida no avanza.  Sólo lee, no cambia nada.
# Uso:  sh tools/diagnose.sh > diag.txt 2>&1
section() { printf '\n==================== %s ====================\n' "$1"; }

section "fecha y variables de los contenedores"
date
docker exec word_reducer_0 sh -c 'echo INTERNAL_CODEC=$INTERNAL_CODEC STATE_FORMAT=$STATE_FORMAT SNAPSHOT_EVERY=$SNAPSHOT_EVERY' 2>&1

section "estado de los contenedores (reinicios y salidas)"
docker ps -a --format '{{.Names}}\t{{.Status}}' | sort
section "contenedores con código de salida distinto de 0 o reiniciados"
for c in $(docker ps -a --format '{{.Names}}'); do
  info=$(docker inspect -f '{{.State.Status}} exit={{.State.ExitCode}} restarts={{.RestartCount}} started={{.State.StartedAt}}' "$c" 2>/dev/null)
  case "$info" in *"exit=0"*running*|*running*"exit=0"*) ;; *) echo "$c: $info";; esac
done

section "colas de RabbitMQ"
docker exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers message_bytes 2>&1 | grep -v "^amq.gen" | sort
section "alarmas de memoria de RabbitMQ"
docker exec rabbitmq rabbitmqctl status 2>&1 | grep -iA3 "alarm" | head -20
docker compose logs rabbitmq 2>&1 | grep -iE "memory|alarm|blocked|watermark" | tail -10

section "CPU y memoria"
docker stats --no-stream --format '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' | head -30

section "errores por contenedor (cantidad)"
for c in $(docker ps -a --format '{{.Names}}'); do
  n=$(docker logs "$c" 2>&1 | grep -ciE "traceback|error|exception|ilegible|invalid|inválido|valueerror")
  [ "$n" -gt 0 ] && echo "$n  $c"
done | sort -rn | head -20

section "últimos errores distintos (primeros 25)"
docker compose logs --no-log-prefix 2>&1 | grep -iE "traceback|error|exception|ilegible|inválido|valueerror|syntaxerror" | sed 's/^[0-9/: ]* //' | sort | uniq -c | sort -rn | head -25

section "Gateways: últimas 30 líneas"
for g in gateway_0 gateway_1 gateway_2; do echo "--- $g"; docker logs --tail 30 $g 2>&1; done
section "Clientes: últimas 15 líneas"
for c in client_0 client_1 client_2; do echo "--- $c"; docker logs --tail 15 $c 2>&1; done

section "archivos de estado (tamaños y primeras líneas) de year_filter_0 y q1_filter_0"
for n in year_filter_0 q1_filter_0; do
  echo "--- $n"
  docker exec $n sh -c 'ls -la /state/'$n' /state/'$n'/eof 2>/dev/null; for f in /state/'$n'/wal.*.bin /state/'$n'/eof/wal.*.bin; do [ -f "$f" ] || continue; echo "$f: $(wc -l < $f) líneas"; tail -n 3 "$f" | cut -c1-200; done' 2>&1
done
echo; echo "fin del diagnóstico"
