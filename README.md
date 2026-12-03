# TP Distribuidos – Grupo 15

## Cómo correr el sistema

Requisitos: Docker con el plugin `docker compose` (y tu usuario en el grupo `docker`), `make` y
Python 3 en la máquina. Los datos van en `data/sample/<tamaño>_dataset/` (sólo `small` viene en el
repo) y lo esperado en `data/expected/<tamaño>/`. Los tamaños válidos salen del diccionario
`SIZES` de `tools/scenarios.py`: `small`, `medium`, `large`, `demo`, `XL`, `XXL`.

    make switch SIZE=medium N=6 SUPERVISORS=3   # 1) dataset + escenario de réplicas (genera docker-compose.yaml)
    make build                                  # 2) construye las imágenes (sólo si cambió el código)
    make system-up                              # 3) levanta RabbitMQ + Gateways + etapas + Supervisores
    make run-clients                            # 4) INICIA EL PROCESAMIENTO: vacía output/ y arranca los client_*
    make verify SIZE=medium                     # 5) espera a los clientes y compara output/ con data/expected/medium
    make system-down                            # 6) baja todo (también borra los volúmenes de estado)

- **`SUPERVISORS=3` es lo que habilita la tolerancia a fallas.** Con `SUPERVISORS=0` se genera un
  despliegue sin Supervisores: nadie reinicia lo que se cae. Ver "Tolerancia a fallas".
- `SIZE` (small por defecto) tiene que ser el mismo en `make switch` y en `make verify`. Si no lo
  pasás, la comparación se hace contra `data/expected/small` y falla por la baseline equivocada.
- `N` es el escenario (1..8, ver "Escenarios de réplicas"). Para limitar la CPU de RabbitMQ:
  `make switch SIZE=medium N=6 RABBIT_CPUS=1.0` (2.0 por defecto).
- Un solo comando para todo el ciclo: `make test-scenario SIZE=medium` (build, levantar, clientes,
  verificar y guardar logs en `logs/`). Deja el sistema corriendo; con `KEEP=0` lo baja al final.
- Un cliente más contra el sistema que sigue arriba: `make new-client C=client_0` (siempre con `C=`;
  sin eso se recrea todo el sistema). Después, `make verify`.
- `output/` lo vacía `make run-clients` (y `make test-scenario`) al empezar; `make system-down` no lo toca.
- Cada cliente escribe en `output/client_<i>/` (CSV de las 5 queries y `images/<sha256><ext>`).
- Los comandos `make run-clients` y `make new-client` son los que envían datos; `make verify` sólo
  espera y compara.

Herramientas para revisar una corrida:

    python3 tools/check_images.py              # que cada imagen del CSV exista, tenga extensión y no esté vacía
    sh tools/queue_depths.sh                   # mensajes por cola y CPU/memoria por contenedor (correrlo DURANTE la corrida: watch -n2 sh tools/queue_depths.sh)
    PYTHONPATH=src python3 tools/profile_year_in.py 200 1500   # costo de CPU por batch en el Gateway y en YearFilter

Variables útiles del cliente (por `docker compose --profile clients run --rm -e ... client_0` o
por argumentos): `BATCH_ROWS` (200), `BATCH_BYTES` (1 MiB), `PARQUET_READ_CHUNK` (200). De las etapas:
`PREFETCH` (10) para el prefetch de RabbitMQ, `IMAGE_CACHE_DIR` para la caché de imágenes.

Sin Docker (rápido, RabbitMQ falso): `make setup` y después `make test-scenarios`
(o `.venv/bin/pytest -q --ignore=tests/test_gateway_rabbit.py --ignore=tests/test_middleware.py --ignore=tests/test_querys.py`).
La suite completa tarda unos 14 minutos.


## Tolerancia a fallas

El sistema tolera la caída abrupta (SIGKILL) de cualquier proceso: etapas, Gateways y los propios
Supervisores. Un grupo de Supervisores verifica a todos los nodos por heartbeat UDP, elige líder
con Bully y el líder vuelve a levantar a los caídos con `docker start`. Docker nunca se consulta
para saber si un nodo está vivo. El detalle del diseño está en la sección 8 de `INFORME.pdf`.

### Correr SIN fallas (línea base)

    make switch SIZE=demo N=6 SUPERVISORS=3
    make build
    make system-up
    make run-clients
    make verify SIZE=demo          # espera a los clientes y compara contra data/expected/demo

Los tres clientes tienen que terminar con `[OK ]` y conteos idénticos entre sí.

### Correr CON fallas

Con el sistema ya procesando (después de `make run-clients`), en otra terminal:

    make chaos INTERVAL=30 DURATION=300        # mata un contenedor al azar cada 30 s, durante 5 min
    make verify SIZE=demo                      # el resultado tiene que ser el mismo que sin fallas

El ciclo completo automatizado (build, levantar, clientes, chaos en paralelo y verificación), que
devuelve código de salida distinto de cero si la salida no coincide:

    make test-chaos SIZE=demo INTERVAL=30
    make test-chaos SIZE=demo CHAOS_ARGS='--scenario blackout'

**El criterio de aceptación es que `make verify` dé idéntico con fallas y sin fallas**: ni un
resultado perdido ni uno duplicado. La comparación es exacta (todos los valores de cada fila, y
para Q4 también el orden).

### Escenarios del Chaos Monkey

    make chaos INTERVAL=30 DURATION=300                       # random: uno al azar cada 30 s
    make chaos CHAOS_ARGS='--scenario gateway --once'         # un Gateway
    make chaos CHAOS_ARGS='--scenario leader --once'          # el Supervisor líder
    make chaos CHAOS_ARGS='--scenario storm --once'           # la mitad del sistema de una vez
    make chaos CHAOS_ARGS='--scenario blackout'               # todo menos un Supervisor que NO era líder
    make kill-stage STAGE=word_reducer_0                      # un nodo o una etapa entera

RabbitMQ y los clientes nunca se matan. En `random` y `storm` tampoco se mata al último Supervisor
vivo. Agregá `--dry-run` a cualquier escenario para ver a quién mataría sin matarlo:

    make chaos CHAOS_ARGS='--scenario blackout --dry-run'

Elegí el intervalo con criterio: el Supervisor le da a cada nodo reiniciado `RESTART_GRACE` (20 s)
de gracia, así que con `INTERVAL` menor a ~20 s se matan nodos más rápido de lo que se recuperan y
la corrida se degrada mucho.

### Failpoints: fallas deterministas

Los failpoints provocan una falla en un punto exacto del código, cosa que matando contenedores al
azar sólo se consigue por casualidad. Se activan con una variable de entorno por nodo,
`FP_<NODO_EN_MAYÚSCULAS>`, **al crear el contenedor**:

    # el nodo muere justo entre persistir y ackear -> el mensaje se reentrega
    FP_WORD_REDUCER_0='before_ack:50' docker compose up -d --no-deps --force-recreate word_reducer_0

    # duplicados a propósito, con el mismo msg_id
    FP_GATEWAY_0='gw_dup_batch@0.2' FP_WORD_MAPPER_0='dup_publish@0.3' \
      docker compose up -d --no-deps --force-recreate gateway_0 word_mapper_0

Sintaxis: `nombre:n` dispara en la n-ésima pasada y una sola vez (se recuerda en el volumen, para
que un crash simulado no se vuelva un bucle de reinicios); `nombre@p` dispara con probabilidad `p`
en cada pasada. Varios separados por coma.

### Qué mirar durante una corrida con fallas

    make demo-who          # qué Supervisor es el líder ahora
    make demo-restarts     # qué nodos declaró muertos y reinició el líder
    make demo-dedup        # duplicados inyectados y descartados
    make demo-resume       # reanudaciones de sesión del cliente y aborts
    make demo-state C=word_reducer_0    # WAL y snapshot de un nodo, esté vivo o caído

`make demo-state` funciona también con el contenedor muerto: lee el volumen con un contenedor
descartable. Con `STATE_FORMAT=text` (el valor por defecto) el WAL es legible con `cat`.

Si una corrida queda trabada: `sh tools/diagnose.sh > diag.txt 2>&1` junta todo lo necesario
(estado de los contenedores, colas, alarmas de RabbitMQ, errores por nodo) en un solo archivo.



Notas:
- Todas las etapas parten de la imagen `tpdist/base` (`src/Dockerfile.base`), que fija Python 3.13.
  La versión importa: el conteo de palabras (Q5) usa `\w` y `lower()`, que dependen de la versión de
  Unicode de Python. Con otra versión algunos artículos de `large` cambian de conteo.
- Las imágenes se construyen una vez por tipo de etapa y las réplicas la comparten.


## Client y Gateway

Cómo correrlos (con RabbitMQ levantado: `make rabbit-up`):

    make setup
    make run-gateway     # terminal 1: escucha en :5000
    make run-client      # terminal 2: envía data/sample/medium_dataset y escribe output/

El cliente escribe `output/output_query_1.csv` … `output_query_5.csv` y `output/images/`
(las imágenes de Q2, nombradas por su sha256), que son los archivos que compara
`tests/test_querys.py`.

Variables de entorno del Gateway: `GATEWAY_ID` (1), `GATEWAY_PORT` (5000),
`GATEWAY_BIND_HOST` (0.0.0.0), `RABBIT_HOST` (localhost), `LOG_LEVEL` (INFO).
El cliente acepta las mismas opciones por argumentos (`python -m client --help`).

Prueba manual (cuatro terminales; el resto del sistema se reemplaza por `tools/fake_system.py`):

    make rabbit-up
    make run-gateway       # terminal 1
    make run-fake-system   # terminal 2: lee year_in y contesta con data/expected
    make run-client        # terminal 3

Tests: `make test-client-gateway` (sin broker) y `make test-gateway-rabbit` (con broker).
Detalle de la implementación en el documento de explicación entregado junto al código.

## Test de las queries

    make test

Construye, levanta todo el sistema con Docker Compose (`docker-compose.yaml`), espera a que `client_0`
termine de enviar y recibir los resultados en `output/` y corre `tests/test_querys.py`
(compara contra `data/expected/$(SIZE)`). El código de salida es el de pytest. `output/` se vacía al
empezar. El sistema queda corriendo; con `make test KEEP=0` se baja al final.

Para una sola query, con el sistema ya corrido y `output/` completo: `make test-query1` … `make test-query5`.

## Levantar y bajar el sistema

    make build         # imágenes (base + una por tipo de etapa), con caché de capas
    make system-up     # levanta el sistema sin clientes y espera a que estén healthy
    make run-clients   # arranca los clientes y empieza el procesamiento
    make system-down   # detiene y elimina contenedores, red y volúmenes

`make up` hace `build`, `system-up` y `run-clients` y sigue los logs (Ctrl+C corta los logs pero no
baja el sistema). `make down` equivale a `make system-down`. Logs sin seguir: `make logs`.

## LengthMapper, AvgReducer, Q5Filter y cierre de resultados (tareas 7 y 8)

| Etapa | Módulo | Qué hace |
|---|---|---|
| LengthMapper | `text_processing/length_mapper/length_mapper.py` | cuenta las palabras de cada artículo (con repeticiones); ≤2020 → suma y cantidad para el promedio, ≥2021 → Q5 |
| AvgReducer | `text_processing/avg_reducer/avg_reducer.py` | promedio por cliente (partición `crc32(client_id) % A`) |
| Q5Filter | `filters/q5_filter/q5_filter.py` | guarda en el spool los artículos que llegan antes del promedio; con el promedio conocido vacía el spool y filtra al vuelo; emite los de n > promedio |
| Spool | `common/utils/spool.py` | un archivo CSV por cliente (`/spool/q5_<k>/client_<gw>_<n>.csv` dentro del contenedor) |
| ResultTracker | `gateway/results_tracker.py` | el Gateway cuenta los EOF por consulta (1+1+P+1+K) y, al completarse, manda `done` al cliente |

Ya no hay Joiner: las etapas finales publican en `results_ex` con clave `gw_id`, el Gateway
consume `results_q.<gw_id>`, reenvía cada `result` al cliente y cuenta los EOF. Por eso el
Gateway necesita `WORD_PARTITIONS` (P) y `Q5_PARTITIONS` (K) como variables de entorno.

Nombres de colas/exchanges y formatos de mensaje: `src/common/topology.py`.

Tests (sin broker): `.venv/bin/pytest tests/test_length_avg_q5.py tests/test_spool.py tests/test_result_tracker.py tests/test_gateway.py`.

Prueba manual de Client + Gateway con RabbitMQ real: `make run-fake-system` (hace de resto del
sistema; levantar antes el Gateway, que declara `results_q.<gw_id>`).


## Escenarios de réplicas

`tools/scenarios.py` es la única fuente de verdad de "cuántas réplicas de cada proceso": de ahí
salen los `docker-compose` de cada caso (`scenarios/N.yaml`) y las corridas sin Docker
(`tests/real_flow.py`). Las variables que dependen de las cantidades (`CLEANER_REPLICAS`,
`LM_REPLICAS`, `WM_REPLICAS`, `AVG_PARTITIONS`, `Q5_PARTITIONS`, `WORD_PARTITIONS`) se calculan
solas, así nunca quedan desincronizadas con las réplicas levantadas.

La clave `gw` es la cantidad de Gateways: se levantan `gateway_0..gateway_<gw-1>` (con
`GATEWAY_ID` 1..gw) y el cliente `c` se conecta a `gateway_<c % gw>`. Cada Gateway recibe los
resultados de sus clientes por `results_q.<gw_id>` y cuenta sus EOF.

| N | Caso |
|---|------|
| 1 | Un cliente, una réplica de cada etapa |
| 2 | 3 clientes, una réplica de cada etapa |
| 3 | 3 clientes, filtros replicados (year, q1, q2, imágenes) |
| 4 | 3 clientes, rama de longitud/Q5 replicada (ac, lm, A, K) |
| 5 | 3 clientes, rama de palabras/Q3-Q4 replicada (ac, wm, P) |
| 6 | 3 clientes, todo replicado (incluye 2 Gateways) |
| 7 | 3 clientes repartidos en 4 Gateways, el resto replicado ×4 |
| 8 | XL ajustado (3 Gateways, 6 image_getter, 6 word_reducer) |
| 100+ | aleatorios (`make scenarios RANDOM_N=5 SEED=3`) |

La cantidad de Supervisores se fija aparte, con `SUPERVISORS=` (no forma parte del escenario).

Sin Docker (RabbitMQ falso, Wikimedia simulada):

    make test-scenarios                    # todos los fijos (1..8)
    make test-random RANDOM_N=10 SEED=3    # aleatorios

Con Docker (como `make switch` / `make test` de tp-coordinacion):

    make switch N=4                   # genera scenarios/*.yaml y copia el 4 a docker-compose.yaml
    make test-scenario                # build, levanta, corre los client_*, compara output/client_<i> (queda corriendo)
    make test-scenario KEEP=0         # igual, pero baja todo al final
    make switch SIZE=medium N=6 && make test-scenario SIZE=medium    # con medium_dataset / data/expected/medium
    make test-all-scenarios SIZE=small  # todos los escenarios fijos, uno tras otro, bajando cada uno

Cada cliente escribe en `output/client_<i>/` y se compara contra `data/expected/<size>/`.
Para otra combinación a mano: agregar una entrada a `SCENARIOS` en `tools/scenarios.py`.
