#!/usr/bin/env bash
# The load test on the controlled machine: see docs/load-testing.md.
#
#   scripts/load/run.sh                      # the full profile, five repeats
#   LOAD_PROFILE=calibrate scripts/load/run.sh   # one scenario ten times: is this machine steady?
#
# Postgres runs in a container on half of the machine's cores, the load generator on the other
# half, so that neither takes time from the other. Everything it starts is stopped on exit.
set -euo pipefail
cd "$(dirname "$0")/../.."

PROFILE="${LOAD_PROFILE:-full}"
IMAGE="${LOAD_PG_IMAGE:-postgres:17.6-bookworm}"
CONTAINER="durable-load-pg"
PORT="${LOAD_PG_PORT:-55432}"
MAX_LOAD="${LOAD_MAX_LOAD:-0.5}"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT="build/load/$STAMP-$COMMIT"
DATA="$PWD/build/load/pgdata"

die() { echo "load: $*" >&2; exit 1; }

PIN=1
if [ "${LOAD_UNPINNED:-0}" = 1 ]; then PIN=0; fi
if [ "$PIN" = 1 ]; then
  [ "$(uname -s)" = Linux ] || die "pinning cores needs Linux. LOAD_UNPINNED=1 runs anyway, and the report says so."
  command -v taskset >/dev/null || die "taskset is missing (util-linux)"
  command -v lscpu >/dev/null || die "lscpu is missing (util-linux)"
fi
command -v docker >/dev/null || die "docker is missing"

# The cores: whole physical cores, the first half for Postgres and the second half for the generator,
# so that no core is shared by a hyper-thread pair across the two.
DB_CPUS="${LOAD_DB_CPUS:-}"
GEN_CPUS="${LOAD_GEN_CPUS:-}"
if [ "$PIN" = 1 ] && { [ -z "$DB_CPUS" ] || [ -z "$GEN_CPUS" ]; }; then
  cores=$(lscpu -p=CORE,CPU | grep -v '^#' | awk -F, '{ c[$1] = c[$1] (c[$1] ? "," : "") $2 } END { for (k in c) print k, c[k] }' | sort -n | awk '{print $2}')
  total=$(echo "$cores" | wc -l | tr -d ' ')
  [ "$total" -ge 4 ] || die "needs at least 4 physical cores, this has $total (set LOAD_DB_CPUS and LOAD_GEN_CPUS to override)"
  half=$((total / 2))
  DB_CPUS=$(echo "$cores" | head -n "$half" | paste -sd, -)
  GEN_CPUS=$(echo "$cores" | tail -n +"$((half + 1))" | paste -sd, -)
fi

# A machine that is doing something else gives numbers that mean something else.
load1() { awk '{print $1}' /proc/loadavg 2>/dev/null || uptime | sed 's/.*load average[s]*: *//; s/,.*//'; }
for _ in $(seq 1 24); do
  now="$(load1)"
  if awk "BEGIN { exit !($now < $MAX_LOAD) }"; then break; fi
  echo "load: waiting for the machine to be quiet (load average $now, wanted under $MAX_LOAD)"
  sleep 5
done
now="$(load1)"
awk "BEGIN { exit !($now < $MAX_LOAD) }" || die "the machine is not quiet: load average $now. Find what is running, or raise LOAD_MAX_LOAD and accept noisier numbers."
if [ -r /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor ]; then
  governor=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)
  [ "$governor" = performance ] || echo "load: warning: the CPU governor is '$governor', not 'performance': clock speed will vary"
fi

mkdir -p "$OUT"
cleanup() { docker rm -f "$CONTAINER" >/dev/null 2>&1 || true; }
trap cleanup EXIT

# Our own data directory only: refuse to delete anything else.
case "$DATA" in */build/load/pgdata) rm -rf "$DATA" ;; *) die "unexpected data directory $DATA" ;; esac
mkdir -p "$DATA"
cleanup

# A real durable Postgres: fsync and synchronous commit on, as a deployment must have. The throwaway
# Postgres of the local runs has both off and is cheaper than any deployment.
run_args=(-d --name "$CONTAINER" -p "127.0.0.1:$PORT:5432" -e POSTGRES_PASSWORD=load -v "$DATA:/var/lib/postgresql/data" --memory "${LOAD_PG_MEM:-8g}")
if [ "$PIN" = 1 ]; then run_args+=(--cpuset-cpus "$DB_CPUS"); fi
docker run "${run_args[@]}" "$IMAGE" \
  -c shared_buffers=2GB -c max_connections=200 -c fsync=on -c synchronous_commit=on -c full_page_writes=on \
  -c checkpoint_timeout=15min -c max_wal_size=8GB >/dev/null
for _ in $(seq 1 60); do
  docker exec "$CONTAINER" pg_isready -U postgres >/dev/null 2>&1 && break
  sleep 1
done
docker exec "$CONTAINER" pg_isready -U postgres >/dev/null 2>&1 || die "Postgres did not start"

{
  echo "commit: $COMMIT"
  echo "profile: $PROFILE"
  echo "pinned: $PIN  db cpus: ${DB_CPUS:-none}  generator cpus: ${GEN_CPUS:-none}"
  echo "image: $IMAGE ($(docker image inspect "$IMAGE" --format '{{.Id}}'))"
  uname -a
  docker --version
  if command -v lscpu >/dev/null; then lscpu; fi
  if [ -r /proc/meminfo ]; then head -n 2 /proc/meminfo; fi
  if [ -r /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor ]; then echo "governor: $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)"; fi
  df -h "$DATA" | tail -n 1
  echo "load average at start: $(load1)"
} > "$OUT/environment.txt"

# Compiled first and not pinned: building is not what is measured.
./gradlew :runner:testClasses --console=plain -q
PINNED="no"
launch=(./gradlew --no-daemon --console=plain)
if [ "$PIN" = 1 ]; then
  PINNED="postgres on $DB_CPUS, generator on $GEN_CPUS"
  launch=(taskset -c "$GEN_CPUS" "${launch[@]}")
fi
"${launch[@]}" :runner:load \
  "-Dload.url=jdbc:postgresql://127.0.0.1:$PORT/postgres?user=postgres&password=load" \
  "-Dload.profile=$PROFILE" "-Dload.commit=$COMMIT" "-Dload.pinned=$PINNED" "-Dload.out=$PWD/$OUT/report.json" \
  2>&1 | tee "$OUT/run.log"

echo "load: report in $OUT/report.json"
