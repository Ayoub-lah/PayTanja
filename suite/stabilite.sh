#!/bin/bash
set -euo pipefail
cd ~/PayTanja
mkdir -p data/suite
exec 8>data/suite/mesures.lock
flock -n 8 || exit 75
export PT_ENGINE=${PT_ENGINE:-compact}
bash suite/health.sh
.venv/bin/python -B -m unittest suite.test_batch suite.test_local
free -h
df -h .
timeout 90 docker compose ps
check_vm(){
  LC_ALL=C awk '/MemAvailable:/ {available=$2} END {print "RAM_KIB",available; exit (available < 3145728)}' /proc/meminfo || return 1
  LC_ALL=C awk '$1=="full" {split($2,a,"="); io=a[2]} END {print "IO_FULL_10S",io; exit (io=="" || io+0>20)}' /proc/pressure/io || return 1
  local disk
  disk=$(df --output=avail -k . | tail -1) || return 1
  echo DISQUE_KIB "$disk"
  test "$disk" -gt 5242880 || return 1
  # Ne pas enchaîner les JVM si le noyau est déjà saturé avant l'essai.
  LC_ALL=C vmstat 1 5 | tee "data/suite/$PT_RUN.preflight" |
    awk 'NR>3 {sys+=$14; queue+=$1; n++}
         END {if(n<4) exit 1; print "CPU_SYSTEM",sys/n,"RUN_QUEUE",queue/n;
              if(sys/n>=25 || queue/n>4) exit 1}'
}
durations=(1 5)
if [[ ${PT_ENDURANCE:-0} == 1 ]]; then
  [[ $PT_ENGINE == duo || $PT_ENGINE == direct ]] || exit 2
  durations=(25)
fi
for blocks in "${durations[@]}"; do
  export PT_RUN="ptdemo$(date -u +%y%m%d%H%M%S)b$blocks" PT_BLOCKS=$blocks
  echo ESSAI "$PT_RUN" "$blocks"
  for attempt in {1..8}; do
    if check_vm; then break; fi
    if (( attempt == 8 )); then echo "Ressources insuffisantes avant essai"; exit 75; fi
    echo "Attente avant contrôle suivant" "$attempt"
    sleep 15
  done
  LC_ALL=C vmstat -n 5 > data/suite/$PT_RUN.vmstat &
  monitor=$!
  result=0
  .venv/bin/python -u -m suite.bench 2>&1 | tee data/suite/$PT_RUN.log || result=$?
  kill "$monitor" 2>/dev/null || true
  if ((result)); then
    tail -5 data/suite/$PT_RUN.vmstat || true
    tail -45 data/suite/$PT_RUN/stream.log || true
    exit "$result"
  fi
  grep '^BATCH ' data/suite/$PT_RUN/stream.log || true
  if [[ ${PT_GROUPED:-0} == 1 ]]; then
    grep '^PUBLICATION_JVM_OK' data/suite/$PT_RUN/stream.log
    grep '^INTERVALLE_MS' data/suite/$PT_RUN/stream.log || true
    if [[ ${PT_SOBER:-0} == 1 ]]; then grep '^SPARK_SOBRE ' data/suite/$PT_RUN/stream.log; fi
    if [[ ${PT_BALANCED:-0} == 1 ]]; then grep '^SPARK_EQUILIBRE ' data/suite/$PT_RUN/stream.log; fi
    LC_ALL=C awk 'NR>3 && $14~/^[0-9]+$/ {n++; s+=$14; if($14+0>peak)peak=$14+0}
        END {if(n) print "NOYAU_MOYEN",s/n,"NOYAU_MAX",peak}' data/suite/$PT_RUN.vmstat
  fi
  if [[ $PT_ENGINE == direct ]]; then
    export PT_SNAPSHOT="data/suite/$PT_RUN/gold.json"
    sha256sum "$PT_SNAPSHOT"
    LC_ALL=C awk 'NR>3 && $14~/^[0-9]+$/ {n++; s+=$14; if($14>peak)peak=$14}
        END {if(n) print "NOYAU_MOYEN",s/n,"NOYAU_MAX",peak+0}' data/suite/$PT_RUN.vmstat
  fi
  tail -5 data/suite/$PT_RUN.vmstat
  free -h
  sleep 5
done
echo FIN_STABILITE
