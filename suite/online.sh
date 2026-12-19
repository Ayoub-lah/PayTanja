#!/bin/bash
set -euo pipefail
cd "$HOME/PayTanja"
export PT_RUN=ptmain PT_ENGINE=duo PT_GROUPED=1 PT_BALANCED=1 PT_RETAIN=0 PT_SOBER=0
dir=data/suite/ptmain
mkdir -p "$dir"
exec 8>data/suite/mesures.lock
flock -n 8 || exit 75
date -u
uptime
bash suite/health.sh
docker compose start kafka-1 kafka-2 kafka-3 spark
if docker inspect paytanja-cass >/dev/null 2>&1; then
  docker start paytanja-cass
else
  docker run -d --name paytanja-cass -p 127.0.0.1:9042:9042 -e CASSANDRA_DC=dc_tanger -e CASSANDRA_ENDPOINT_SNITCH=GossipingPropertyFileSnitch -e MAX_HEAP_SIZE=768M -e HEAP_NEWSIZE=128M -v paytanja_cass:/var/lib/cassandra cassandra:4.1
fi
for i in {1..48}; do
  if timeout 2 bash -c 'exec 3<>/dev/tcp/127.0.0.1/9042' 2>/dev/null; then break; fi
  if ((i==48)); then docker logs --tail 8 paytanja-cass; exit 1; fi
  sleep 4
done
echo PORT_CASSANDRA_OK
for attempt in {1..18}; do
  if timeout 22 .venv-suite/bin/python - <<'PY'
from cassandra.cluster import Cluster
c=Cluster(['127.0.0.1'],connect_timeout=12,control_connection_timeout=12)
try:
    print("CQL_OK",c.connect().execute("SELECT data_center FROM system.local").one()[0])
finally:c.shutdown()
PY
  then break; fi
  if ((attempt==18)); then docker logs --tail 10 paytanja-cass; exit 1; fi
  sleep 6
done
if ! pgrep -f '^.*[p]ython[0-9.]* (-u )?-m suite.recent$' >/dev/null; then
  nohup flock -n "$dir/recent.lock" .venv-suite/bin/python -u -m suite.recent 8>&- </dev/null >"$dir/recent.log" 2>&1 &
  pid=$!
  sleep 2
  for i in {1..40}; do
    if ! kill -0 "$pid" 2>/dev/null; then tail -12 "$dir/recent.log"; exit 1; fi
    if grep -q PROJECTION_READY "$dir/recent.log"; then break; fi
    sleep 2
  done
fi
grep PROJECTION_READY "$dir/recent.log"
for i in {1..6}; do
  if bash suite/health.sh; then break; fi
  if ((i==6)); then exit 75; fi
  sleep 12
done
if docker exec spark test -d /opt/paytanja/checkpoints/ptmain/detect; then
  export PT_ENGINE=double PT_GROUPED=0 PT_BALANCED=0
fi
echo MOTEUR "$PT_ENGINE"
if flock -n data/suite/spark.lock true; then
  nohup bash suite/run.sh live 8>&- </dev/null >"$dir/live.log" 2>&1 &
  pid=$!
  sleep 3
  for i in {1..100}; do
    if ! kill -0 "$pid" 2>/dev/null; then tail -24 "$dir/live.log"; exit 1; fi
    if grep -q '^DETECT_READY' "$dir/live.log"; then break; fi
    if ((i%6==0)); then echo ATTENTE_SPARK "$i"; fi
    sleep 3
  done
fi
grep '^DETECT_READY' "$dir/live.log"
docker top spark -eo pid,args | grep '[p]aytanja-ptmain-live.py' >/dev/null || exit 1
echo SPARK_PRINCIPAL_ACTIF
if [[ ${1:-} == verification ]]; then
  .venv/bin/python -u -m suite.live_check
  sleep 3
  tail -10 "$dir/recent.log"
  .venv-suite/bin/python - <<'PY'
from cassandra.cluster import Cluster
c=Cluster(['127.0.0.1'],connect_timeout=12)
try:
    db=c.connect("paytanja")
    for card in ("C0400","C0401"):
        print("CQL_LECTURE",card,len(list(db.execute("SELECT tx_id FROM transactions_par_carte WHERE carte_id=%s LIMIT 20",(card,)))))
finally:c.shutdown()
PY
fi
echo FIN_LANCEMENT

