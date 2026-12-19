#!/bin/bash
# Appelé avec le verrou des mesures et le répertoire PayTanja comme dossier actif.
resume_needed=0
main_dir=data/suite/ptmain
marker=/opt/paytanja/checkpoints/ptmain/daily.pause

restore_live(){
  if ((resume_needed==0)); then return 0; fi
  resume_needed=0
  # Une demande antérieure ne doit pas provoquer de nouvelle pause.
  docker exec spark python3 -c 'from pathlib import Path; Path("/opt/paytanja/checkpoints/ptmain/daily.pause").unlink(missing_ok=True)' || return 1
  if ! flock -w 90 data/suite/spark.lock true; then echo "VERIFIER_VERROU_SPARK"; return 1; fi
  log="$main_dir/reprise-$(date -u +%Y%m%dT%H%M%SZ).log"
  PT_RUN=ptmain PT_LIGHT=0 PT_ENGINE=duo PT_GROUPED=1 PT_BALANCED=1 PT_RETAIN=0 PT_SOBER=0 \
    nohup bash suite/run.sh live 7>&- 8>&- </dev/null >"$log" 2>&1 &
  local driver=$!
  for attempt in {1..100}; do
    sleep 3
    if ! kill -0 "$driver" 2>/dev/null; then tail -12 "$log"; return 1; fi
    if grep -q '^DETECT_READY' "$log"; then
      grep '^DETECT_READY' "$log"
      cp "$log" "$main_dir/last-start.log"
      echo REPRISE_OK
      return 0
    fi
  done
  echo "REPRISE_A_VERIFIER $log"
  return 1
}

pause_live(){
  if flock -n data/suite/spark.lock true; then return 0; fi
  # Uniquement notre flux de démonstration, sur un lot validé et sans retard Kafka.
  offsets=$(.venv/bin/python - <<'PY'
from confluent_kafka import Consumer, TopicPartition
from producer.settings import KAFKA_BOOTSTRAP_SERVERS
import json
client=Consumer({'bootstrap.servers':KAFKA_BOOTSTRAP_SERVERS,'group.id':'ptmain-checkpoint-check',
                 'enable.auto.commit':False,'allow.auto.create.topics':False})
try:
    print(json.dumps({str(p):client.get_watermark_offsets(TopicPartition("transactions",p),timeout=5)[1] for p in range(6)}))
finally:client.close()
PY
  ) || return 75
  docker exec -i spark python3 - "$offsets" "${1:-request}" <<'PY' || return 75
import sys,os,json,signal
from pathlib import Path
root=Path('/opt/paytanja/checkpoints/ptmain')
db=root/'local-detect'
latest=max(int(p.name) for p in (db/'commits').iterdir() if p.name.isdecimal())
last=json.loads((db/'offsets'/str(latest)).read_text().splitlines()[-1])
if last.get('transactions')!=json.loads(sys.argv[1]):
    sys.exit('Offsets non alignés, report')
jobs=[]
for p in Path('/proc').glob('[0-9]*/cmdline'):
    try: args=p.read_bytes().split(b'\0')
    except OSError: continue
    if b'org.apache.spark.deploy.SparkSubmit' in args and b'/tmp/paytanja-ptmain-live.py' in args and b'live' in args:
        jobs.append(int(p.parent.name))
if len(jobs)!=1: sys.exit('Aucun pilote principal unique')
print('CHECKPOINT_OK',latest,last,flush=True)
if sys.argv[2]=='initial':
    os.kill(jobs[0],signal.SIGTERM)
else:
    (root/'daily.pause').touch()
PY
  resume_needed=1
  if ! flock -w 70 data/suite/spark.lock true; then
    echo PAUSE_NON_CONFIRMEE
    return 75
  fi
  echo PAUSE_OK
}
