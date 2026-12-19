#!/bin/bash
set -euo pipefail
cd "$HOME/PayTanja"
export LC_ALL=C PT_ENGINE=duo PT_GROUPED=1 PT_ENDURANCE=1 PT_SOBER=1 PT_RETAIN=0
date -u
uptime
tail -4 data/airflow-daily/launch.log || true
for attempt in 1 2 3; do
  if bash suite/health.sh && sleep 6 && bash suite/health.sh |
     awk '{print} /^CPU_SYSTEM /{ok=($2<8 && $4<=2)} END{exit !ok}'; then break; fi
  if ((attempt==3)); then exit 75; fi
  sleep 20
done
echo VM_PRETE
grep -E 'NET_RX|TIMER|SCHED' /proc/softirqs
bash suite/stabilite.sh
grep -E 'NET_RX|TIMER|SCHED' /proc/softirqs
sleep 10
bash suite/health.sh
echo VM_APRES_OK
