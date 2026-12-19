#!/bin/bash
set -euo pipefail
cd "$HOME/PayTanja"
export LC_ALL=C PT_ENGINE=duo PT_GROUPED=1 PT_ENDURANCE=1 PT_SOBER=0 PT_RETAIN=0 PT_BALANCED=1
date -u
uptime
tail -5 data/airflow-daily/launch.log || true
cat /sys/devices/system/clocksource/clocksource0/current_clocksource
systemctl show multipathd -p CPUUsageNSec
python3 suite/pressure.py
flock -w 300 data/suite/mesures.lock true || exit 75
sleep 20
python3 suite/pressure.py
# Attendre deux fenêtres calmes consécutives avant de lancer les JVM.
calm=0
for attempt in {1..8}; do
  if bash suite/health.sh | tee data/suite/balanced.health &&
     awk '/^CPU_SYSTEM /{ok=($2<8 && $4<=2)} END{exit !ok}' data/suite/balanced.health; then
    calm=$((calm+1))
    if ((calm==2)); then break; fi
  else
    calm=0
  fi
  sleep 10
done
if ((calm<2)); then
  echo CHARGE_PERSISTANTE
  python3 suite/pressure.py
  exit 75
fi
echo VM_PRETE
bash suite/stabilite.sh
sleep 15
python3 suite/pressure.py
bash suite/health.sh
echo VM_APRES_OK
