#!/bin/bash
set -euo pipefail
cd ~/PayTanja
export PT_ENGINE=direct PT_ENDURANCE=1
unset PT_SNAPSHOT
uptime
cat /proc/pressure/cpu /proc/pressure/io
ps -eo comm,pcpu,rss --sort=-pcpu | head -n 12 || true
if [[ -s data/suite/ptdemo261218165002b25.vmstat ]]; then
  echo "FIN_MESURE_PRECEDENTE"
  tail -5 data/suite/ptdemo261218165002b25.vmstat
fi
for source in data/suite/ptdemo261217224239b1/gold.json data/suite/ptdemo261217224339b5/gold.json; do
  if [[ -f "$source" ]] && [[ $(sha256sum "$source" | cut -d' ' -f1) == d88fbcf0d29fad94863558950c134dccb43f8b748439022f5a61319e560473b2 ]]; then
    export PT_SNAPSHOT="$source"
    echo "GOLD_VERIFIE $source"
    break
  fi
done
[[ -n ${PT_SNAPSHOT:-} ]] || { echo "Export Gold de référence absent ou modifié"; exit 1; }
for service in kafka-1 kafka-2 kafka-3; do
  if ! timeout 30 docker compose ps --services --status running | grep -Fx "$service"; then
    timeout 60 docker compose start "$service"
  fi
done
sleep 10
bash suite/stabilite.sh
