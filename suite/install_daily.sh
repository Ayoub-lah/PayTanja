#!/bin/bash
set -euo pipefail
umask 077
cd "$HOME/PayTanja"
export LC_ALL=C
systemctl is-active --quiet cron
mkdir -p data/airflow-daily
dir=$(mktemp -d "$PWD/data/airflow-daily/install-XXXXXXXX")
entry='*/15 * * * * cd "$HOME/PayTanja" && /bin/bash suite/daily.sh >> data/airflow-daily/launch.log 2>&1 # PayTanja-airflow-daily'
read_cron(){
  if ! crontab -l >"$1" 2>"$dir/error"; then
    grep -Fxq "no crontab for $(id -un)" "$dir/error" || { cat "$dir/error"; exit 1; }
  fi
}
read_cron "$dir/before"
if [[ ${1:-install} == remove ]]; then
  awk -v row="$entry" '$0!=row' "$dir/before" >"$dir/next"
  if cmp -s "$dir/before" "$dir/next"; then exit 0; fi
  crontab "$dir/next"
  echo PLANIFICATION_RETIREE
  exit 0
fi
if grep -i 'paytanja' "$dir/before" | grep -Fvx "$entry"; then
  echo "Autre planification PayTanja existante"; exit 1
fi
echo "CONTROLE_AVANT_INSTALLATION"
bash suite/daily.sh | tee "$dir/first"
grep -Eq '^(JOURNEE_OK|DEJA_TRAITE) ' "$dir/first"
bash suite/daily.sh | tee "$dir/second"
grep -q '^DEJA_TRAITE ' "$dir/second"
read_cron "$dir/current"
cmp -s "$dir/before" "$dir/current" || { echo "Crontab modifiee"; exit 1; }
if ! grep -Fxq "$entry" "$dir/current"; then
  { cat "$dir/current"; echo "$entry"; } >"$dir/next"
  crontab "$dir/next"
fi
crontab -l | grep -Fx "$entry"
echo "CRON_OK"
date -u
