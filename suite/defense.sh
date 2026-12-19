#!/bin/bash
# Démonstration indépendante du flux principal. Chaque lancement crée ses propres données.
set -euo pipefail
cd "$HOME/PayTanja"
case "${1:-}" in
  "") first=avant ;;
  --panne) first=panne ;;
  *) echo "Usage : bash suite/defense.sh [--panne]" >&2; exit 2 ;;
esac
mkdir -p data/suite
exec 8>data/suite/mesures.lock
flock -n 8 || exit 75
flock -n data/suite/spark.lock true || { echo "Spark est occupé. Utiliser une VM au repos."; exit 75; }
bash suite/health.sh
for service in kafka-1 kafka-2 kafka-3 spark paytanja-cass; do
  test "$(docker inspect -f '{{.State.Running}}' "$service")" = true ||
    { echo "Service absent : $service"; exit 1; }
done
export PT_RUN="ptjury$(python3 -c 'import secrets;print(secrets.token_hex(6))')"
export PT_ENGINE=single PT_GROUPED=0 PT_LIGHT=0
dir=data/suite/$PT_RUN
mkdir "$dir"
echo "ESSAI $PT_RUN"
jar=data/suite/cassandra-assembly.jar
hash=d9ad7f7eec75b256a809b2f7df9b20a5f1d44e2dc5a54082a7f7ead27a8b9ab0
if [[ ! -f $jar ]] || ! echo "$hash  $jar" | sha256sum -c -; then
  url=https://repo.maven.apache.org/maven2/com/datastax/spark/spark-cassandra-connector-assembly_2.12/3.5.1
  curl -fsSL --retry 3 "$url/spark-cassandra-connector-assembly_2.12-3.5.1.jar" -o "$jar.part"
  echo "$hash  $jar.part" | sha256sum -c -
  mv "$jar.part" "$jar"
fi
# Seul le conteneur de démonstration Cassandra rejoint temporairement le réseau du projet.
if [[ -z $(docker inspect -f '{{with index .NetworkSettings.Networks "paytanja-network"}}{{.IPAddress}}{{end}}' paytanja-cass) ]]; then
  docker network connect paytanja-network paytanja-cass
  trap 'docker network disconnect paytanja-network paytanja-cass || echo "Vérifier le réseau Cassandra"' EXIT
fi
for topic in "$PT_RUN-tx" "$PT_RUN-alert"; do
  docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 \
    --create --topic "$topic" --partitions 6 --replication-factor 3 --config min.insync.replicas=2
done
echo "Sur le poste de consultation : python -m suite.live_server --jury $PT_RUN"
.venv-suite/bin/python -m suite.defense prepare
phase(){
  local stage=$1 code=0 log="$dir/$1.log"
  PT_STAGE="$stage" bash suite/run.sh defense >"$log" 2>&1 || code=$?
  if [[ $stage == panne ]]; then
    if [[ $code != 42 ]] || ! grep -Fxq "PANNE_APRES_VALIDATION $PT_RUN" "$log"; then
      tail -40 "$log"; echo "Panne non confirmée"; return 1
    fi
  elif ((code!=0)); then
    tail -40 "$log"; return "$code"
  fi
  grep -E '^(REQUETE_SPARK|LOT_STOCKE|BRONZE|QUALITE|PANNE_APRES_VALIDATION|REJEU_GOLD_OK)' "$log"
}
phase "$first"
.venv-suite/bin/python -m suite.defense interruption
phase reprise
grep -Fxq 'REJEU_GOLD_OK 7 5500 1 1' "$dir/reprise.log"
.venv-suite/bin/python -m suite.defense verification
echo "SOUTENANCE_OK $PT_RUN"
