#!/bin/bash
set -euo pipefail
cd "$HOME/PayTanja"
for item in producer/requirements.txt spark/jobs/stream_transactions.py suite/setup.sh; do
  [[ -s $item ]] || { echo "Fichier absent $item"; exit 1; }
done
docker compose config --quiet
mkdir -p data/suite
exec 8>data/suite/mesures.lock
flock -n 8 || exit 75
bash suite/health.sh
python3 -m venv .venv
.venv/bin/python -m pip install -r producer/requirements.txt
docker compose up -d kafka-1 kafka-2 kafka-3 spark
# Sur un premier démarrage, Docker peut créer ces deux montages sous root.
for mount in /opt/paytanja/checkpoints /opt/paytanja/ivy; do
  if ! docker compose exec -T spark test -w "$mount"; then
    docker compose exec -T --user 0 spark chown 185 "$mount"
    docker compose exec -T spark test -w "$mount"
  fi
done
topics=(docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092)
for attempt in {1..30}; do
  if timeout 12 "${topics[@]}" --list >/dev/null 2>&1; then break; fi
  if ((attempt==30)); then exit 1; fi
  sleep 3
done
for name in transactions alertes; do
  "${topics[@]}" --create --if-not-exists --topic "$name" --partitions 6 --replication-factor 3 --config min.insync.replicas=2
  meta=$("${topics[@]}" --describe --topic "$name")
  [[ $meta =~ PartitionCount:[[:space:]]*6[[:space:]] && $meta =~ ReplicationFactor:[[:space:]]*3[[:space:]] ]] ||
    { echo "Configuration à vérifier pour $name"; exit 1; }
done
bash suite/setup.sh
.venv/bin/python -B -m unittest suite.test_daily suite.test_local suite.test_batch
echo INSTALLATION_OK
