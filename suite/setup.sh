set -eu
cd ~/PayTanja
mkdir -p data/suite
python3 -V
docker inspect spark --format '{{range .Mounts}}{{.Destination}} {{end}}'
docker compose exec -T spark cat /opt/spark/conf/spark-defaults.conf | grep -E 'parallelism|master|shuffle|timezone'
docker compose exec -T spark id
docker compose exec -T spark ls /opt/spark/jars | grep -E 'iceberg|scala-library' || true
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --list
(
set -e
if ! docker inspect paytanja-cass >/dev/null 2>&1; then
docker run -d --name paytanja-cass -p 127.0.0.1:9042:9042 -e CASSANDRA_DC=dc_tanger -e CASSANDRA_ENDPOINT_SNITCH=GossipingPropertyFileSnitch -e MAX_HEAP_SIZE=768M -e HEAP_NEWSIZE=128M -v paytanja_cass:/var/lib/cassandra cassandra:4.1
else docker start paytanja-cass; fi
echo CASSANDRA_OK
)
(
set -e
python3 -m venv .venv-suite
.venv-suite/bin/pip install -q 'cassandra-driver>=3.29,<4' confluent-kafka
echo DRIVER_OK
)
(
set -e
python3 -m venv .venv-airflow
v=$(python3 -c 'import sys;print("%d.%d"%sys.version_info[:2])')
.venv-airflow/bin/pip install -q apache-airflow==2.10.5 --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-$v.txt"
echo AIRFLOW_OK
)
(
set -e
jar=iceberg-spark-runtime-3.5_2.12
url=https://repo.maven.apache.org/maven2/org/apache/iceberg/$jar/1.8.1/$jar-1.8.1.jar
hash=$(curl -fsSL "$url.sha1")
if ! echo "$hash  data/suite/iceberg.jar" | sha1sum -c -; then
  curl -fsSL "$url" -o data/suite/iceberg.jar.part
  echo "$hash  data/suite/iceberg.jar.part" | sha1sum -c -
  mv data/suite/iceberg.jar.part data/suite/iceberg.jar
fi
docker cp data/suite/iceberg.jar spark:/tmp/iceberg.jar
echo ICEBERG_OK
)
echo FIN_SETUP
