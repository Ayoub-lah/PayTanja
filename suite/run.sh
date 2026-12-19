#!/bin/bash
set -euo pipefail
cd ~/PayTanja
mkdir -p data/suite
exec 9>data/suite/spark.lock
flock -n 9 || { echo "Une autre soumission Spark est active"; exit 75; }
if docker compose exec -T spark ps -eo args | grep '[o]rg.apache.spark.deploy.SparkSubmit' >/dev/null; then
  echo "Spark déjà actif dans le conteneur"; exit 75
fi
awk '/MemAvailable:/ {exit ($2 < 3145728)}' /proc/meminfo || { echo "Moins de 3 Gio disponibles"; exit 75; }
mode=$1
day=${2:-$(date -u +%F)}
run=${PT_RUN:-ptdemo01}
[[ "$run" =~ ^pt[a-z0-9]+$ ]]
src=$run-tx
dst=$run-alert
if [[ $run == ptmain ]]; then src=transactions; dst=alertes; fi
if [[ $run =~ ^ptverify[0-9]+$ && $mode == daily ]]; then
  src=transactions
  dst=alertes
fi
jobs=/opt/paytanja/jobs
opts=()
master='local[2]'
if [[ ${PT_LIGHT:-0} == 1 && $mode == daily ]]; then
  bash suite/health.sh
  master='local[1]'
  opts=(--conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false
        --conf spark.default.parallelism=1 --conf spark.sql.sources.parallelPartitionDiscovery.parallelism=1
        --driver-java-options "-XX:ActiveProcessorCount=1 -XX:+UseSerialGC -XX:TieredStopAtLevel=1")
fi
if [[ ${PT_ENGINE:-double} == duo ]]; then
  [[ $run == ptdemo* && $mode == bench ]] ||
    [[ $run == ptmain && $mode == live && ${PT_BALANCED:-0} == 1 && ${PT_GROUPED:-0} == 1 ]] || exit 2
  opts=(--conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false
        --conf spark.locality.wait=0s --conf spark.sql.streaming.numRecentProgressUpdates=10
        --driver-java-options "-XX:ActiveProcessorCount=2 -XX:+UseSerialGC -XX:TieredStopAtLevel=1")
  if [[ ${PT_SOBER:-0} == 1 ]]; then
    [[ ${PT_GROUPED:-0} == 1 && ${PT_RETAIN:-0} == 0 ]] || exit 2
    master='local[1]'
    opts[-1]="-XX:ActiveProcessorCount=1 -XX:+UseSerialGC -XX:TieredStopAtLevel=1"
    opts+=(--conf spark.default.parallelism=1 --conf spark.sql.streaming.minBatchesToRetain=250)
  fi
  if [[ ${PT_BALANCED:-0} == 1 ]]; then
    [[ ${PT_GROUPED:-0} == 1 && ${PT_RETAIN:-0} == 0 && ${PT_SOBER:-0} == 0 ]] || exit 2
    opts+=(--conf spark.sql.streaming.minBatchesToRetain=320
           --conf spark.sql.streaming.noDataMicroBatches.enabled=false)
  fi
  if [[ ${PT_RETAIN:-0} == 1 ]]; then
    [[ ${PT_GROUPED:-0} == 1 && ${PT_ENDURANCE:-0} == 1 ]] || exit 2
    opts+=(--conf spark.sql.streaming.minBatchesToRetain=1000)
  fi
fi
if [[ ${PT_ENGINE:-double} == compact || ${PT_ENGINE:-double} == fast ]]; then
  opts=(--conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false
        --conf spark.sql.streaming.numRecentProgressUpdates=10
        --conf spark.sql.codegen.wholeStage=false
        --driver-java-options "-XX:ActiveProcessorCount=2 -XX:TieredStopAtLevel=1")
fi
if [[ ${PT_ENGINE:-double} == parallel ]]; then
  opts=(--conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false --conf spark.sql.streaming.numRecentProgressUpdates=10)
fi
docker cp suite/pipeline.py spark:/tmp/paytanja-$run-$mode.py
docker cp suite/combined.py spark:/tmp/combined.py
docker cp suite/local_batch.py spark:/tmp/local_batch.py
if [[ ${PT_GROUPED:-0} == 1 ]]; then
  [[ $PT_ENGINE == duo && ( ( $mode == bench && $run == ptdemo* ) || ( $mode == live && $run == ptmain ) ) ]] || exit 2
  docker cp suite/AlertBatch.java spark:/tmp/AlertBatch.java
fi
docker cp data/suite/iceberg.jar spark:/tmp/iceberg-$run-$mode.jar
jars=/tmp/iceberg-$run-$mode.jar
if [[ $mode == defense ]]; then
  [[ $run =~ ^ptjury[0-9a-f]{12}$ && ${PT_STAGE:-} =~ ^(avant|panne|reprise)$ ]] || exit 2
  docker cp suite/defense_spark.py spark:/tmp/defense_spark.py
  docker cp data/suite/cassandra-assembly.jar spark:/tmp/cassandra-assembly.jar
  jars+=,/tmp/cassandra-assembly.jar
  opts+=(--conf spark.cassandra.connection.host=paytanja-cass
         --conf spark.cassandra.connection.localDC=dc_tanger
         --conf spark.cassandra.output.consistency.level=LOCAL_QUORUM
         --conf spark.sql.streaming.noDataMicroBatches.enabled=false
         --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false
         --driver-java-options "-XX:ActiveProcessorCount=2 -XX:+UseSerialGC -XX:TieredStopAtLevel=1")
fi
docker compose exec -T -e PT_RUN=$run -e KAFKA_TOPIC=$src -e KAFKA_ALERT_TOPIC=$dst -e PT_ENGINE=${PT_ENGINE:-double} \
 -e PT_STAGE=${PT_STAGE:-} \
 -e PT_GROUPED=${PT_GROUPED:-0} -e PT_SOBER=${PT_SOBER:-0} -e PT_BALANCED=${PT_BALANCED:-0} -e PYTHONPATH=$jobs spark /opt/spark/bin/spark-submit --master "$master" \
 "${opts[@]}" \
 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
 --jars "$jars" \
 --py-files /tmp/combined.py,$jobs/fraud_state.py,$jobs/fraud_rules.py,$jobs/fraud_config.py,$jobs/alert_schema.py,$jobs/fraud_sink.py \
 /tmp/paytanja-$run-$mode.py "$mode" "$day"
