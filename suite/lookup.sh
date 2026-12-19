set -euo pipefail
cd ~/PayTanja
export PT_RUN=${PT_RUN:-ptdemo06} PT_ENGINE=${PT_ENGINE:-lookup}
.venv/bin/python -B -m unittest suite.test_batch suite.test_local
if docker compose exec -T spark ps -eo args | grep -q '[o]rg.apache.spark.deploy.SparkSubmit'; then echo 'Spark occupe'; exit 1; fi
trap 'tail -40 "data/suite/$PT_RUN/stream.log"' ERR
.venv/bin/python -u -m suite.bench
echo LOOKUP_OK
