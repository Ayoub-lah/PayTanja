set -euo pipefail
cd ~/PayTanja
free -h
docker ps --format '{{.Names}} {{.Status}}'
ps -C pip -o etime,comm || true
export PT_RUN=ptdemo03 PT_ENGINE=local
trap 'tail -55 data/suite/ptdemo03/stream.log' ERR
.venv/bin/python -u -m suite.bench
echo LOCAL_OK
