set -eu
cd ~/PayTanja
export PT_RUN=${PT_RUN:-ptdemo01}
folder=data/suite/$PT_RUN
mkdir -p "$folder"
trap 'tail -50 "$folder"/stream.log 2>/dev/null || true' ERR
.venv/bin/python -u -m suite.bench
trap - ERR
for job in daily replay; do
  if ! bash suite/run.sh "$job" > "$folder/$job.log" 2>&1; then tail -65 "$folder/$job.log"; exit 1; fi
  grep -E '^(BRONZE|GOLD|QUALITE)' "$folder/$job.log" | tee "$folder/$job.txt"
done
diff -u "$folder/daily.txt" "$folder/replay.txt"
grep -q '^BRONZE 301 46$' "$folder/daily.txt"
echo REJEU_OK
