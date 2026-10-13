#!/usr/bin/env bash
# Depth-1 seed crawl with NO site-specific config, to answer whether the
# generic path alone clears all 12 scrapingcourse.com challenges.
set -u
cd "$(dirname "$0")/.."
mkdir -p tmpout/backup
cp -f configs/domains/scrapingcourse.json tmpout/backup/scrapingcourse.json.keep
restore() {
  if [ ! -f configs/domains/scrapingcourse.json ]; then
    mv tmpout/backup/scrapingcourse.json.keep configs/domains/scrapingcourse.json
    docker restart deep-worker >/dev/null 2>&1
    echo "[restored site config + restarted worker]"
  fi
}
trap restore EXIT INT TERM
mv configs/domains/scrapingcourse.json tmpout/backup/scrapingcourse.json.keep
echo "site config removed: $(ls configs/domains/ | grep -c scrapingcourse) match(es) left"
docker restart deep-worker >/dev/null
sleep 55
python tmpout/sc_seed_depth1.py 1500 "https://www.scrapingcourse.com/?generic=1"
echo "=== ADJUDICATION ==="
for j in $(ls -t tmpout/sc_seed_depth1_JOB*.json | head -1); do
  jid=$(basename "$j" .json | sed 's/sc_seed_depth1_//')
  echo "job $jid"
  timeout 240 python tmpout/sc_seed_adjudicate.py "$jid"
done
restore
