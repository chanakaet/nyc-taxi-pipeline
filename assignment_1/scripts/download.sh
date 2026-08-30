#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
trap 'log "ERROR" "download.sh failed at line $LINENO"' ERR

command -v curl >/dev/null 2>&1 || fail "curl not found. On Ubuntu: sudo apt-get install -y curl"

set -a
[ -f .env ] && source .env
set +a

BASE_URL="https://d37ci6vzurychx.cloudfront.net/trip-data"
DATA_DIR="data/raw"
mkdir -p "$DATA_DIR"

IFS=',' read -ra MONTHS <<< "${TAXI_MONTHS:-2023-01,2023-02}"
if [ "${#MONTHS[@]}" -lt 2 ]; then
  fail "TAXI_MONTHS must list at least two months, e.g. 2023-01,2023-02"
fi

for month in "${MONTHS[@]}"; do
  file="yellow_tripdata_${month}.parquet"
  dest="${DATA_DIR}/${file}"
  url="${BASE_URL}/${file}"

  if [ -s "$dest" ]; then
    log "INFO" "${file} already downloaded, skipping"
    continue
  fi

  log "INFO" "Downloading ${file} ..."
  if curl -f -sS -o "${dest}.part" "$url"; then
    mv "${dest}.part" "$dest"
    size_mb=$(du -m "$dest" | cut -f1)
    log "INFO" "Downloaded ${file} (${size_mb} MB)"
  else
    rm -f "${dest}.part"
    fail "Failed to download ${url}"
  fi
done

count=$(find "$DATA_DIR" -name '*.parquet' 2>/dev/null | wc -l | tr -d ' ')
log "INFO" "${count} parquet file(s) present in ${DATA_DIR}/"
