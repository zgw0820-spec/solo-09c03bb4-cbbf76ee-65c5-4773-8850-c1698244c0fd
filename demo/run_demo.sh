#!/usr/bin/env bash
# End-to-end demo against a running API (http://localhost:8000 by default).
#
# Stages:
#   1. seed three equal-length disk images with a known rescue set
#   2. create a preservation job with an exact-size quota
#   3. preserve + verify + issue the retirement permit
#   4. move the source images away, then fetch each archived slot by permit
#      and byte-compare it with the expected original
#   5. permit lifecycle on a second job: withdraw blocks an unstarted move,
#      slot reads keep working, and re-issue after full re-verification mints
#      a new permit id that supersedes the old one
#
# Requires: curl, jq, python3.
set -euo pipefail

API="${API:-http://localhost:8000}"
WORK="${WORK:-/tmp/rescue-demo}"
JOB="${JOB:-demo-retired-$(date +%s)}"
SEED="$(dirname "$(readlink -f "$0")")/seed_images.py"

echo "== environment =="
curl -fsS "$API/health" | jq .
mkdir -p "$WORK"
python3 -I "$SEED" "$WORK" >/dev/null
readarray -t RESCUE < <(jq -r '.rescue_slots[]' "$WORK/expected.json")

SLOT_SIZE=$(jq -r '.slot_size' "$WORK/expected.json")
QUOTA=$(( ${#RESCUE[@]} * SLOT_SIZE ))

echo "== 1. create job (rescue slots: ${RESCUE[*]}, quota: $QUOTA bytes) =="
curl -fsS -X POST "$API/jobs" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n \
      --arg job "$JOB" \
      --arg snap "$WORK/snapshot.bin" \
      --arg ret "$WORK/retired.bin" \
      --arg kept "$WORK/kept.bin" \
      --argjson quota "$QUOTA" \
      '{job_id:$job, snapshot_path:$snap, retired_path:$ret, kept_path:$kept, quota_bytes:$quota}')" \
  | tee "$WORK/job.json" | jq .

echo "== 2. preserve =="
curl -fsS -X POST "$API/jobs/$JOB/preserve" | tee "$WORK/preserve.json" | jq .

echo "== 3. verify read-back =="
curl -fsS -X POST "$API/jobs/$JOB/verify" | jq '{verified, checks}'

echo "== 4. issue retirement permit =="
curl -fsS -X POST "$API/jobs/$JOB/permit" | tee "$WORK/permit.json" | jq '{permit_id, slots}'
PERMIT_ID=$(jq -r '.permit_id' "$WORK/permit.json")

echo "== 5. move source images away (current permit id required) =="
curl -fsS -X POST "$API/jobs/$JOB/move-sources" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n --arg p "$PERMIT_ID" '{permit_id:$p}')" | jq .
for f in snapshot retired kept; do
  test ! -e "$WORK/$f.bin" || { echo "source $f.bin still present"; exit 1; }
done

echo "== 6. fetch archived slots by permit and compare bytes =="
for slot in "${RESCUE[@]}"; do
  curl -fsS "$API/jobs/$JOB/slots/$slot" -o "$WORK/fetched-$slot.bin"
  expected=$(jq -r --arg s "$slot" '.expected_sha256[$s]' "$WORK/expected.json")
  actual=$(python3 -I -c "import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],'rb').read()).hexdigest())" "$WORK/fetched-$slot.bin")
  if [ "$expected" != "$actual" ]; then
    echo "slot $slot MISMATCH: expected $expected got $actual"; exit 1
  fi
  bytes=$(wc -c < "$WORK/fetched-$slot.bin")
  echo "slot $slot: $bytes bytes sha256=$actual OK"
done

echo "== demo complete =="

# ---------------------------------------------------------------------------
# Permit withdrawal and re-issue walk-through on a separate job.
# ---------------------------------------------------------------------------
LC_JOB="${JOB}-lifecycle"
LC_WORK="$WORK/lifecycle"
echo "== 7. permit withdrawal / re-issue lifecycle (job: $LC_JOB) =="
mkdir -p "$LC_WORK"
python3 -I "$SEED" "$LC_WORK" >/dev/null
LC_QUOTA=$(( ${#RESCUE[@]} * SLOT_SIZE ))

curl -fsS -X POST "$API/jobs" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n \
      --arg job "$LC_JOB" \
      --arg snap "$LC_WORK/snapshot.bin" \
      --arg ret "$LC_WORK/retired.bin" \
      --arg kept "$LC_WORK/kept.bin" \
      --argjson quota "$LC_QUOTA" \
      '{job_id:$job, snapshot_path:$snap, retired_path:$ret, kept_path:$kept, quota_bytes:$quota}')" \
  >/dev/null
curl -fsS -X POST "$API/jobs/$LC_JOB/preserve" >/dev/null
FIRST_PERMIT=$(curl -fsS -X POST "$API/jobs/$LC_JOB/permit" | jq -r '.permit_id')
echo "first permit issued: $FIRST_PERMIT"

echo "-- 7a. move without the correct permit id is rejected (409)"
curl -sS -o "$LC_WORK/err.json" -w "http=%{http_code}\n" \
  -X POST "$API/jobs/$LC_JOB/move-sources" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n --arg p "0000000000000000000000000000000000000000000000000000000000000000" '{permit_id:$p}')"
jq '.detail' "$LC_WORK/err.json"

echo "-- 7b. withdraw the current permit before any move started"
curl -fsS -X POST "$API/jobs/$LC_JOB/withdraw" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n --arg p "$FIRST_PERMIT" '{permit_id:$p}')" \
  | jq '{permit_id, generation, status}'

echo "-- 7c. a move request that arrived but never registered is now blocked"
curl -sS -o "$LC_WORK/err2.json" -w "http=%{http_code}\n" \
  -X POST "$API/jobs/$LC_JOB/move-sources" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n --arg p "$FIRST_PERMIT" '{permit_id:$p}')"
jq '.detail' "$LC_WORK/err2.json"
test -e "$LC_WORK/retired.bin" || { echo "source must not have moved"; exit 1; }

echo "-- 7d. the slot fetch interface still serves archived bytes"
curl -fsS "$API/jobs/$LC_JOB/slots/${RESCUE[0]}" -o "$LC_WORK/fetch.bin"
echo "fetched slot ${RESCUE[0]}: $(wc -c < "$LC_WORK/fetch.bin") bytes"

echo "-- 7e. re-issue after full read-back verification; old id is superseded"
SECOND_PERMIT=$(curl -fsS -X POST "$API/jobs/$LC_JOB/permit" | tee "$LC_WORK/permit2.json" | jq -r '.permit_id')
jq '{permit_id, generation, status}' "$LC_WORK/permit2.json"
test "$SECOND_PERMIT" != "$FIRST_PERMIT" || { echo "permit id must change"; exit 1; }

echo "-- 7f. the old permit id can neither move nor withdraw (409 stale_permit)"
curl -sS -o "$LC_WORK/err3.json" -w "move-with-old     http=%{http_code}\n" \
  -X POST "$API/jobs/$LC_JOB/move-sources" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n --arg p "$FIRST_PERMIT" '{permit_id:$p}')"
jq '.detail.error' "$LC_WORK/err3.json"
curl -sS -o "$LC_WORK/err4.json" -w "withdraw-with-old http=%{http_code}\n" \
  -X POST "$API/jobs/$LC_JOB/withdraw" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n --arg p "$FIRST_PERMIT" '{permit_id:$p}')"
jq '.detail.error' "$LC_WORK/err4.json"

echo "-- 7g. the new permit authorizes the move"
curl -fsS -X POST "$API/jobs/$LC_JOB/move-sources" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n --arg p "$SECOND_PERMIT" '{permit_id:$p}')" \
  | jq '{status, moved}'

echo "-- 7h. withdrawing after the move started conflicts with the reason"
curl -sS -o "$LC_WORK/err5.json" -w "http=%{http_code}\n" \
  -X POST "$API/jobs/$LC_JOB/withdraw" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n --arg p "$SECOND_PERMIT" '{permit_id:$p}')"
jq '.detail' "$LC_WORK/err5.json"

echo "== lifecycle demo complete =="
