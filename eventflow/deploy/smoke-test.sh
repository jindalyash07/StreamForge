#!/usr/bin/env bash
# End-to-end check against a running deployment: places one order that should be paid and
# one that should be declined, waits for each to reach its final status through Kafka, and
# prints the analytics totals.
#
#   bash deploy/smoke-test.sh https://203-0-113-7.sslip.io
set -euo pipefail

BASE_URL="${1:?usage: smoke-test.sh <base-url>}"
BASE_URL="${BASE_URL%/}"

json_field() { python3 -c "import json,sys; print(json.load(sys.stdin)[sys.argv[1]])" "$1"; }

place_and_wait() {
  local label=$1 amount=$2 expected=$3
  local correlation="smoke-$(date +%s)-$RANDOM"
  local order_id status
  order_id=$(curl -fsS -X POST "$BASE_URL/orders" \
    -H "Content-Type: application/json" -H "X-Correlation-ID: $correlation" \
    -d "{\"customer_name\":\"Smoke test\",\"product_name\":\"$label\",\"amount\":$amount}" | json_field order_id)
  for _ in $(seq 1 30); do
    status=$(curl -fsS "$BASE_URL/orders/$order_id" | json_field status)
    if [ "$status" != "created" ]; then break; fi
    sleep 1
  done
  if [ "$status" = "$expected" ]; then
    echo "PASS  $label: order $order_id is $status (correlation $correlation)"
  else
    echo "FAIL  $label: order $order_id is '$status', expected '$expected'" >&2
    return 1
  fi
}

echo "Checking $BASE_URL"
curl -fsS "$BASE_URL/health" >/dev/null && echo "PASS  /health"
place_and_wait "Paid order" 4999 paid
place_and_wait "Declined order" 250000 payment_failed
echo "Totals: $(curl -fsS "$BASE_URL/analytics/summary")"
