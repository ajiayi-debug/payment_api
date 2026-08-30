#!/usr/bin/env bash
#
# End-to-end walkthrough of the Fees API against a locally running instance.
#
# Prerequisites, in two other terminals:
#   temporal server start-dev
#   encore run
#
# Usage: ./scripts/demo.sh [api-base-url]

set -euo pipefail

API="${1:-http://127.0.0.1:4000}"
STAMP="$(date +%s)"
CUST="demo-cust-$STAMP"
BILL="demo-bill-$STAMP"

bold()  { printf '\n\033[1m%s\033[0m\n' "$*"; }
note()  { printf '\033[2m%s\033[0m\n' "$*"; }
pretty() { python3 -m json.tool 2>/dev/null || cat; }

post() {
  local path="$1" body="${2:-}" out status
  out=$(curl -s -w '\n%{http_code}' -X POST "$API$path" \
    -H 'Content-Type: application/json' ${body:+-d "$body"})
  status="${out##*$'\n'}"
  printf '%s\n' "${out%$'\n'*}" | pretty
  printf '   → HTTP %s\n' "$status"
}

get() { curl -s "$API$1" | pretty; }

bold "1. Create a customer"
note "A customer is a plain DB row, not a workflow. It carries the sub-cent"
note "remainder that has to survive between bills."
post "/customers" "{\"customer_id\":\"$CUST\"}"

bold "2. Create a bill — starts a Temporal workflow for the fee period"
post "/bills" "{\"bill_id\":\"$BILL\",\"customer_id\":\"$CUST\",\"period_duration\":\"1h\"}"

bold "3. Accrue line items in two currencies"
note "Nothing is converted here. Each item is recorded in the currency it"
note "arrived in and added to that currency's exact subtotal."
post "/bills/$BILL/line-items" \
  '{"description":"API calls (August)","amount_minor":1250,"currency":"USD","idempotency_key":"item-1"}'
post "/bills/$BILL/line-items" \
  '{"description":"Wire transfer fee","amount_minor":10000,"currency":"GEL","idempotency_key":"item-2"}'
post "/bills/$BILL/line-items" \
  '{"description":"Support plan","amount_minor":750,"currency":"USD","idempotency_key":"item-3"}'

bold "4. Replay item-1 with the same idempotency key — must not charge twice"
post "/bills/$BILL/line-items" \
  '{"description":"API calls (August)","amount_minor":1250,"currency":"USD","idempotency_key":"item-1"}'

bold "5. Read the bill — exact subtotals from a Temporal Query"
note "grand_total is converted at read time (once per currency, not per item)."
note "It excludes the carried remainder: reading a bill must not consume it."
get "/bills/$BILL"

bold "6. Same bill with the grand total expressed in GEL"
note "A presentation-time projection. The subtotals do not change."
get "/bills/$BILL?display_currency=GEL"

bold "7. Reject a line item in an unsupported currency"
post "/bills/$BILL/line-items" '{"description":"Euro fee","amount_minor":100,"currency":"EUR"}'

bold "8. Close the bill — converts once per currency, then settles"
note "Rounding to whole cents happens exactly once, here, after the carried"
note "remainder is folded in. The leftover fraction is carried to the next bill."
post "/bills/$BILL/close" '{}'

bold "9. Requirement 4: adding to a closed bill is rejected"
post "/bills/$BILL/line-items" '{"description":"Sneaky late fee","amount_minor":99999,"currency":"USD"}'

bold "10. Closing an already-closed bill is a conflict"
post "/bills/$BILL/close" '{}'

# --------------------------------------------------------------------------
# The part that motivated the per-currency ledger and the remainder carry.
# --------------------------------------------------------------------------

bold "11. Sub-cent accrual: three bills, one tetri each"
note "One tetri is worth ~0.0037 USD — less than a whole cent. Converting and"
note "rounding per line item would charge 0.00 every time and lose the money."
note "Instead the fraction is carried, and eventually becomes a real cent."
printf '\n%-10s %12s %12s %12s %12s\n' "bill" "gross(µUSD)" "carried-in" "CHARGED" "carry-out"
for n in 1 2 3; do
  micro="$BILL-micro-$n"
  curl -s -o /dev/null -X POST "$API/bills" -H 'Content-Type: application/json' \
    -d "{\"bill_id\":\"$micro\",\"customer_id\":\"$CUST\",\"period_duration\":\"1h\"}"
  curl -s -o /dev/null -X POST "$API/bills/$micro/line-items" -H 'Content-Type: application/json' \
    -d '{"description":"single tetri","amount_minor":1,"currency":"GEL"}'
  curl -s -X POST "$API/bills/$micro/close" -H 'Content-Type: application/json' -d '{}' \
  | python3 -c "
import sys, json
d = json.load(sys.stdin); s = d['settlement']
print('%-10s %12d %12d %12s %12d' % (
    'micro-$n', s['gross_micros'], s['remainder_applied_micros'],
    s['chargeable']['display'] + ' USD', s['carried_remainder_micros']))
"
done

bold "12. The customer's carried balance"
get "/customers/$CUST"

bold "13. Closed bills for this customer, from the Postgres archive"
note 'Check the "source" field on a closed bill: it reads from the completed'
note 'workflow while that is still in Temporal retention, and from the archive'
note "once it ages out. Try: temporal workflow delete --workflow-id bill-$BILL --yes"
get "/bills?customer_id=$CUST"

bold "Done. customer=$CUST  bill=$BILL"
