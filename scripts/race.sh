#!/usr/bin/env bash
#
# Tries to break the Fees API by racing two independent server instances
# against the same bill, the same customer, and the same workflow.
#
# Prerequisites — four terminals:
#   temporal server start-dev
#   encore run --port 4000
#   encore run --port 4001 --browser=never
#   ./scripts/race.sh
#
# Both instances share one Temporal cluster and one Postgres, so this is the
# same shape as two replicas behind a load balancer. Every scenario below
# asserts a conservation invariant: something that must hold no matter how the
# requests interleave.

set -uo pipefail

A="${A_URL:-http://127.0.0.1:4000}"
B="${B_URL:-http://127.0.0.1:4001}"
CONC="${CONC:-40}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

pass=0; fail=0

# Every curl carries --max-time: if an instance dies mid-run (two local Encore
# instances share one daemon, so killing one can take the other down), an
# untimed curl would hang the entire harness rather than failing its check.
bold() { printf '\n\033[1m%s\033[0m\n' "$*"; }
ok()   { printf '  \033[32mPASS\033[0m  %s\n' "$*"; pass=$((pass+1)); }
bad()  { printf '  \033[31mFAIL\033[0m  %s\n' "$*"; fail=$((fail+1)); }
info() { printf '        %s\n' "$*"; }

# jget '<python expr over d>' — reads JSON on stdin, prints the value.
jget() {
  python3 -c '
import sys, json
d = json.load(sys.stdin)
try:
    print(eval(sys.argv[1]))
except Exception:
    print("ERR")
' "$1"
}

new_customer() {
  local c="race-cust-$RANDOM-$RANDOM"
  curl -s --max-time 30 -o /dev/null -X POST "$A/customers" \
    -H 'Content-Type: application/json' -d "{\"customer_id\":\"$c\"}"
  echo "$c"
}

new_bill() {  # $1 customer, $2 bill id, $3 period
  curl -s --max-time 30 -o /dev/null -X POST "$A/bills" -H 'Content-Type: application/json' \
    -d "{\"bill_id\":\"$2\",\"customer_id\":\"$1\",\"period_duration\":\"$3\"}"
}

# fire N requests across BOTH servers at once, printing one status code per line
race_adds() {  # $1 bill, $2 count, $3 amount_minor, $4 currency
  local bill="$1" n="$2" amt="$3" cur="$4"
  seq 1 "$n" | xargs -P "$CONC" -I{} bash -c '
    i="$1"; bill="$2"; amt="$3"; cur="$4"; a="$5"; b="$6"
    if [ $((i % 2)) -eq 0 ]; then url="$a"; else url="$b"; fi
    curl -s --max-time 30 -o /dev/null -w "%{http_code}\n" -X POST "$url/bills/$bill/line-items" \
      -H "Content-Type: application/json" \
      -d "{\"description\":\"race $i\",\"amount_minor\":$amt,\"currency\":\"$cur\",\"idempotency_key\":\"race-$i\"}"
  ' _ {} "$bill" "$amt" "$cur" "$A" "$B"
}

# ---------------------------------------------------------------------------
# Preflight.
#
# Every scenario here needs BOTH instances. Without the check the harness still
# runs and still prints results, but they are meaningless: requests to a dead
# port return 000, and "one close won, the other was refused (200/000)" reads
# like a pass when in truth only one server ever took part. A concurrency
# harness that cannot tell "refused" from "nobody listening" is worse than no
# harness, so this fails loudly instead.
# ---------------------------------------------------------------------------
preflight() {
  local bad=0 code
  for url in "$A" "$B"; do
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$url/bills" 2>/dev/null)
    if [ "$code" != "200" ]; then
      printf '\033[31mnot reachable:\033[0m %s (HTTP %s)\n' "$url" "$code"
      bad=1
    else
      printf '  reachable: %s\n' "$url"
    fi
  done
  if [ "$bad" = "1" ]; then
    cat <<'MSG'

This harness races two independent instances against one Temporal cluster and
one database. Start both, then re-run:

  docker compose up -d                       # Temporal
  encore run --port 4000                     # instance A
  encore run --port 4001 --browser=never     # instance B

MSG
    exit 2
  fi
  # both instances must also be polling the same task queue
  local pollers
  pollers=$(temporal task-queue describe --task-queue fees-bill-task-queue 2>/dev/null \
            | grep -c "workflow  ")
  if [ "${pollers:-0}" -lt 2 ]; then
    printf '\033[33mwarning:\033[0m only %s workflow poller(s) on the task queue; expected 2\n' "${pollers:-0}"
  else
    printf '  %s workflow pollers on the shared task queue\n' "$pollers"
  fi
  echo
}

preflight

# ---------------------------------------------------------------------------
bold "1. Lost update — 200 concurrent line items across both servers"
info "Every accepted line item must appear in the subtotal. If two servers"
info "could read-modify-write a shared total, some would vanish."

CUST=$(new_customer); BILL="race-lost-$RANDOM"
new_bill "$CUST" "$BILL" "10m"

race_adds "$BILL" 200 7 USD > "$TMP/s1.txt"
accepted=$(grep -c '^200$' "$TMP/s1.txt")
other=$(grep -vc '^200$' "$TMP/s1.txt")

state=$(curl -s --max-time 30 "$A/bills/$BILL")
subtotal=$(echo "$state" | jget 'd["subtotals"]["USD"]["amount"]')
items=$(echo "$state" | jget 'd["line_item_count"]')

info "accepted=$accepted  rejected/other=$other  subtotal=${subtotal}¢  line_items=$items"
if [ "$subtotal" = "$((accepted * 7))" ] && [ "$items" = "$accepted" ]; then
  ok "subtotal == accepted x 7, and every accepted item is on the bill"
else
  bad "expected subtotal $((accepted * 7)) and $accepted items, got $subtotal and $items"
fi

# ---------------------------------------------------------------------------
bold "2. Add racing close — writes must not land on a closed bill"
info "A close is fired from server B while server A is still adding. Every"
info "request must be unambiguously accepted or rejected — never half-applied."

CUST=$(new_customer); BILL="race-close-$RANDOM"
new_bill "$CUST" "$BILL" "10m"

( race_adds "$BILL" 120 5 USD > "$TMP/s2.txt" ) &
ADDS=$!
sleep 0.35
close_code=$(curl -s --max-time 30 -o "$TMP/close2.json" -w '%{http_code}' -X POST "$B/bills/$BILL/close" \
  -H 'Content-Type: application/json' -d '{}')
wait $ADDS

acc2=$(grep -c '^200$' "$TMP/s2.txt")
rej2=$(grep -c '^409$' "$TMP/s2.txt")
oth2=$(grep -vcE '^(200|409)$' "$TMP/s2.txt")
charged=$(jget 'd["settlement"]["chargeable"]["amount"]' < "$TMP/close2.json")
inv_items=$(jget 'd["line_item_count"]' < "$TMP/close2.json")

info "close=$close_code  accepted=$acc2  rejected409=$rej2  unexpected=$oth2"
info "invoice: ${charged}¢ over $inv_items line items"
if [ "$oth2" = "0" ] && [ "$charged" = "$((acc2 * 5))" ] && [ "$inv_items" = "$acc2" ]; then
  ok "every 200 is on the invoice, every 409 is not, nothing in between"
else
  bad "expected ${acc2} items totalling $((acc2 * 5))¢, got $inv_items items / ${charged}¢ (unexpected=$oth2)"
fi

# ---------------------------------------------------------------------------
bold "3. Double close — two servers close the same bill simultaneously"
info "Exactly one invoice may be produced. Two would mean charging twice."

CUST=$(new_customer); BILL="race-dbl-$RANDOM"
new_bill "$CUST" "$BILL" "10m"
curl -s --max-time 30 -o /dev/null -X POST "$A/bills/$BILL/line-items" -H 'Content-Type: application/json' \
  -d '{"description":"fee","amount_minor":1234,"currency":"USD"}'

curl -s --max-time 30 -o "$TMP/c3a.json" -w '%{http_code}\n' -X POST "$A/bills/$BILL/close" \
  -H 'Content-Type: application/json' -d '{}' > "$TMP/c3a.code" &
curl -s --max-time 30 -o "$TMP/c3b.json" -w '%{http_code}\n' -X POST "$B/bills/$BILL/close" \
  -H 'Content-Type: application/json' -d '{}' > "$TMP/c3b.code" &
wait

ca=$(cat "$TMP/c3a.code"); cb=$(cat "$TMP/c3b.code")
archived=$(curl -s --max-time 30 "$A/bills?customer_id=$CUST" | jget 'len(d["bills"])')

# Both closes may legitimately return 200. Two closes arriving in the same
# workflow task both pass validation — a Temporal validator may not mutate
# state, so the second cannot be rejected at admission — and the workflow
# converges them onto a single settlement rather than running two.
#
# So the invariant is not "one winner". It is: the customer is charged once,
# and every caller is handed the *same* invoice. A second close issued after
# the first has completed still gets a 409.
inv_a=$(jget 'str(d["settlement"]["chargeable"]["amount"])+"@"+d["closed_at"]' < "$TMP/c3a.json" 2>/dev/null)
inv_b=$(jget 'str(d["settlement"]["chargeable"]["amount"])+"@"+d["closed_at"]' < "$TMP/c3b.json" 2>/dev/null)

info "A=$ca  B=$cb  archived_rows=$archived"
info "invoice A: $inv_a"
info "invoice B: $inv_b"

if [ "$archived" = "1" ]; then
  ok "charged exactly once — one invoice archived"
else
  bad "expected exactly 1 archived bill, got $archived"
fi

if [ "$ca" = "200" ] && [ "$cb" = "200" ]; then
  if [ "$inv_a" = "$inv_b" ]; then
    ok "both closes converged on the identical invoice"
  else
    bad "concurrent closes returned different invoices: [$inv_a] vs [$inv_b]"
  fi
elif { [ "$ca" = "200" ] && [ "$cb" = "409" ]; } || { [ "$cb" = "200" ] && [ "$ca" = "409" ]; }; then
  ok "one close won, the other was refused ($ca/$cb)"
else
  # 000 means the request never reached a server; that is a broken harness,
  # not a refused close, and must never be reported as a pass.
  bad "expected one 200 and one 409" "200/409 in some order" "A=$ca B=$cb"
fi

# and a close issued strictly after the first is a conflict
late=$(curl -s --max-time 30 -o /dev/null -w '%{http_code}' -X POST "$A/bills/$BILL/close" \
       -H 'Content-Type: application/json' -d '{}')
if [ "$late" = "409" ]; then
  ok "a sequential close after settlement is a conflict"
else
  bad "expected 409 for a late close, got $late"
fi

# ---------------------------------------------------------------------------
bold "4. Duplicate create — both servers open the same bill ID at once"
info "Temporal must create exactly one workflow run. (The API's 409 is"
info "best-effort under a true tie — see Known Gaps in the README.)"

CUST=$(new_customer); BILL="race-dup-$RANDOM"
curl -s --max-time 30 -o /dev/null -w '%{http_code}\n' -X POST "$A/bills" -H 'Content-Type: application/json' \
  -d "{\"bill_id\":\"$BILL\",\"customer_id\":\"$CUST\",\"period_duration\":\"10m\"}" > "$TMP/d4a" &
curl -s --max-time 30 -o /dev/null -w '%{http_code}\n' -X POST "$B/bills" -H 'Content-Type: application/json' \
  -d "{\"bill_id\":\"$BILL\",\"customer_id\":\"$CUST\",\"period_duration\":\"10m\"}" > "$TMP/d4b" &
wait
da=$(cat "$TMP/d4a"); db=$(cat "$TMP/d4b")
runs=$(temporal workflow list --query "WorkflowId='bill-$BILL'" -o json 2>/dev/null \
       | python3 -c 'import sys,json;print(len(json.load(sys.stdin)))' 2>/dev/null || echo "?")

info "A=$da  B=$db  workflow_runs=$runs"
if [ "$runs" = "1" ]; then
  ok "exactly one workflow run exists — no bill was reset or duplicated"
else
  bad "expected exactly 1 workflow run, found $runs"
fi
if [ "$da" = "200" ] && [ "$db" = "200" ]; then
  info "note: both returned 200 — the documented best-effort gap. Data is intact."
fi

# ---------------------------------------------------------------------------
bold "5. Remainder conservation — two bills, one customer, closed at once"
info "The sub-cent remainder is a read-modify-write on a shared customer row."
info "Nothing may be created or destroyed: accrued == billed + carried."

CUST=$(new_customer)

# Seed a non-zero carried balance first, so the two racing closes actually have
# a shared remainder to fight over. Without this both would read zero and the
# scenario would prove nothing.
SEED="race-rem-seed-$RANDOM"
new_bill "$CUST" "$SEED" "10m"
curl -s --max-time 30 -o /dev/null -X POST "$A/bills/$SEED/line-items" -H 'Content-Type: application/json' \
  -d '{"description":"seed tetri","amount_minor":1,"currency":"GEL"}'
curl -s --max-time 30 -o "$TMP/seed.json" -X POST "$A/bills/$SEED/close" -H 'Content-Type: application/json' -d '{}'
seed_carry=$(jget 'd["settlement"]["carried_remainder_micros"]' < "$TMP/seed.json")
info "seeded carried balance: $seed_carry µUSD"

B1="race-rem-a-$RANDOM"; B2="race-rem-b-$RANDOM"
new_bill "$CUST" "$B1" "10m"; new_bill "$CUST" "$B2" "10m"
# 1 tetri each: both bills are worth a fraction of a cent on their own.
curl -s --max-time 30 -o /dev/null -X POST "$A/bills/$B1/line-items" -H 'Content-Type: application/json' \
  -d '{"description":"tetri","amount_minor":1,"currency":"GEL"}'
curl -s --max-time 30 -o /dev/null -X POST "$B/bills/$B2/line-items" -H 'Content-Type: application/json' \
  -d '{"description":"tetri","amount_minor":1,"currency":"GEL"}'

curl -s --max-time 30 -o "$TMP/r1.json" -X POST "$A/bills/$B1/close" -H 'Content-Type: application/json' -d '{}' &
curl -s --max-time 30 -o "$TMP/r2.json" -X POST "$B/bills/$B2/close" -H 'Content-Type: application/json' -d '{}' &
wait

g1=$(jget 'd["settlement"]["gross_micros"]' < "$TMP/r1.json")
g2=$(jget 'd["settlement"]["gross_micros"]' < "$TMP/r2.json")
c1=$(jget 'd["settlement"]["chargeable"]["amount"]' < "$TMP/r1.json")
c2=$(jget 'd["settlement"]["chargeable"]["amount"]' < "$TMP/r2.json")
a1=$(jget 'd["settlement"]["remainder_applied_micros"]' < "$TMP/r1.json")
a2=$(jget 'd["settlement"]["remainder_applied_micros"]' < "$TMP/r2.json")
final=$(curl -s --max-time 30 "$A/customers/$CUST" | jget 'd["remainder_micros_usd"]')

info "bill1: gross=$g1 applied=$a1 charged=${c1}¢"
info "bill2: gross=$g2 applied=$a2 charged=${c2}¢"
info "customer carried balance now: $final µUSD"

accrued=$((g1 + g2 + seed_carry))
settled=$(( (c1 + c2) * 10000 + final ))
info "accrued=$accrued  vs  billed+carried=$settled"
if [ "$accrued" = "$settled" ]; then
  ok "value conserved — the shared customer row survived a simultaneous close"
else
  bad "value LEAKED: accrued $accrued but billed+carried $settled (diff $((accrued - settled)))"
fi
# The two closes must serialize on the customer row, not both read the same
# stale balance. Applied values therefore CHAIN rather than partition: whichever
# close ran first applies the seed, and the second applies what the first left
# behind. So exactly one of them should equal the seed.
#
# Under a lost update both would have read the seed and applied it twice.
if [ "$a1" = "$a2" ]; then
  bad "both closes applied $a1 µUSD — they read the same balance (lost update)"
elif [ "$a1" = "$seed_carry" ] || [ "$a2" = "$seed_carry" ]; then
  ok "the closes serialized: one applied the seed, the other applied its carry-out"
else
  bad "neither close applied the seeded $seed_carry µUSD (a1=$a1, a2=$a2)"
fi

# ---------------------------------------------------------------------------
printf '\n\033[1m%s\033[0m\n' "$pass passed, $fail failed"
[ "$fail" -eq 0 ] || exit 1
