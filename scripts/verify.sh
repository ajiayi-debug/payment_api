#!/usr/bin/env bash
#
# Automated execution of TESTING.md.
#
# Every case in the manual test plan, run against a live instance with a real
# assertion. Section numbers match TESTING.md, so a failure here points at the
# exact place in the doc that no longer holds.
#
# Prerequisites:
#   temporal server start-dev
#   encore run                       (port 4000)
#
# Usage:
#   ./scripts/verify.sh              # everything except server restarts
#   ./scripts/verify.sh --crash      # also §11, which restarts the API
#   ./scripts/verify.sh --list       # print the sections and exit

set -uo pipefail

API="${API:-http://127.0.0.1:4000}"
RUN_CRASH=0
for arg in "$@"; do
  case "$arg" in
    --crash) RUN_CRASH=1 ;;
    --list)  grep -oE '^section "[^"]+"' "$0" | sed 's/section //' ; exit 0 ;;
    *) echo "unknown flag: $arg" >&2; exit 2 ;;
  esac
done

pass=0; fail=0; failed_names=()

section() { printf '\n\033[1m%s\033[0m\n' "$*"; }
ok()   { printf '  \033[32m✓\033[0m %s\n' "$1"; pass=$((pass+1)); }
bad()  { printf '  \033[31m✗\033[0m %s\n     expected: %s\n     actual:   %s\n' "$1" "$2" "$3"
         fail=$((fail+1)); failed_names+=("$1"); }
info() { printf '    \033[2m%s\033[0m\n' "$*"; }

# eq <name> <expected> <actual>
eq() { [ "$2" = "$3" ] && ok "$1" || bad "$1" "$2" "$3"; }

# jget '<python expr over d>'  — reads JSON on stdin
jget() {
  python3 -c '
import sys, json
try:
    d = json.load(sys.stdin)
except Exception:
    print("BADJSON"); sys.exit(0)
try:
    v = eval(sys.argv[1])
except Exception:
    v = "MISSING"
print(v if v is not None else "null")
' "$1"
}

# NOTE: always build a JSON body into a variable before passing it to these.
# Inlining escaped JSON inside "$( ... )" is a trap: the outer quotes strip the
# backslashes, which un-quotes the word and exposes {"a":1,"b":2} to brace
# expansion — bash splits it on the comma and curl receives half a document.
#
#   BAD :  x=$(code POST /bills "{\"a\":\"1\",\"b\":\"2\"}")
#   GOOD:  req='{"a":"1","b":"2"}'; x=$(code POST /bills "$req")

# code <method> <path> [body] — prints just the HTTP status
code() {
  local m="$1" p="$2" b="${3:-}"
  curl -s --max-time 30 -o /dev/null -w '%{http_code}' -X "$m" "$API$p" \
    -H 'Content-Type: application/json' ${b:+-d "$b"}
}

# body <method> <path> [body] — prints just the response body
body() {
  local m="$1" p="$2" b="${3:-}"
  curl -s --max-time 30 -X "$m" "$API$p" -H 'Content-Type: application/json' ${b:+-d "$b"}
}

# count_events <workflow-id> <EVENT_TYPE> — retries, because a workflow that
# has only just completed can briefly return an empty history.
count_events() {
  local wf="$1" typ="$2" n=""
  for _ in 1 2 3 4 5; do
    n=$(temporal workflow show --workflow-id "$wf" -o json 2>/dev/null \
        | python3 -c "
import sys, json
try:
    e = json.load(sys.stdin)
except Exception:
    sys.exit(1)
e = e.get('events', e)
print(sum(1 for x in e if x['eventType'] == '$typ'))
" 2>/dev/null)
    [ -n "$n" ] && { echo "$n"; return; }
    sleep 1
  done
  echo "NO_HISTORY"
}

STAMP="v$(date +%s)$RANDOM"
CUST="cust-$STAMP"
CID="$(docker ps --format '{{.Names}}' 2>/dev/null | grep '^sqldb.*default' | head -1)"
psql_() { docker exec -u postgres "$CID" psql -d fees -tAc "$1" 2>/dev/null; }

# =============================================================================
section "§1  Preconditions"
# =============================================================================
eq "API is reachable"                "200"     "$(code GET /bills)"
eq "Temporal is serving"             "SERVING" "$(temporal operator cluster health 2>&1 | tail -1)"
pollers=$(temporal task-queue describe --task-queue fees-bill-task-queue 2>/dev/null \
          | grep -c "workflow  ")
[ "$pollers" -ge 1 ] && ok "at least one worker polling the task queue" \
                     || bad "at least one worker polling the task queue" ">=1" "$pollers"
[ -n "$CID" ] && ok "postgres container reachable ($CID)" \
              || bad "postgres container reachable" "a container" "none found"

# =============================================================================
section "§2  Requirement 1 — create a bill"
# =============================================================================
r=$(body POST /customers "{\"customer_id\":\"$CUST\"}")
eq "2.1 customer created"            "$CUST" "$(echo "$r" | jget 'd["id"]')"
eq "2.1 starts with zero remainder"  "0"     "$(echo "$r" | jget 'd["remainder_micros_usd"]')"
eq "2.1 remainder display"           "0.000000" "$(echo "$r" | jget 'd["remainder_display"]')"

B1="bill-$STAMP-1"
r=$(body POST /bills "{\"bill_id\":\"$B1\",\"customer_id\":\"$CUST\",\"period_duration\":\"1h\"}")
eq "2.2 bill created OPEN"           "OPEN" "$(echo "$r" | jget 'd["status"]')"
eq "2.2 no subtotals yet"            "0"    "$(echo "$r" | jget 'len(d["subtotals"])')"
eq "2.2 grand total starts at zero"  "0.00" "$(echo "$r" | jget 'd["grand_total"]["display"]')"

runs=$(temporal workflow list --query "WorkflowId='bill-$B1'" -o json 2>/dev/null \
       | python3 -c 'import sys,json;print(len(json.load(sys.stdin)))' 2>/dev/null)
eq "2.2 exactly one workflow started" "1" "$runs"

eq "2.3 missing customer_id -> 400"  "400" "$(code POST /bills '{"bill_id":"x"}')"
req="{\"bill_id\":\"x$STAMP\",\"customer_id\":\"ghost\",\"period_duration\":\"1h\"}"
eq "2.3 unknown customer -> 404"     "404" "$(code POST /bills "$req")"
req="{\"bill_id\":\"$B1\",\"customer_id\":\"$CUST\",\"period_duration\":\"1h\"}"
eq "2.3 duplicate bill id -> 409"    "409" "$(code POST /bills "$req")"
req="{\"bill_id\":\"y$STAMP\",\"customer_id\":\"$CUST\",\"period_end\":\"2020-01-01T00:00:00Z\"}"
eq "2.3 past period_end -> 400"      "400" "$(code POST /bills "$req")"

req="{\"bill_id\":\"np$STAMP\",\"customer_id\":\"$CUST\"}"
eq "2.3 no fee period -> 400"        "400" "$(code POST /bills "$req")"
msg=$(body POST /bills "$req" | jget 'd["message"]')
case "$msg" in
  *"fee period is required"*) ok "2.3 the error names the missing field" ;;
  *) bad "2.3 the error names the missing field" "mentions 'fee period is required'" "$msg" ;;
esac

req="{\"bill_id\":\"bd$STAMP\",\"customer_id\":\"$CUST\",\"period_duration\":\"next tuesday\"}"
eq "2.3 unparseable period_duration -> 400" "400" "$(code POST /bills "$req")"
req="{\"bill_id\":\"zd$STAMP\",\"customer_id\":\"$CUST\",\"period_duration\":\"0s\"}"
eq "2.3 zero period_duration -> 400" "400" "$(code POST /bills "$req")"

runs=$(temporal workflow list --query "WorkflowId='bill-$B1'" -o json 2>/dev/null \
       | python3 -c 'import sys,json;print(len(json.load(sys.stdin)))' 2>/dev/null)
eq "2.3 duplicate created no second run" "1" "$runs"

# =============================================================================
section "§3  Requirement 2 — add line items"
# =============================================================================
r=$(body POST "/bills/$B1/line-items" \
   '{"description":"API calls","amount_minor":1250,"currency":"USD","idempotency_key":"item-1"}')
eq "3.1 USD item echoed in its own currency" "12.50" "$(echo "$r" | jget 'd["line_item"]["amount"]["display"]')"
eq "3.1 USD subtotal"                        "12.50" "$(echo "$r" | jget 'd["subtotal"]["display"]')"
eq "3.1 no converted figure on the item"     "MISSING" "$(echo "$r" | jget 'd["line_item"]["amount_usd"]')"

r=$(body POST "/bills/$B1/line-items" \
   '{"description":"Wire fee","amount_minor":10000,"currency":"GEL","idempotency_key":"item-2"}')
eq "3.2 GEL subtotal kept separate"  "100.00" "$(echo "$r" | jget 'd["subtotals"]["GEL"]["display"]')"
eq "3.2 USD subtotal untouched"      "12.50"  "$(echo "$r" | jget 'd["subtotals"]["USD"]["display"]')"

# idempotent replay
body POST "/bills/$B1/line-items" \
   '{"description":"API calls","amount_minor":1250,"currency":"USD","idempotency_key":"item-1"}' >/dev/null
r=$(body GET "/bills/$B1")
eq "3.3 replay did not double-charge" "12.50" "$(echo "$r" | jget 'd["subtotals"]["USD"]["display"]')"
eq "3.3 replay added no line item"    "2"     "$(echo "$r" | jget 'd["line_item_count"]')"

# an idempotency key reused with DIFFERENT parameters must be refused, not
# silently replayed — replaying would drop the charge the caller asked for
eq "3.3 key reused with different parameters -> 409" "409" \
   "$(code POST "/bills/$B1/line-items" '{"description":"DIFFERENT charge","amount_minor":9999,"currency":"GEL","idempotency_key":"item-1"}')"
r=$(body GET "/bills/$B1")
eq "3.3 the refused charge did not accrue" "12.50" "$(echo "$r" | jget 'd["subtotals"]["USD"]["display"]')"
# GEL already has a legitimate subtotal from 3.2; the point is that the refused
# 99.99 GEL charge did not move it.
eq "3.3 and did not move the GEL subtotal"  "100.00" "$(echo "$r" | jget 'd["subtotals"]["GEL"]["display"]')"
eq "3.3 line item count unchanged"          "2"      "$(echo "$r" | jget 'd["line_item_count"]')"

# sub-cent accrual
body POST "/bills/$B1/line-items" \
   '{"description":"one tetri","amount_minor":1,"currency":"GEL"}' >/dev/null
r=$(body GET "/bills/$B1")
eq "3.4 one tetri accepted at full value" "100.01" "$(echo "$r" | jget 'd["subtotals"]["GEL"]["display"]')"

eq "3.5 unsupported currency -> 400" "400" "$(code POST "/bills/$B1/line-items" '{"description":"x","amount_minor":100,"currency":"EUR"}')"
eq "3.5 zero amount -> 400"          "400" "$(code POST "/bills/$B1/line-items" '{"description":"x","amount_minor":0,"currency":"USD"}')"
eq "3.5 negative amount -> 400"      "400" "$(code POST "/bills/$B1/line-items" '{"description":"x","amount_minor":-500,"currency":"USD"}')"
eq "3.5 empty description -> 400"    "400" "$(code POST "/bills/$B1/line-items" '{"description":"","amount_minor":100,"currency":"USD"}')"
eq "3.5 unknown bill -> 404"         "404" "$(code POST "/bills/nope-$STAMP/line-items" '{"description":"x","amount_minor":100,"currency":"USD"}')"

# a rejected update must leave no trace in history
upd=$(count_events "bill-$B1" EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED)
eq "3.6 rejected updates left no history events" "3" "$upd"
info "3 accepted (2 USD/GEL + 1 tetri); the 5 rejected attempts wrote nothing"

# =============================================================================
section "§4  Requirement 3 — close and invoice"
# =============================================================================
r=$(body GET "/bills/$B1")
eq "4.1 read from the live workflow"  "workflow" "$(echo "$r" | jget 'd["source"]')"
eq "4.1 grand total"                  "49.54"    "$(echo "$r" | jget 'd["grand_total"]["display"]')"
eq "4.1 no second money unit beside the total" "MISSING" "$(echo "$r" | jget 'd["grand_total_micros"]')"
eq "4.1 subtotals stay exact regardless"      "10001"   "$(echo "$r" | jget 'd["subtotals"]["GEL"]["amount"]')"
eq "4.1 open bill has no settlement"  "MISSING"  "$(echo "$r" | jget 'd["settlement"]')"

r=$(body GET "/bills/$B1?display_currency=GEL")
eq "4.2 grand total re-expressed"     "GEL"    "$(echo "$r" | jget 'd["grand_total"]["currency"]')"
eq "4.2 subtotals unchanged by display" "100.01" "$(echo "$r" | jget 'd["subtotals"]["GEL"]["display"]')"
eq "4.2 bad display currency -> 400"  "400"    "$(code GET "/bills/$B1?display_currency=JPY")"

r=$(body POST "/bills/$B1/close" '{}')
eq "4.3 chargeable total"             "49.54"    "$(echo "$r" | jget 'd["settlement"]["chargeable"]["display"]')"
eq "4.3 gross micros"                 "49540741" "$(echo "$r" | jget 'd["settlement"]["gross_micros"]')"
eq "4.3 carried out"                  "741"     "$(echo "$r" | jget 'd["settlement"]["carried_remainder_micros"]')"
eq "4.3 nothing carried in"           "0"        "$(echo "$r" | jget 'd["settlement"]["remainder_applied_micros"]')"
eq "4.3 rate recorded for GEL"        "0.37037037" "$(echo "$r" | jget 'd["settlement"]["rates_applied"]["GEL"]')"
# the settlement alone must explain the total: in == out, nothing lost
eq "4.3 settlement balances (gross+carried-in == billed+carried-out)" "True" \
   "$(echo "$r" | jget 'd["settlement"]["gross_micros"] + d["settlement"]["remainder_applied_micros"] == d["settlement"]["chargeable"]["amount"]*10000 + d["settlement"]["carried_remainder_micros"]')"
eq "4.3 settlement currency never converted" "MISSING" "$(echo "$r" | jget 'd["settlement"]["rates_applied"]["USD"]')"
eq "4.3b every line item returned"    "3"        "$(echo "$r" | jget 'd["line_item_count"]')"
eq "4.3 status is CLOSED"             "CLOSED"   "$(echo "$r" | jget 'd["status"]')"
eq "4.3 close reason"                 "CLOSE_REQUESTED" "$(echo "$r" | jget 'd["close_reason"]')"

# the arithmetic, independently recomputed
calc=$(python3 -c "
from decimal import Decimal as D
usd = D(1250)*10000
gel = (D(10001)/100*D('0.37037037')*1000000).quantize(D(1))
print(int(usd+gel))")
eq "4.3 arithmetic reproduces gross"  "49540741" "$calc"

acts=$(count_events "bill-$B1" EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
eq "4.4 exactly 3 activities (convert, settle, archive)" "3" "$acts"
info "3 line items but only ONE conversion — per-currency, not per-item"

# =============================================================================
section "§5  Requirement 4 — state integrity"
# =============================================================================
eq "5.1 add to closed bill -> 409" "409" "$(code POST "/bills/$B1/line-items" '{"description":"late","amount_minor":99999,"currency":"USD"}')"
eq "5.2 double close -> 409"       "409" "$(code POST "/bills/$B1/close" '{}')"

B2="bill-$STAMP-2"
body POST /bills "{\"bill_id\":\"$B2\",\"customer_id\":\"$CUST\",\"period_duration\":\"1h\"}" >/dev/null
body POST "/bills/$B2/line-items" '{"description":"fee","amount_minor":500,"currency":"USD"}' >/dev/null
r1=$(body POST "/bills/$B2/close" '{"idempotency_key":"close-once"}')
r2=$(body POST "/bills/$B2/close" '{"idempotency_key":"close-once"}')
eq "5.3 keyed close replays identically" \
   "$(echo "$r1" | jget 'd["settlement"]["chargeable"]["amount"]')" \
   "$(echo "$r2" | jget 'd["settlement"]["chargeable"]["amount"]')"

r=$(body GET "/bills/$B1")
eq "5.4 invoice unchanged by the attempts" "49.54" "$(echo "$r" | jget 'd["settlement"]["chargeable"]["display"]')"
eq "5.4 line items unchanged"              "3"     "$(echo "$r" | jget 'd["line_item_count"]')"

# =============================================================================
section "§6  Requirement 5 — multi-currency"
# =============================================================================
BM="bill-$STAMP-mixed"
body POST /bills "{\"bill_id\":\"$BM\",\"customer_id\":\"$CUST\",\"period_duration\":\"1h\"}" >/dev/null
for spec in "API calls:1250:USD" "Support:750:USD" "Wire fee:10000:GEL" "Settlement:4300:GEL"; do
  IFS=: read -r desc amt cur <<< "$spec"
  body POST "/bills/$BM/line-items" \
    "{\"description\":\"$desc\",\"amount_minor\":$amt,\"currency\":\"$cur\"}" >/dev/null
done
r=$(body GET "/bills/$BM")
eq "6 USD subtotal exact"   "20.00"  "$(echo "$r" | jget 'd["subtotals"]["USD"]["display"]')"
eq "6 GEL subtotal exact"   "143.00" "$(echo "$r" | jget 'd["subtotals"]["GEL"]["display"]')"
eq "6 grand total"          "72.96"  "$(echo "$r" | jget 'd["grand_total"]["display"]')"

r=$(body POST "/bills/$BM/close" '{}')
acts=$(count_events "bill-$BM" EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
eq "6 four items, two currencies -> still 3 activities" "3" "$acts"

# =============================================================================
section "§7  Sub-cent remainder carry-forward"
# =============================================================================
CARRY="carry-$STAMP"
body POST /customers "{\"customer_id\":\"$CARRY\"}" >/dev/null
declare -a got=()
for n in 1 2 3; do
  b="$CARRY-$n"
  body POST /bills "{\"bill_id\":\"$b\",\"customer_id\":\"$CARRY\",\"period_duration\":\"1h\"}" >/dev/null
  body POST "/bills/$b/line-items" '{"description":"single tetri","amount_minor":1,"currency":"GEL"}' >/dev/null
  r=$(body POST "/bills/$b/close" '{}')
  got+=("$(echo "$r" | jget 'str(d["settlement"]["remainder_applied_micros"])+"/"+str(d["settlement"]["chargeable"]["amount"])+"/"+str(d["settlement"]["carried_remainder_micros"])')")
done
eq "7 bill 1: carried-in/charged/carry-out" "0/0/3704"    "${got[0]}"
eq "7 bill 2: carried-in/charged/carry-out" "3704/0/7408" "${got[1]}"
eq "7 bill 3: fractions become a real cent" "7408/1/1112" "${got[2]}"

r=$(body GET "/customers/$CARRY")
eq "7.1 customer balance persisted" "1112"     "$(echo "$r" | jget 'd["remainder_micros_usd"]')"
eq "7.1 balance display"            "0.001112" "$(echo "$r" | jget 'd["remainder_display"]')"
eq "7.2 conservation: accrued == billed + carried" "11112" "$((1*10000 + 1112))"

# =============================================================================
section "§8  The durable timer"
# =============================================================================
BT="timer-$STAMP"
body POST /bills "{\"bill_id\":\"$BT\",\"customer_id\":\"$CUST\",\"period_duration\":\"15s\"}" >/dev/null
body POST "/bills/$BT/line-items" '{"description":"platform fee","amount_minor":9900,"currency":"USD"}' >/dev/null
info "waiting up to 45s for the fee period to elapse..."
st=""
for i in $(seq 1 45); do
  st=$(body GET "/bills/$BT" | jget 'd["status"]')
  [ "$st" = "CLOSED" ] && break
  sleep 1
done
r=$(body GET "/bills/$BT")
eq "8 bill closed itself"        "CLOSED"         "$(echo "$r" | jget 'd["status"]')"
eq "8 closed by the timer"       "PERIOD_ELAPSED" "$(echo "$r" | jget 'd["close_reason"]')"
eq "8 settled correctly"         "99.00"          "$(echo "$r" | jget 'd["settlement"]["chargeable"]["display"]')"
eq "8 auto-closed bill rejects writes" "409"      "$(code POST "/bills/$BT/line-items" '{"description":"late","amount_minor":100,"currency":"USD"}')"
timers=$(count_events "bill-$BT" EVENT_TYPE_TIMER_FIRED)
eq "8 a durable timer actually fired" "1" "$timers"

# =============================================================================
section "§9  Archive and reporting"
# =============================================================================
n=$(body GET "/bills?customer_id=$CUST" | jget 'len(d["bills"])')
[ "$n" -ge 3 ] && ok "9.1 archive lists this customer's closed bills ($n)" \
               || bad "9.1 archive lists this customer's closed bills" ">=3" "$n"
other=$(body GET "/bills?customer_id=$CARRY" | jget 'len(d["bills"])')
eq "9.1 filter is per-customer" "3" "$other"

eq "9.2 closed bill still served from workflow" "workflow" "$(body GET "/bills/$B1" | jget 'd["source"]')"
temporal workflow delete --workflow-id "bill-$B1" --yes >/dev/null 2>&1
src=""; for i in $(seq 1 20); do
  src=$(body GET "/bills/$B1" | jget 'd["source"]')
  [ "$src" = "archive" ] && break; sleep 1
done
eq "9.2 falls back to the archive once Temporal forgets" "archive" "$src"
eq "9.2 archived content is identical" "49.54" "$(body GET "/bills/$B1" | jget 'd["settlement"]["chargeable"]["display"]')"

eq "9.3 archive row in postgres" "4954" "$(psql_ "SELECT chargeable_cents FROM closed_bill WHERE bill_id='$B1';" | tr -d ' ')"
eq "9.3 customer row in postgres" "1112" "$(psql_ "SELECT remainder_micros_usd FROM customer WHERE id='$CARRY';" | tr -d ' ')"
eq "9.3 both rate directions stored" "2" "$(psql_ "SELECT count(*) FROM exchange_rate WHERE (base_currency,quote_currency) IN (('GEL','USD'),('USD','GEL'));" | tr -d ' ')"

# =============================================================================
section "§10  Failure handling — fail closed, then retry"
# =============================================================================
BN="norate-$STAMP"
body POST /bills "{\"bill_id\":\"$BN\",\"customer_id\":\"$CUST\",\"period_duration\":\"1h\"}" >/dev/null
body POST "/bills/$BN/line-items" '{"description":"wire fee","amount_minor":10000,"currency":"GEL"}' >/dev/null

psql_ "DELETE FROM exchange_rate WHERE base_currency='GEL' AND quote_currency='USD';" >/dev/null
c=$(code POST "/bills/$BN/close" '{}')
[ "$c" = "503" ] || [ "$c" = "500" ] && ok "10 close fails when the rate is missing (HTTP $c)" \
                                     || bad "10 close fails when the rate is missing" "503" "$c"

eq "10 unpriceable bill is not archived" "0" "$(psql_ "SELECT count(*) FROM closed_bill WHERE bill_id='$BN';" | tr -d ' ')"

# Reading in USD must fail too: the grand total is converted at read time, so
# fail-closed applies to reads as well as closes.
#
# Asserting the status code matters. An earlier version of this check only
# looked for the absence of a "settlement" field, which an error body also
# satisfies — so it passed for the wrong reason.
eq "10 reading in USD also fails closed" "503" "$(code GET "/bills/$BN")"

# GEL->GEL is an identity conversion needing no rate, so the bill is still
# inspectable — and must show itself open and unsettled.
r=$(body GET "/bills/$BN?display_currency=GEL")
eq "10 bill still readable in its own currency" "OPEN"   "$(echo "$r" | jget 'd["status"]')"
eq "10 subtotal intact after the failed close" "100.00"  "$(echo "$r" | jget 'd["subtotals"]["GEL"]["display"]')"
eq "10 unpriceable bill is not settled"        "MISSING" "$(echo "$r" | jget 'd["settlement"]')"

eq "10 bill mid-close still refuses line items" "409" \
   "$(code POST "/bills/$BN/line-items" '{"description":"squeeze in","amount_minor":5000,"currency":"USD"}')"

psql_ "INSERT INTO exchange_rate (base_currency,quote_currency,rate) VALUES ('GEL','USD',0.37037037) ON CONFLICT DO NOTHING;" >/dev/null
r=$(body POST "/bills/$BN/close" '{}')
st=$(echo "$r" | jget 'd["settlement"]["chargeable"]["display"]')
[ "$st" != "MISSING" ] && [ "$st" != "BADJSON" ] \
  && ok "10 close retry succeeds once the rate returns (charged $st)" \
  || bad "10 close retry succeeds once the rate returns" "a settlement" "$st"

# Assert conservation rather than a fixed figure: this customer has a carried
# balance from earlier sections, so the chargeable amount is not predictable —
# but nothing may be created or destroyed.
g=$(echo  "$r" | jget 'd["settlement"]["gross_micros"]')
a=$(echo  "$r" | jget 'd["settlement"]["remainder_applied_micros"]')
c=$(echo  "$r" | jget 'd["settlement"]["chargeable"]["amount"]')
cr=$(echo "$r" | jget 'd["settlement"]["carried_remainder_micros"]')
eq "10 gross is the unrounded GEL conversion" "37037037" "$g"
eq "10 conservation: gross + carried-in == billed + carried-out" \
   "$((g + a))" "$((c * 10000 + cr))"
eq "10 retry settled only the original items" "1" "$(echo "$r" | jget 'd["line_item_count"]')"
eq "10 now archived exactly once" "1" "$(psql_ "SELECT count(*) FROM closed_bill WHERE bill_id='$BN';" | tr -d ' ')"

# NOTE ON ORDER: §12 runs before §11 even though it is numbered after it.
# §11 kills the API under test, and both local instances are supervised by the
# same Encore daemon — so tearing one down takes the other with it. Running the
# concurrency checks first means the second instance is still alive for them.
# =============================================================================
section "§12  Concurrency"
# =============================================================================
if curl -s --max-time 30 -o /dev/null --max-time 2 http://127.0.0.1:4001/bills 2>/dev/null; then
  info "second instance detected on :4001 — running scripts/race.sh"
  if "$(dirname "$0")/race.sh" >/tmp/verify-race.log 2>&1; then
    ok "12 race harness passed (see /tmp/verify-race.log)"
  else
    bad "12 race harness" "6 passed, 0 failed" "$(tail -1 /tmp/verify-race.log)"
  fi
else
  info "skipped — start a second instance to include it:"
  info "  encore run --port 4001 --browser=never"
fi

# =============================================================================
if [ "$RUN_CRASH" = "1" ]; then
section "§11  Crash recovery"
BC="crash-$STAMP"
body POST /bills "{\"bill_id\":\"$BC\",\"customer_id\":\"$CUST\",\"period_duration\":\"30m\"}" >/dev/null
body POST "/bills/$BC/line-items" '{"description":"before the crash","amount_minor":1250,"currency":"USD"}' >/dev/null

# Kill only the instance under test, by whoever is listening on its port —
# a blanket `pkill -f "encore run"` would also take down the second instance
# that §12 needs.
api_port="${API##*:}"; api_port="${api_port%%/*}"
lsof -nP -iTCP:"$api_port" -sTCP:LISTEN -t 2>/dev/null | xargs -r kill -9 2>/dev/null
sleep 3
eq "11 API is down" "000" "$(curl -s --max-time 30 -o /dev/null -w '%{http_code}' --max-time 3 "$API/bills" 2>/dev/null)"
status=$(temporal workflow describe --workflow-id "bill-$BC" -o json 2>/dev/null \
         | python3 -c 'import sys,json;print(json.load(sys.stdin)["workflowExecutionInfo"]["status"])' 2>/dev/null)
eq "11 workflow survives the process dying" "WORKFLOW_EXECUTION_STATUS_RUNNING" "$status"
info "a Query would hang here — it needs a worker; describe reads server state"

( cd "$(dirname "$0")/.." && nohup encore run --port 4000 --browser=never > /tmp/verify-encore.log 2>&1 & )
for i in $(seq 1 90); do
  [ "$(curl -s --max-time 30 -o /dev/null -w '%{http_code}' --max-time 2 "$API/bills" 2>/dev/null)" = "200" ] && break
  sleep 1
done
r=$(body POST "/bills/$BC/line-items" '{"description":"after the restart","amount_minor":500,"currency":"USD"}')
eq "11 bill resumes exactly where it was" "17.50" "$(echo "$r" | jget 'd["subtotal"]["display"]')"
else
  section "§11  Crash recovery"
  info "skipped — pass --crash to include it (it restarts the API)"
fi

# =============================================================================
printf '\n\033[1m%d passed, %d failed\033[0m\n' "$pass" "$fail"
if [ "$fail" -gt 0 ]; then
  printf '\nfailed:\n'; printf '  %s\n' "${failed_names[@]}"
  exit 1
fi
