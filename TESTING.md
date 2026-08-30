# Manual test plan

A step-by-step walkthrough for exercising the Fees API by hand. Every case
states what you are testing, what to run, and what you should see — so a
mismatch is a finding rather than a guess.

Every case below is also **automated** in `scripts/verify.sh`, which runs them
against a live instance with real assertions and section numbers matching this
document:

```bash
./scripts/verify.sh              # §1-§10 and §12
./scripts/verify.sh --crash      # also §11, which restarts the API
./scripts/verify.sh --list       # list the sections
```

Work through this file by hand to understand the system; run the script to check
nothing has regressed. For the Go test suite (59 tests) see the **Tests**
section of the [README](README.md#tests).

---

## Contents

1. [Starting everything](#1-starting-everything) · [clean slate](#15-starting-from-a-clean-slate)
2. [Requirement 1 — create a bill](#2-requirement-1--create-a-bill)
3. [Requirement 2 — add line items](#3-requirement-2--add-line-items)
4. [Requirement 3 — close and invoice](#4-requirement-3--close-and-invoice)
5. [Requirement 4 — state integrity](#5-requirement-4--state-integrity)
6. [Requirement 5 — multi-currency](#6-requirement-5--multi-currency)
7. [Sub-cent remainder carry-forward](#7-sub-cent-remainder-carry-forward)
8. [The durable timer](#8-the-durable-timer)
9. [Archive and reporting](#9-archive-and-reporting)
10. [Failure handling](#10-failure-handling)
11. [Crash recovery](#11-crash-recovery)
12. [Concurrency — two servers](#12-concurrency--two-servers)
13. [Inspection tooling](#13-inspection-tooling)
14. [Troubleshooting](#14-troubleshooting)

---

## 1. Starting everything

### 1.1 Start Temporal

```bash
docker compose up -d
```

That is it. It brings up the Temporal server on `:7233` and its web UI on
<http://localhost:8233>, with workflow history persisted in a named volume so it
survives restarts.

```bash
docker compose ps          # should say "healthy"
docker compose logs -f     # follow it
docker compose down        # stop
docker compose down -v     # stop and wipe workflow history
```

If `docker compose` itself errors, Docker Desktop is not running — `open -a Docker`,
wait ten seconds or so, and try again. See [§14](#14-troubleshooting) if it hangs.

### 1.2 Start the API — terminal 2

```bash
encore run
```

Wait for:

```
  Your API is running at:     http://127.0.0.1:4000
  Development Dashboard URL:  http://127.0.0.1:9400/e5uxy
```

Encore provisions and migrates its own Postgres in Docker, which is why Docker
has to be up before this.

### 1.3 Check it is all wired together

| Check | Command | Expect |
|---|---|---|
| Temporal healthy | `docker compose ps` | `healthy` |
| API up | `curl -s -o /dev/null -w '%{http_code}\n' localhost:4000/bills` | `200` |
| Worker registered | `temporal task-queue describe --task-queue fees-bill-task-queue` | at least one `workflow` and one `activity` poller |

That last check matters: without a worker, bills will start but nothing will ever
execute them.

### 1.4 Where you type the tests

```bash
export API=http://127.0.0.1:4000
```

All commands below assume `$API` is set. Responses are piped through
`python3 -m json.tool` for readability; drop that if you prefer raw output.

### 1.5 Starting from a clean slate

This document uses fixed IDs (`acme`, `bill-1`, `mixed`, `timer-1` …) so the
commands are copy-pasteable. The cost is that **a second run collides with the
first**: `POST /bills` returns `409 already exists`, and the §3.5 line-item
rejections return `409 bill is closed` instead of the `400` they document,
because `bill-1` is left closed by §4.

If you have run through this before, reset both stores first — Postgres *and*
Temporal, since bill state lives in the workflow:

```bash
pkill -f "encore run"
docker compose down -v && docker compose up -d    # wipes workflow history
encore db reset fees                              # wipes customers + archive
encore run
```

Resetting only one is not enough. `encore db reset` alone leaves the workflows
running, so `GET /bills/bill-1` still answers from Temporal.

Verify you are clean:

```bash
curl -s -o /dev/null -w '%{http_code}\n' $API/bills/bill-1   # 404
temporal workflow list                                        # no executions
```

---

## 2. Requirement 1 — create a bill

### 2.1 Create a customer

A bill always belongs to a customer, because the customer carries the sub-cent
remainder between bills.

```bash
curl -s -X POST $API/customers -H 'Content-Type: application/json' \
  -d '{"customer_id":"acme"}' | python3 -m json.tool
```

**Expect** `200`, `remainder_micros_usd: 0`, `remainder_display: "0.000000"`.

### 2.2 Create a bill

```bash
curl -s -X POST $API/bills -H 'Content-Type: application/json' \
  -d '{"bill_id":"bill-1","customer_id":"acme","period_duration":"1h"}' \
  | python3 -m json.tool
```

**Expect** `200`, `status: "OPEN"`, empty `subtotals`, `grand_total` `0.00`,
and `period_end` one hour after `period_start`.

`period_duration` (a Go duration string) or `period_end` (RFC 3339) is
**required** — there is no default. Use a short duration when you want to watch
the automatic period-elapsed close in [§8](#8-the-durable-timer).

**Then look at it in Temporal:** open
<http://localhost:8233/namespaces/default/workflows> — a workflow called
`bill-bill-1` should be **Running**. That is the bill.

### 2.3 Rejections

Each block prints the response body followed by the status code. Copy and paste
them one at a time.

**No customer_id** — expect `400` `customer_id is required`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills \
  -H 'Content-Type: application/json' \
  -d '{"bill_id":"reject-1"}'
```

**Unknown customer** — expect `404` `customer ghost not found`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills \
  -H 'Content-Type: application/json' \
  -d '{"bill_id":"reject-2","customer_id":"ghost","period_duration":"1h"}'
```

**No fee period** — expect `400` `a fee period is required`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills \
  -H 'Content-Type: application/json' \
  -d '{"bill_id":"reject-3","customer_id":"acme"}'
```

**Unparseable duration** — expect `400`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills \
  -H 'Content-Type: application/json' \
  -d '{"bill_id":"reject-4","customer_id":"acme","period_duration":"next tuesday"}'
```

**Zero duration** — expect `400`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills \
  -H 'Content-Type: application/json' \
  -d '{"bill_id":"reject-5","customer_id":"acme","period_duration":"0s"}'
```

**Period in the past** — expect `400` `period_end must be in the future`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills \
  -H 'Content-Type: application/json' \
  -d '{"bill_id":"reject-6","customer_id":"acme","period_end":"2020-01-01T00:00:00Z"}'
```

**Duplicate bill ID** — re-run the exact command from 2.2. Expect `409`
`bill bill-1 already exists`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills \
  -H 'Content-Type: application/json' \
  -d '{"bill_id":"bill-1","customer_id":"acme","period_duration":"1h"}'
```

**There is no default fee period.** A bill is opened "at the start of a period",
and the service has no business deciding whether a customer is billed weekly or
quarterly — so one of `period_duration` or `period_end` is required. A bill that
silently settled on a date nobody chose would be a much worse failure than a
rejected request.

Note the ordering when several things are wrong at once: `customer_id` is
validated first, then the customer must exist, then the period, and only then is
the duplicate check performed. So a duplicate request that also omits the period
returns `400`, not `409`.

The duplicate case is worth understanding: the Go SDK does **not** report a
duplicate workflow start as an error — it returns a handle to the existing run
with `err == nil`. `CreateBill` checks for an existing workflow explicitly to
turn that into a `409`. Verify no damage was done:

```bash
temporal workflow list --query "WorkflowId='bill-bill-1'"
```

**Expect** exactly one run.

---

## 3. Requirement 2 — add line items

> **Amounts are in minor units.** `amount_minor` is cents for USD and **tetri**
> for GEL. `100` means 1.00, not 100.00. This is the easiest thing to get wrong
> and it cannot be validated away — a genuine one-tetri fee is legitimate.

### 3.1 A USD line item

```bash
curl -s -X POST $API/bills/bill-1/line-items -H 'Content-Type: application/json' \
  -d '{"description":"API calls","amount_minor":1250,"currency":"USD","idempotency_key":"item-1"}' \
  | python3 -m json.tool
```

**Expect** the line item echoed back with `amount` `12.50 USD`, and
`subtotal` `12.50`.

**Note what is absent:** no converted USD figure on the line item, because no
conversion happened. That is the design.

### 3.2 A GEL line item

```bash
curl -s -X POST $API/bills/bill-1/line-items -H 'Content-Type: application/json' \
  -d '{"description":"Wire fee","amount_minor":10000,"currency":"GEL","idempotency_key":"item-2"}' \
  | python3 -m json.tool
```

**Expect** `subtotals` now shows **two separate currencies**, each exact:

```json
"subtotals": {
  "USD": {"amount": 1250,  "display": "12.50"},
  "GEL": {"amount": 10000, "display": "100.00"}
}
```

Nothing has been blended together. Nothing has been rounded.

### 3.3 Idempotent retry

Re-send 3.1 **verbatim**, same `idempotency_key`:

```bash
curl -s -X POST $API/bills/bill-1/line-items -H 'Content-Type: application/json' \
  -d '{"description":"API calls","amount_minor":1250,"currency":"USD","idempotency_key":"item-1"}' \
  | python3 -m json.tool
```

**Expect** `200`, and the USD subtotal is **still 12.50** — not 25.00. The
idempotency key becomes the Temporal Update ID, so the server deduplicates and
replays the original result.

Confirm on the bill:

```bash
curl -s "$API/bills/bill-1" | python3 -c "
import sys,json; d=json.load(sys.stdin)
print('items:', d['line_item_count'], '| USD:', d['subtotals']['USD']['display'])"
```

**Expect** `items: 2 | USD: 12.50`.

Now reuse the same key for a **different** charge:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills/bill-1/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"DIFFERENT charge","amount_minor":9999,"currency":"GEL","idempotency_key":"item-1"}'
```

**Expect** `409` — *"idempotency key "item-1" was already used on bill bill-1 with
different parameters"*.

This is the distinction that matters. An idempotency key promises *"this is the
same request as before"*. When the parameters differ that promise is false, so
the service refuses instead of choosing between the two charges. Replaying the
original would return `200` describing a charge the caller did not ask for,
while the charge they did ask for was silently dropped — money disappearing
behind a success response, the same failure shape as the conversion bug in
[§3.4](#34-the-sub-cent-case--the-bug-this-design-exists-for).

Confirm nothing landed:

```bash
curl -s "$API/bills/bill-1" | python3 -c "
import sys,json; d=json.load(sys.stdin)
print('items:', d['line_item_count'], '| subtotals:', {k:v['display'] for k,v in d['subtotals'].items()})"
```

**Expect** still 2 items and no GEL subtotal.

### 3.4 The sub-cent case — the bug this design exists for

```bash
curl -s -X POST $API/bills/bill-1/line-items -H 'Content-Type: application/json' \
  -d '{"description":"one tetri","amount_minor":1,"currency":"GEL"}' \
  | python3 -m json.tool
```

**Expect** accepted, GEL subtotal goes from `100.00` to `100.01`.

One tetri is worth about `$0.0037`. An earlier version converted each line item
on arrival and rounded it — so this recorded **zero**. Now it is recorded at
full value in its own currency and only converted once, at close.

### 3.5 Rejections

These all require `bill-1` to still be **open**. If you have already run §4 and
closed it, they return `409 bill is closed` instead — reset per
[§1.5](#15-starting-from-a-clean-slate), or point them at a fresh bill.

**Unsupported currency** — expect `400` `unsupported currency "EUR"`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills/bill-1/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"Euro fee","amount_minor":100,"currency":"EUR"}'
```

**Zero amount** — expect `400` `amount_minor must be positive`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills/bill-1/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"free","amount_minor":0,"currency":"USD"}'
```

**Negative amount** — expect `400`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills/bill-1/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"refund","amount_minor":-500,"currency":"USD"}'
```

**No description** — expect `400` `description is required`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills/bill-1/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"","amount_minor":100,"currency":"USD"}'
```

**Unknown bill** — expect `404`:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills/no-such-bill/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"fee","amount_minor":100,"currency":"USD"}'
```

### 3.6 A rejected item leaves no trace

After sending the `EUR` request above:

```bash
temporal workflow show --workflow-id bill-bill-1
```

**Expect** to find **no event at all** for the EUR attempt. A rejected Update
never enters workflow history — a fee that was never accepted is not an event
that happened.

---

## 4. Requirement 3 — close and invoice

### 4.1 Read the bill first

```bash
curl -s "$API/bills/bill-1" | python3 -m json.tool
```

**Expect** exact per-currency `subtotals` plus a converted `grand_total`.

Every amount in the response is **minor units + currency** — one money
representation throughout, the way billing APIs do it. Sub-cent precision is not
exposed beside the total; it appears only in the `settlement` block once the
bill closes, which is the audit record for how the figure was reached. The
`subtotals` are always exact and unconverted, so a bill worth a third of a cent
still reports its 1 tetri faithfully even though `grand_total` rounds to `0.00`.

Two things to understand:

- The subtotals came from a **Temporal Query** — no database round-trip.
- `grand_total` on an open bill is an **estimate**: what would be charged if the
  bill closed now. It deliberately excludes the customer's carried remainder,
  because reading a bill must never consume it.

### 4.2 Display in another currency

```bash
curl -s "$API/bills/bill-1?display_currency=GEL" | python3 -c "
import sys,json; d=json.load(sys.stdin)
print('grand total:', d['grand_total']['display'], d['grand_total']['currency'])
print('subtotals  :', {k:v['display'] for k,v in d['subtotals'].items()})"
```

**Expect** the grand total re-expressed in GEL, and the **subtotals unchanged** —
it is a presentation-time projection, not a change of state.

### 4.3 Close it

```bash
curl -s -X POST $API/bills/bill-1/close -H 'Content-Type: application/json' \
  -d '{}' | python3 -m json.tool
```

**Expect** a `settlement` block:

```json
"settlement": {
  "gross_micros": 49541037,
  "remainder_applied_micros": 0,
  "chargeable": {"amount": 4954, "display": "49.54"},
  "carried_remainder_micros": 1037,
  "rates_applied": {"GEL": "0.37037037"}
}
```

Check by hand — this is the point of the exercise:

```
USD 12.50                        = 12 500 000 µUSD
GEL 100.01 x 0.37037037          = 37 041 037 µUSD
                          gross  = 49 541 037 µUSD
  floor(49 541 037 / 10 000)     = 4954 cents  -> $49.54
  49 541 037 - 49 540 000        = 1037 µUSD carried
```

Also confirm **requirement 3b**: the response contains every line item, and
`rates_applied` has **no `USD` entry** — the settlement currency is never
converted.

### 4.4 Only one conversion per currency

```bash
temporal workflow show --workflow-id bill-bill-1 | grep -c ActivityTaskScheduled
```

**Expect `3`** — one currency conversion, one remainder settlement, one archive.
Not one per line item. With three line items on the bill, a per-item design
would have shown five.

---

## 5. Requirement 4 — state integrity

### 5.1 Add to a closed bill

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills/bill-1/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"sneaky late fee","amount_minor":99999,"currency":"USD"}'
```

**Expect** `409` `bill bill-1 is closed and cannot be modified`.

This is enforced by the runtime, not a branch: the workflow has completed, so
there is nothing left to write to.

### 5.2 Close twice

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills/bill-1/close \
  -H 'Content-Type: application/json' -d '{}'
```

**Expect** `409` — a close issued after the bill has settled is a conflict.

**Truly concurrent closes are different.** Fire several at once and they all
return `200` with the *identical* invoice. First make a bill to close:

```bash
curl -s -o /dev/null -X POST $API/bills -H 'Content-Type: application/json' \
  -d '{"bill_id":"bill-3","customer_id":"acme","period_duration":"1h"}'
curl -s -o /dev/null -X POST $API/bills/bill-3/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"concurrent close probe","amount_minor":1234,"currency":"USD"}'
```

Now close it three times at once:

```bash
for n in a b c; do
  curl -s -X POST $API/bills/bill-3/close -H 'Content-Type: application/json' \
    -d '{}' -o /tmp/close-$n.json &
done; wait
for n in a b c; do
  python3 -c "
import json; d=json.load(open('/tmp/close-$n.json'))
print(d['settlement']['chargeable']['display'], d['closed_at'])"
done
```

**Expect** three identical lines. This is deliberate. Two closes arriving in the
same workflow task both pass validation — a Temporal validator may not mutate
state, so the second cannot be rejected at admission — so the workflow instead
*converges* them onto a single settlement rather than running two. The customer
is charged once, one row is archived, and every caller is handed the same
invoice. Confirm it:

```bash
# head -1: Encore runs two Postgres containers, the app database and the test
# database, and both match this pattern. Without it $CID is two lines and
# `docker exec` fails with "404 page not found".
CID=$(docker ps --format '{{.Names}}' | grep '^sqldb.*default' | head -1)
docker exec -u postgres "$CID" psql -d fees -tAc \
  "SELECT count(*) FROM closed_bill WHERE bill_id='bill-3';"
```

**Expect** `1`.

### 5.3 But a retried close with a key replays

```bash
# a fresh bill to close
curl -s -o /dev/null -X POST $API/bills -H 'Content-Type: application/json' \
  -d '{"bill_id":"bill-2","customer_id":"acme","period_duration":"1h"}'
curl -s -o /dev/null -X POST $API/bills/bill-2/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"retry probe","amount_minor":500,"currency":"USD"}'

# close it with an explicit key, then repeat the same call verbatim
curl -s -X POST $API/bills/bill-2/close -H 'Content-Type: application/json' \
  -d '{"idempotency_key":"close-once"}' | python3 -m json.tool | head -20
curl -s -X POST $API/bills/bill-2/close -H 'Content-Type: application/json' \
  -d '{"idempotency_key":"close-once"}' | python3 -m json.tool | head -20
```

**Expect** both return `200` with the **identical** invoice. Without a key a
second close is a conflict; with one it is a safe retry.

### 5.4 The invoice is unchanged by the attempts

```bash
curl -s "$API/bills/bill-1" | python3 -c "
import sys,json; d=json.load(sys.stdin)
print(d['status'], d['settlement']['chargeable']['display'], '| items:', d['line_item_count'])"
```

---

## 6. Requirement 5 — multi-currency

Build a bill with several items in both currencies and verify the arithmetic
yourself.

```bash
curl -s -X POST $API/bills -H 'Content-Type: application/json' \
  -d '{"bill_id":"mixed","customer_id":"acme","period_duration":"1h"}' > /dev/null

for spec in "API calls:1250:USD" "Support:750:USD" "Wire fee:10000:GEL" "Settlement:4300:GEL"; do
  IFS=: read -r desc amt cur <<< "$spec"
  curl -s -o /dev/null -X POST $API/bills/mixed/line-items \
    -H 'Content-Type: application/json' \
    -d "{\"description\":\"$desc\",\"amount_minor\":$amt,\"currency\":\"$cur\"}"
done

curl -s "$API/bills/mixed" | python3 -c "
import sys,json; d=json.load(sys.stdin)
print('subtotals :', {k:v['display'] for k,v in d['subtotals'].items()})
print('grand     :', d['grand_total']['display'], d['grand_total']['currency'])"
```

**Expect** `USD: 20.00`, `GEL: 143.00`, grand total `72.96`.

Check it: `143.00 x 0.37037037 = 52.96296291`, plus `20.00` = `72.96296291`
→ `72 962 963` µUSD → floor to `7296` cents.

**The key property:** four line items, two currencies, and exactly **one**
GEL→USD conversion. Summing GEL in GEL is exact; only the conversion can round.

---

## 7. Sub-cent remainder carry-forward

The headline behaviour. Use a **fresh customer** so the balance starts at zero.

```bash
CUST="carry-$(date +%s)"
curl -s -o /dev/null -X POST $API/customers -H 'Content-Type: application/json' \
  -d "{\"customer_id\":\"$CUST\"}"

printf '%-8s %12s %12s %10s %12s\n' bill gross carried-in CHARGED carry-out
for n in 1 2 3; do
  curl -s -o /dev/null -X POST $API/bills -H 'Content-Type: application/json' \
    -d "{\"bill_id\":\"$CUST-$n\",\"customer_id\":\"$CUST\",\"period_duration\":\"1h\"}"
  curl -s -o /dev/null -X POST $API/bills/$CUST-$n/line-items \
    -H 'Content-Type: application/json' \
    -d '{"description":"single tetri","amount_minor":1,"currency":"GEL"}'
  curl -s -X POST $API/bills/$CUST-$n/close -H 'Content-Type: application/json' -d '{}' \
  | python3 -c "
import sys,json; d=json.load(sys.stdin); s=d['settlement']
print('%-8s %12d %12d %10s %12d' % ('bill-$n', s['gross_micros'],
      s['remainder_applied_micros'], s['chargeable']['display'], s['carried_remainder_micros']))"
done
```

**Expect exactly:**

```
bill            gross   carried-in    CHARGED    carry-out
bill-1           3704            0       0.00         3704
bill-2           3704         3704       0.00         7408
bill-3           3704         7408       0.01         1112
```

Three bills that would each have charged nothing. On the third, the accumulated
fractions cross a whole cent and get billed.

### 7.1 The customer's balance

```bash
curl -s "$API/customers/$CUST" | python3 -m json.tool
```

**Expect** `remainder_micros_usd: 1112`, `remainder_display: "0.001112"`.

### 7.2 The invariant

Nothing is created or destroyed:

```
accrued  = 3 x 3704            = 11 112 µUSD
billed   = 1 cent              = 10 000 µUSD
carried  =                     =  1 112 µUSD
                        total  = 11 112 µUSD   ✓
```

Whenever you doubt whether something is right, check **this** rather than any
individual number.

---

## 8. The durable timer

A bill closes itself when its fee period elapses, with no cron job anywhere.

```bash
curl -s -o /dev/null -X POST $API/bills -H 'Content-Type: application/json' \
  -d '{"bill_id":"timer-1","customer_id":"acme","period_duration":"20s"}'
curl -s -o /dev/null -X POST $API/bills/timer-1/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"platform fee","amount_minor":9900,"currency":"USD"}'

echo "waiting 25s..."; sleep 25

curl -s "$API/bills/timer-1" | python3 -c "
import sys,json; d=json.load(sys.stdin)
print('status:', d['status'], '| reason:', d.get('close_reason'))
print('charged:', d['settlement']['chargeable']['display'])"
```

**Expect** `status: CLOSED`, `reason: PERIOD_ELAPSED`, charged `99.00`.

Then confirm it behaves like any other closed bill:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills/timer-1/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"late","amount_minor":100,"currency":"USD"}'
```

**Expect** `409`.

In the Temporal UI, open `bill-timer-1` → History and find `TimerStarted` near
the beginning and `TimerFired` twenty seconds later.

---

## 9. Archive and reporting

### 9.1 List closed bills

```bash
curl -s "$API/bills?customer_id=acme" | python3 -c "
import sys,json; d=json.load(sys.stdin)
for b in d['bills']:
    print(f\"{b['bill_id']:<14} {b['grand_total']['display']:>9} {b['close_reason']}\")"
```

Reporting reads come from Postgres, never from Temporal — workflow history is an
execution log with a retention policy, not a queryable record.

### 9.2 The `source` field

```bash
curl -s "$API/bills/bill-1" | python3 -c "import sys,json;print(json.load(sys.stdin)['source'])"
```

**Expect** `workflow` — the completed workflow is still inside Temporal's
retention window, so the query is answered from it.

Now delete it from Temporal to simulate retention expiry:

```bash
temporal workflow delete --workflow-id bill-bill-1 --yes
sleep 8
curl -s "$API/bills/bill-1" | python3 -c "
import sys,json; d=json.load(sys.stdin)
print('source:', d['source'], '| charged:', d['settlement']['chargeable']['display'])"
```

**Expect** `source: archive`, with identical content. That is the fallback path
working: Temporal forgot the bill, Postgres did not.

### 9.3 Look in the database

`encore db shell fees` needs `psql`. If you do not have it (`brew install libpq`),
go via the container:

```bash
# head -1: Encore runs two Postgres containers, the app database and the test
# database, and both match this pattern. Without it $CID is two lines and
# `docker exec` fails with "404 page not found".
CID=$(docker ps --format '{{.Names}}' | grep '^sqldb.*default' | head -1)
docker exec -u postgres "$CID" psql -d fees -c \
  "SELECT bill_id, chargeable_cents, carried_remainder_micros, close_reason FROM closed_bill ORDER BY closed_at DESC LIMIT 5;"
docker exec -u postgres "$CID" psql -d fees -c \
  "SELECT id, remainder_micros_usd FROM customer;"
docker exec -u postgres "$CID" psql -d fees -c \
  "SELECT * FROM exchange_rate;"
```

Worth doing once — seeing a few thousand micro-USD sitting in a `customer` row
makes the carry-forward concrete.

---

## 10. Failure handling

This one exercises the fail-closed behaviour and the close-retry path. It works
by temporarily removing the exchange rate, so a GEL bill cannot be priced.

```bash
# head -1: Encore runs two Postgres containers, the app database and the test
# database, and both match this pattern. Without it $CID is two lines and
# `docker exec` fails with "404 page not found".
CID=$(docker ps --format '{{.Names}}' | grep '^sqldb.*default' | head -1)

# a bill that needs a GEL->USD rate to settle
curl -s -o /dev/null -X POST $API/bills -H 'Content-Type: application/json' \
  -d '{"bill_id":"norate","customer_id":"acme","period_duration":"1h"}'
curl -s -o /dev/null -X POST $API/bills/norate/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"wire fee","amount_minor":10000,"currency":"GEL"}'

# remove the rate
docker exec -u postgres "$CID" psql -d fees -c \
  "DELETE FROM exchange_rate WHERE base_currency='GEL' AND quote_currency='USD';"

# closing must fail rather than guess a rate
curl -s -w '\n%{http_code}\n' -X POST $API/bills/norate/close \
  -H 'Content-Type: application/json' -d '{}'
```

**Expect** a `503` mentioning the conversion is unavailable. A missing rate is
an error — never an inverted rate, never a default.

Now check nothing half-landed. First, the archive:

```bash
docker exec -u postgres "$CID" psql -d fees -c \
  "SELECT count(*) FROM closed_bill WHERE bill_id='norate';"
```

**Expect** `0`. An unpriceable bill must never reach the system of record.

**Reading the bill in USD also fails**, and that is correct rather than a
separate bug — the grand total is converted at read time, so a missing rate
fails the read for the same reason it fails the close:

```bash
curl -s -o /dev/null -w '%{http_code}\n' $API/bills/norate
```

**Expect** `503`. Fail-closed is consistent: the service never invents a rate,
whether you are closing the bill or merely looking at it.

You can still inspect the bill by asking for a currency that needs no
conversion — GEL to GEL is an identity, so no rate lookup happens:

```bash
curl -s "$API/bills/norate?display_currency=GEL" | python3 -c "
import sys,json; d=json.load(sys.stdin)
print('status    :', d['status'])
print('grand     :', d['grand_total']['display'], d['grand_total']['currency'])
print('settlement:', d.get('settlement', 'absent'))"
```

**Expect** `status: OPEN`, the exact `100.00 GEL`, and **no settlement** — the
bill is intact and untouched by the failed close.

Restore the rate and retry the close:

```bash
docker exec -u postgres "$CID" psql -d fees -c \
  "INSERT INTO exchange_rate (base_currency,quote_currency,rate) VALUES ('GEL','USD',0.37037037);"

curl -s -X POST $API/bills/norate/close -H 'Content-Type: application/json' -d '{}' \
  | python3 -c "
import sys,json; d=json.load(sys.stdin)
print('charged:', d['settlement']['chargeable']['display'])"
```

**Expect** `37.03` — the retry succeeds. A transient failure must not strand a
bill forever.

While the close is in a failed state, a line item must still be refused:

```bash
curl -s -w '\n%{http_code}\n' -X POST $API/bills/norate/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"squeeze me in","amount_minor":5000,"currency":"USD"}'
```

**Expect** `409`. Once a close has been admitted the total is fixed, so the
retry settles exactly what the failed attempt was going to.

---

## 11. Crash recovery

The clearest demonstration of what Temporal buys you.

```bash
# open a bill and accrue against it
curl -s -o /dev/null -X POST $API/bills -H 'Content-Type: application/json' \
  -d '{"bill_id":"crash","customer_id":"acme","period_duration":"30m"}'
curl -s -o /dev/null -X POST $API/bills/crash/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"before the crash","amount_minor":1250,"currency":"USD"}'
```

Now kill the API (Ctrl-C in terminal 2, or `pkill -f "encore run"`), then:

```bash
temporal workflow describe --workflow-id bill-crash
```

**Expect** it is still **Running**, with a `HistoryLength`. The bill survived
the process dying, because none of its state was ever in the process.

```bash
temporal workflow query --workflow-id bill-crash --type getBill
```

**Expect this to hang.** That is not a bug — a Query needs a live worker to
execute the handler. `describe` reads server state; `query` runs your code.
Ctrl-C out of it.

Restart `encore run`, then:

```bash
curl -s -X POST $API/bills/crash/line-items -H 'Content-Type: application/json' \
  -d '{"description":"after the restart","amount_minor":500,"currency":"USD"}' \
  | python3 -c "import sys,json;print('USD subtotal:', json.load(sys.stdin)['subtotal']['display'])"
```

**Expect** `17.50` — the bill picked up exactly where it left off.

---

## 12. Concurrency — two servers

Run a second instance against the same Temporal and the same database:

```bash
encore run --port 4001 --browser=never      # terminal 4
```

Confirm both workers are polling:

```bash
temporal task-queue describe --task-queue fees-bill-task-queue
```

**Expect** *at least* two distinct identities for both `workflow` and
`activity` — one per running instance.

You may well see more. Temporal keeps a poller listed for roughly a minute after
it stops, so a restart (§11 kills and restarts the API) leaves stale entries
behind. Check the `LastAccessTime` column: anything more than a few seconds old
is a ghost, not a live worker.

Then either run the prepared harness:

```bash
./scripts/race.sh
```

It preflights both instances first and refuses to run unless both answer. That
guard matters: requests to a dead port return `000`, and without it the harness
still prints results — reporting things like *"one close won, the other was
refused (200/000)"* as a **pass** when in truth only one server ever took part.
If you see it exit with instructions instead of results, start the missing
instance rather than reading the output as a failure.

…or attack it yourself. Two techniques:

**Two simultaneous requests** — `&` backgrounds each, `wait` blocks for both:

```bash
curl -s -X POST localhost:4000/bills/mybill/close -d '{}' \
  -H 'Content-Type: application/json' -w ' A=%{http_code}\n' &
curl -s -X POST localhost:4001/bills/mybill/close -d '{}' \
  -H 'Content-Type: application/json' -w ' B=%{http_code}\n' &
wait
```

**Many at once** — `xargs -P` runs N in parallel; `sort | uniq -c` gives a
histogram of status codes:

```bash
seq 1 100 | xargs -P 40 -I{} curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST localhost:4000/bills/mybill/line-items \
  -H 'Content-Type: application/json' \
  -d '{"description":"race {}","amount_minor":7,"currency":"USD"}' | sort | uniq -c
```

What to assert — always a conservation invariant, never a fixed number, because
you cannot predict the interleaving:

| Attack | Must hold |
|---|---|
| N concurrent line items | subtotal == (count of `200`) x amount |
| Adds racing a close | every `200` is on the invoice, every `409` is not |
| Two simultaneous closes | exactly one `200`, exactly one archived row |
| Two simultaneous creates, same ID | exactly one workflow run |
| Two bills, one customer, closed at once | accrued == billed + carried |

The last one is the only place in the system with a genuine read-modify-write on
shared state — the customer's carried remainder — and so the only place a
database lock is doing the work rather than Temporal.

---

## 13. Inspection tooling

| What | How |
|---|---|
| Workflow list | <http://localhost:8233/namespaces/default/workflows> |
| One bill's history | click it → **History** tab |
| Same, on the CLI | `temporal workflow show --workflow-id bill-X` |
| Server-side status (no worker needed) | `temporal workflow describe --workflow-id bill-X` |
| Read a bill without your API | `temporal workflow query --workflow-id bill-X --type getBill` |
| Only running bills | `temporal workflow list --query 'ExecutionStatus="Running"'` |
| Request traces, API explorer | <http://127.0.0.1:9400/e5uxy> |

The event history is the most instructive artifact in the system. Read one
top to bottom: `WorkflowExecutionStarted`, `TimerStarted`, an
`WorkflowExecutionUpdateAccepted` per accepted line item, `ActivityTaskScheduled`
for each conversion / settlement / archive, then `WorkflowExecutionCompleted`.
Clicking an event expands its payload, so you can read the exact
`ConvertRequest` that went in and the `ConvertResult` that came back.

---

## 14. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `docker: command not found` | Docker not installed | `brew install --cask docker-desktop` |
| `Cannot connect to the Docker daemon` | Docker Desktop not started | `open -a Docker`, wait ~10s |
| `docker` or `encore run` **hangs** with no output | Docker daemon wedged | `pkill -9 -f "Docker Desktop"; pkill -9 -f com.docker; open -a Docker` |
| `port is already in use` but `ps` shows nothing | stale child process holding the port | `lsof -nP -iTCP:4000 -sTCP:LISTEN -t \| xargs kill -9` |
| `temporal workflow query` hangs | no worker polling | start `encore run` |
| Bill created but nothing ever happens | no worker on the task queue | `temporal task-queue describe --task-queue fees-bill-task-queue` |
| `encore db shell` fails | `psql` not installed | `brew install libpq`, or use `docker exec` (§9.3) |
| Workflow history vanished | you ran `docker compose down -v` | expected — `-v` wipes the volume; use plain `down` to keep it |
| `--yes` rejected on `workflow terminate` | that flag is for bulk terminates only | `yes \| temporal workflow terminate --workflow-id X` |

### Starting clean

```bash
pkill -f "encore run"
# Ctrl-C the temporal server, then restart it (in-memory: state is wiped)
encore db reset fees        # drop and re-migrate the database
```
