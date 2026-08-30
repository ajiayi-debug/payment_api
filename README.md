# PaveBank Fees API

A fees/billing API built on **Encore** (encore.dev) and **Temporal** (temporal.io).

A bill is a long-running Temporal workflow that lives for the duration of a fee
period. Fees accrue against it progressively while the period is open; when the
period closes, the workflow computes the invoice — the total being charged and
every line item making it up — and archives it.

---

## Running it

```bash
brew install go encoredev/tap/encore temporal
brew install --cask docker-desktop     # or download Docker Desktop directly
```

Start Docker Desktop, then:

```bash
docker compose up -d     # Temporal — :7233, UI on http://localhost:8233
encore run               # the API — :4000, dashboard on http://localhost:9400
```

That is the whole setup. `docker compose` brings up Temporal with its history
persisted in a named volume; Encore provisions and migrates its own Postgres on
startup, which is why Docker has to be running first.

```bash
docker compose ps        # should say "healthy"
docker compose down      # stop Temporal
docker compose down -v   # stop it and wipe workflow history
```

The `temporal` CLI is not needed to *run* anything — compose does that — but it
is worth having for inspecting workflows (`temporal workflow show`, `describe`,
`query`), and `scripts/verify.sh` uses it.

The Temporal address defaults to `localhost:7233`; override with
`TEMPORAL_HOSTPORT` and `TEMPORAL_NAMESPACE` if needed.

### Try it

```bash
./scripts/demo.sh
```

For a **step-by-step manual walkthrough** — starting each server, then working
through every requirement, edge case, failure mode and concurrency attack by
hand — see **[TESTING.md](TESTING.md)**.

Every case in that document is also automated:

```bash
./scripts/verify.sh              # 85 assertions against a running instance
./scripts/verify.sh --crash      # adds crash recovery (restarts the API)
```

With a second instance on :4001 it also runs the concurrency harness, for 89
assertions in total.

That walks the whole surface: creating a customer and a bill, accruing mixed
currency line items, idempotent retries, reading the running total, closing the
bill, the rejections required by requirement 4, and the sub-cent remainder
carrying across three consecutive bills.

### Tests

```bash
encore test ./...
```

**Prerequisites:** Docker must be running (Encore provisions a throwaway test
database in it). The `temporal` CLI should be on `PATH` — the integration tests
start their own server on a free port and skip cleanly if it is missing. You do
*not* need `encore run` or a dev server going; the tests provision everything
they need.

```bash
encore test ./...                       # everything (~10s)
encore test ./... -count=1              # everything, ignoring the result cache
encore test ./bill/ -v                  # verbose: one line per test
encore test ./bill/ -run TestReplay     # only tests matching a regex
encore test ./bill/ -run 'TestBillWorkflowSuite/TestAccrueThenClose'   # one subtest
```

`-run` takes a **regex**, not a literal, so `-run TestActivity` runs all nine
activity tests. Subtests inside the workflow suite are addressed with a slash.

Go caches passing results, so a second identical run prints `(cached)` and does
no work. Add `-count=1` when you want to force a real run.

To drive the API by hand instead, see **[TESTING.md](TESTING.md)**.

58 tests across four layers, each using a different Temporal test facility
because each answers a different question:

| Layer | File | Facility | What it can prove |
|---|---|---|---|
| Workflow logic | `workflow_test.go` | `TestWorkflowEnvironment` | Accrual, close, rejection and the period timer — against simulated time, with activities stubbed |
| Activities | `activity_test.go` | `TestActivityEnvironment` | The real activities against the real database, including their error *types* |
| End to end | `integration_test.go` | `testsuite.StartDevServer` | A real Temporal server, real worker, real activities, no mocks |
| Determinism | `replay_test.go` | `WorkflowReplayer` | That a workflow change is safe to deploy while bills are open |

![Four test layers, from isolated and fast to real and slow: TestWorkflowEnvironment, TestActivityEnvironment, a real dev server, and WorkflowReplayer.](docs/img/05-test-layers.svg)

**Workflow tests** run the real workflow code against simulated time, which is
how the period-elapsed close is tested without waiting out a billing period.
They stub the activities, so they isolate workflow logic.

**Activity tests** are the other half: the genuine `ConvertCurrency`,
`ApplyRemainder` and `ArchiveBill` against Postgres. They assert the error
*types* too, because the workflow's retry policies name those types — a
`RateUnavailable` that stopped being non-retryable would make callers wait out
a retry budget for a rate that is never going to appear.

**Integration tests** start a throwaway Temporal server on a free port and drive
the workflow through the real client. They exist because the in-memory
environment fakes exactly the things most likely to surprise you:

- that the server, not the workflow, is what deduplicates a repeated Update ID
  (which is what `idempotency_key` relies on);
- that a completed workflow still answers Queries inside its retention window
  (which is why `GetBill` tries Temporal before the archive);
- that starting a duplicate workflow ID returns the existing run with a **nil
  error** — the SDK behaviour `CreateBill` has to work around. If a future SDK
  version starts reporting it as an error, that test fails and the explicit
  check can be deleted.

They skip cleanly if the `temporal` CLI is not on `PATH`.

**The replay test** guards determinism. Temporal reconstructs a running workflow
by re-executing its code against the recorded history, so a change that alters
the sequence of commands the workflow issues will wedge every bill that was
mid-period when it deployed. For a workflow that stays alive for a whole billing
period, that is not hypothetical. `testdata/closed_bill_history.json` is a real
39-event history captured from a running server; the test replays it against the
current code. A companion test replays the same history against a workflow that
issues no commands and asserts it *fails*, so the guard cannot pass vacuously.

If the replay test starts failing after a workflow change, that is the point:
the change needs a `workflow.GetVersion` gate before it can ship. If you have
decided the change is safe — because no bills are open, for instance — record a
fresh fixture rather than deleting the test:

```bash
# with `temporal server start-dev` and `encore run` going, put a bill through
# its whole lifecycle, then capture the history:
temporal workflow show --workflow-id bill-<your-bill-id> -o json \
  > bill/testdata/closed_bill_history.json
```

### Racing two server instances

The tests above run one process. To convince yourself the concurrency story
holds, run two independent instances against the same Temporal cluster and the
same database — the shape of two replicas behind a load balancer:

```bash
temporal server start-dev                        # terminal 1
encore run --port 4000                           # terminal 2
encore run --port 4001 --browser=never           # terminal 3
./scripts/race.sh                                # terminal 4
```

Both instances register a worker on the same task queue, so Temporal hands work
to whichever polls first. Confirm they are both really there:

```bash
temporal task-queue describe --task-queue fees-bill-task-queue
```

`scripts/race.sh` then tries five ways to break it, each asserting a
conservation invariant rather than a fixed number — something that must hold no
matter how the requests interleave:

| Scenario | Invariant |
|---|---|
| 200 concurrent line items across both servers | subtotal == accepted × amount, and every accepted item is on the bill |
| Adds racing a close from the other server | every `200` is on the invoice, every `409` is not, nothing in between |
| Both servers closing the same bill at once | exactly one close wins, exactly one invoice archived |
| Both servers creating the same bill ID at once | exactly one workflow run exists |
| Two bills for one customer closed simultaneously | accrued == billed + carried; the closes serialized on the customer row |

The last one is the only place in the system with a genuine read-modify-write on
shared state — the customer's carried remainder — and so the only place a
database-level lock is doing the work rather than Temporal.

**To prove the harness actually detects a race**, break it on purpose: delete
`FOR UPDATE` from the customer read in `applyRemainder` (`bill/db.go`) and add a
`time.Sleep` between the read and the write to widen the window. Restart both
instances and re-run. Both closes then read the same stale balance and the
remainder is silently spent twice:

```
  seeded balance : 3704 µUSD
  bill1          : gross=3704 applied=3704 charged=0c
  bill2          : gross=3704 applied=3704 charged=0c
  accrued        : 11112
  billed+carried : 7408
  LEAKED         : 3704 µUSD
```

Restore the lock and it balances again. That is the same class of bug as the
original conversion truncation — value disappearing with every request
returning `200`.

### Why not `go test`

Encore injects the database connection at startup, so the package panics with
*"encore apps must be run using the encore command"* the moment
`sqldb.NewDatabase` runs. `encore test` wraps `go test` and passes every flag
through, so anything you know from `go test` works — it just sets up the
infrastructure first.

---

## Architecture

The diagrams below are hand-drawn SVGs exported from
[`docs/architecture.html`](docs/architecture.html), which has the same figures
with fuller commentary — open it in a browser for the annotated version.

![Topology: a client calls the Encore service, one Go binary containing the REST API and the Temporal worker. The API sends Start and Update to Temporal, and a Query that needs no database round-trip. Temporal delivers tasks to the worker, which calls Postgres for rates, settlement and archiving.](docs/img/01-topology.svg)

| Concept | Implementation |
|---|---|
| Bill | Temporal **Workflow** — long-running, holds state for the whole billing period |
| Customer | Plain Postgres row — no duration, no lifecycle of its own |
| Currency conversion | Temporal **Activity** — a rate lookup and a multiply |
| Remainder settlement | Temporal **Activity** — a transactional read-modify-write |
| Encore | Serves REST, owns the database, hosts the Temporal client and worker |
| Workflow routing | `workflowID = "bill-" + billID` — one workflow instance per bill |

### What Temporal is actually doing here

Three specific problems, not "durability" in the abstract:

**Race conditions.** An open bill's state exists in exactly one place — its
running workflow — and Temporal serializes every Update against it. There is no
read-modify-write on a database row, so two concurrent line items cannot
interleave and lose one another. Requirement 4 falls out of the same property:
the close sets a flag synchronously, before any yield point, so a line item
arriving during the close is rejected rather than landing on an invoice that has
already been totalled.

**Long-running timers.** A fee period is days or months. `AwaitWithTimeout` on
the period end is a durable timer: no cron sweeper, no "find bills that should
have closed" reconciliation job, and no period that silently never closes
because a scheduler missed a tick. A bill closes either because someone closed
it or because its period ran out — both paths settle and archive identically.

**Reliability.** Closing a bill has to convert currency, settle a remainder
against the customer, and write an archive row. Temporal retries each of those
until it succeeds, so there is no window where a bill is closed to its customer
but unrecorded in the system of record.

### API semantics

Updates rather than Signals, because the caller needs a synchronous answer —
a Signal is fire-and-forget and could not report back "rejected, this bill is
closed". Queries for reads, so "what is on this bill right now?" costs no
database round-trip.

State machine:

![Bill lifecycle: OPEN accepts line items; a close request or an elapsed period moves it to SETTLING, which refuses line items and retries on failure; SETTLING reaches CLOSED only after the invoice is archived; CLOSED rejects everything with HTTP 409.](docs/img/02-lifecycle.svg)

CLOSED is terminal because the workflow itself completes — rejecting writes to a
closed bill is enforced by the runtime, not just checked by a branch.

`SETTLING` is the state that is easy to miss. A close does real work — convert
per currency, settle the customer's remainder, archive — and any of it can fail.
The door to new line items shuts the moment a close is admitted, so the total
cannot move underneath the settlement, but a failed attempt leaves the bill
**retryable** rather than stranded. The invoice reaches Postgres *before* the
workflow commits to being closed, so "the workflow completed" always implies
"the invoice was archived".

---

## Money

Amounts are `int64` minor units — cents for USD, tetri for GEL. Never floats: a
`float64` cannot represent `0.10` exactly, and fee accrual is a long chain of
additions where that error compounds.

### The per-currency ledger

**Line items are never converted on the way in.** Each one is recorded in the
currency it arrived in, and added to that currency's own exact running subtotal:

```go
subtotals := map[string]int64{"USD": 2000, "GEL": 14300}
```

Same-currency addition is exact, so this cannot drift no matter how many line
items accrue. Conversion happens **once per currency**, at the boundary — when
the bill is read, and when it closes. A bill with 10,000 GEL line items involves
exactly one GEL→USD conversion, not 10,000.

This is the core design decision, and it came out of a bug (below). The
principle: precision can only be lost at a *conversion*, so the fix is to
convert as rarely as possible rather than to carry more decimal places through
the same flawed accumulation.

### The bug that produced this design

An earlier version converted each line item to USD on add and summed the
converted, already-rounded values. A 1-tetri line item is worth about
`$0.0037` — less than half a cent — so it rounded to `$0.00` and contributed
nothing. Worse, the loss compounded silently:

| | before | after |
|---|---|---|
| 100 line items of 1 tetri | 1.00 GEL accrued | 1.00 GEL accrued |
| exact USD value | $0.3704 | $0.3704 |
| **bill total** | **$0.00** | **$0.37** |
| revenue lost | 100% | 0% |

![The same 100 one-tetri line items through two pipelines: converting per line item rounds each to zero and charges $0.00, losing the whole amount; summing in GEL and converting once charges $0.37 with 370 micro-USD carried forward.](docs/img/03-precision.svg)

Every one of those items was accepted with `HTTP 200`. Nothing warned anyone.
`TestPerCurrencyLedgerBeatsPerItemConversion` pins both halves of that table.

The fix was not "use more decimal places" — that only moves the truncation
threshold. It was to delete the per-line-item conversion entirely.

### Sub-cent remainder carry-forward

Even with the per-currency ledger, a *bill's* converted total can legitimately
land between two cents. A bill consisting of a single tetri is worth `$0.0037`,
and USD has no unit smaller than a cent. Discarding that fraction on every
invoice means a customer accruing small amounts is never billed at all.

So the fraction is persisted against the **customer** and applied to their next
bill before rounding — the approach Stripe and similar systems use. Fractions
accumulate until they become a real chargeable cent:

![The close-time settlement in five stages: exact per-currency subtotals, one conversion per currency, a gross micro-USD total, the carried remainder added, then a floor split into a chargeable invoice and a carry-out written back to the customer row for the next bill.](docs/img/04-settlement.svg)

```
bill        gross(µUSD)   carried-in      CHARGED    carry-out
micro-1            3704            0     0.00 USD         3704
micro-2            3704         3704     0.00 USD         7408
micro-3            3704         7408     0.01 USD         1112
```

Nothing is created or destroyed: everything accrued is either billed or still
carried. `TestRemainderCarriesAcrossBills` asserts exactly that invariant.

Units are **micro-USD** — millionths of a dollar, so 1 cent = 10,000 micros, and
a carried remainder is always in `[0, 10000)`.

The split floors rather than rounding to nearest, deliberately: whatever is
shaved off is not discarded, it is carried. Rounding to nearest would sometimes
charge for value that was never accrued.

### Rounding happens exactly once

Per bill, at close, after every conversion and after the carried remainder has
been folded in. Not per line item, not per currency.

### Exchange rates

Stored `NUMERIC(18,8)` with an **explicit row per direction** — `USD→GEL` and
`GEL→USD` are separate rows, never derived from one another. `1/2.70000000` is
not exactly representable, so inverting on the fly would inject rounding drift
into every conversion. `TestLookupRateBothDirectionsAreStored` asserts the two
stored rates are *not* exact inverses, which is the whole reason both exist.

A missing rate is an error. There is no fallback to inverting the other
direction and no hardcoded default — a wrong number is worse than no number.

---

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/customers` | Create a customer |
| `GET` | `/customers/:id` | Customer and carried remainder balance |
| `GET` | `/customers` | List customers |
| `POST` | `/bills` | Open a bill (starts the workflow) |
| `POST` | `/bills/:id/line-items` | Accrue a fee |
| `GET` | `/bills/:id` | Subtotals, grand total, line items |
| `POST` | `/bills/:id/close` | Close and return the invoice |
| `GET` | `/bills` | Closed bills, from the archive |

### Opening a bill

`POST /bills` requires a `customer_id` and a fee period — one of
`period_duration` (a Go duration string like `"720h"`) or `period_end`
(RFC 3339):

```json
{ "bill_id": "aug-2026", "customer_id": "acme", "period_duration": "720h" }
```

**There is deliberately no default period.** A bill is opened at the start of a
period, and the service has no business deciding whether a customer is billed
weekly or quarterly. Defaulting would mean a bill silently settling on a date
nobody chose — a far worse failure for a financial API than a rejected request.
`bill_id` is optional and generated when omitted.

### Reading a bill

`GET /bills/:id` returns the exact per-currency subtotals **and** a converted
grand total:

```json
{
  "status": "OPEN",
  "subtotals": {
    "USD": { "amount": 2000,  "currency": "USD", "display": "20.00" },
    "GEL": { "amount": 14300, "currency": "GEL", "display": "143.00" }
  },
  "grand_total": { "amount": 7296, "currency": "USD", "display": "72.96" }
}
```

Reporting both is intentional. A single blended number hides what was actually
charged in which currency; the breakdown satisfies requirement 3b more
faithfully.

Every amount is **minor units + currency** — one money representation for the
whole API, as billing APIs conventionally do. There is deliberately no
sub-minor-unit field beside the total: a second unit next to a customer-facing
amount invites exactly the confusion of comparing two numbers that measure
different things. Sub-cent precision lives in the `settlement` block, which is
the audit record for how the figure was produced, and `subtotals` are always
exact and unconverted — so a bill worth a third of a cent still reports its
1 tetri faithfully even though `grand_total` rounds to `0.00`.

`grand_total` means the same thing in both states, with `status` carrying the
difference: on an OPEN bill it is what would be charged if the bill closed now;
on a CLOSED bill it is the settled amount, reported as-is rather than
recomputed, so an invoice never changes because a rate moved after it was
issued.

On an **open** bill the grand total is an estimate: what would be charged if the
bill closed now. It deliberately excludes the carried remainder, because reading
a bill must never consume it — repeated `GET`s stay side-effect free.

`?display_currency=GEL` re-expresses the grand total. It is a presentation-time
projection; the subtotals and the bill's stored state are unaffected.

### Closing a bill

Returns the subtotals actually charged, every line item, and a `settlement`
block showing the arithmetic:

```json
{
  "settlement": {
    "gross_micros": 72962963,
    "remainder_applied_micros": 5186,
    "chargeable": { "amount": 7296, "currency": "USD", "display": "72.96" },
    "carried_remainder_micros": 8149,
    "rates_applied": { "GEL": "0.37037037" }
  }
}
```

The total is computed by the workflow from the items it actually accepted. The
client does not submit an expected total, so there is nothing for client and
server to disagree about. `rates_applied` is recorded so the invoice can be
audited without re-deriving it from today's rates.

### Amounts are in minor units

`amount_minor` is always in the currency's **minor** unit — cents for USD,
**tetri** for GEL. `100` means 1.00, not 100.00:

| You want to charge | `amount_minor` | `currency` |
|---|---|---|
| $12.50 | `1250` | `USD` |
| 1.00 GEL | `100` | `GEL` |
| 0.01 GEL (one tetri) | `1` | `GEL` |

This is the single easiest thing to get wrong against this API, and it cannot be
validated away: a genuine one-tetri fee is legitimate, so `amount_minor: 1`
cannot be rejected as a suspected mistake. Read the `subtotals` in the response
to confirm what actually landed — they are echoed back in the currency you sent.

### Idempotency

`POST /bills/:id/line-items` accepts an `idempotency_key`. The Temporal Update
ID is the key **plus a fingerprint of the charge**, so Temporal itself
deduplicates and a retry returns the original result rather than charging the
fee twice.

Folding the payload into the ID is what makes a *mismatched* retry safe. Keyed
on the client's key alone, reusing a key with different parameters would replay
the first result: `200`, a body describing a charge the caller never asked for,
and the charge they did ask for silently dropped. With the fingerprint in the
ID, a mismatch arrives as a genuinely new Update and the workflow refuses it
with `409` — the same key with different parameters is a client bug, and the
service will not guess which of the two charges was meant.

`POST /bills/:id/close` accepts one too. Without a key, closing an
already-settled bill is a `409`; with a key, a retried close returns the original
invoice.

Closes that arrive *concurrently* are a separate case: they all succeed and all
return the same invoice. Two closes in one workflow task both pass validation —
a Temporal validator may not mutate state, so the second cannot be refused at
admission — so the workflow converges them onto a single settlement instead of
running two. One charge, one archived row, one invoice, however many callers
asked. `scripts/race.sh` asserts exactly that.

### Status codes

| Code | When |
|---|---|
| `400` | Bad currency, non-positive amount, missing description, missing `customer_id`, missing or invalid fee period |
| `404` | Unknown bill or customer |
| `409` | Bill already exists; line item on a closed bill; close after settlement; idempotency key reused with different parameters |
| `503` | Temporal or the rate table unavailable |

---

## Database

Deliberately minimal, and **not** a mirror of live bill state:

| Table | Purpose |
|---|---|
| `exchange_rate` | Seeded GEL↔USD rates, both directions |
| `customer` | Identity plus the carried sub-cent remainder |
| `closed_bill` | Immutable snapshot written when a bill closes |

An open bill's state lives only in its workflow. Syncing it to Postgres would
reintroduce the read-modify-write race that using a workflow removes.

The archive exists because Temporal's workflow history is a durable *execution
log*, not a reporting store: it expires on a retention policy and is not
queryable by business predicates. Reporting reads go to Postgres. `GET /bills/:id`
queries the workflow first and falls back to the archive once the workflow has
completed and aged out — the `source` field says which answered.

---

## Notes on the implementation

Two things worth flagging, because both are places where the obvious code is
wrong:

**A Temporal Query cannot execute an Activity.** Query handlers must be
side-effect free and cannot schedule commands, so the workflow physically cannot
convert currency while serving a read. The workflow returns exact, unconverted
subtotals; the API layer converts them, using the same rate lookup and the same
arithmetic the Activity uses. That is the right split anyway — the conversion is
a read-time projection, not bill state.

**The Go SDK does not report a duplicate workflow start as an error.** With
`REJECT_DUPLICATE` set, `ExecuteWorkflow` returns a handle to the *existing* run
with `err == nil`. Taken at face value, `POST /bills` would answer `200`
describing a bill it never created while the caller's real bill sat untouched
behind it. `CreateBill` checks for an existing workflow explicitly; the reuse and
conflict policies remain the actual integrity guarantee, enforced server-side.

**Activity idempotency.** Temporal runs Activities at least once, so the ones
that write have to tolerate running twice. Archiving is `ON CONFLICT DO NOTHING`.
Remainder settlement is guarded by recording which bill last settled against the
customer, so a retry replays the recorded answer instead of consuming the carried
fraction a second time — `TestApplyRemainderIsIdempotent` covers it.

---

## Known gaps

Scoped out under the deadline, listed honestly rather than hidden:

- **Concurrent closes of the same customer's bills.** The settlement runs in a
  transaction with `SELECT ... FOR UPDATE`, so the arithmetic is safe. What is
  missing is an audit trail of which bill contributed which fraction.
- **Remainder history.** Only the current balance and the last settlement are
  stored, not the full sequence.
- **Remainder expiry / write-off policy.** A dormant customer's fraction is
  carried indefinitely.
- **Two concurrent `POST /bills` with the same ID** can both pass the existence
  check. Temporal still creates exactly one run so no fee is lost or duplicated;
  the loser just receives a success for a bill the winner opened.
- **Line item amounts are positive only.** No credits or refunds — the split
  arithmetic assumes non-negative totals.
- **No authentication.** All endpoints are `public`.

## How I would extend this

**Live FX rates.** Requirement 5 says "for the sake of simplicity, assume GEL
and USD", which reads as static rates being the intended scope. The shape the
extension would take:

- A cache-aside chain: in-memory L1 (few-second TTL) → the `exchange_rate` table
  as L2 → a live FX API as origin.
- Background refresh via a **Temporal Schedule** rather than Encore Cron,
  keeping "Temporal is the reliability layer" consistent. It would poll every N
  minutes, compute both rate directions, and upsert with a `last_updated` stamp.
- **Fail-closed**: if the stored rate is missing or staler than a threshold
  (say 2× the refresh interval), the conversion Activity errors rather than
  silently using a stale rate or making a synchronous third-party call
  mid-request. A failed conversion must not mutate bill state — the same rule
  the closed-bill rejection follows.

Nothing about that changes the Activity's contract, which is the point of
putting conversion behind one.

**Other directions.** Deploying the worker separately from the API so workflow
execution and HTTP traffic scale and fail independently; credits and refunds;
per-customer rate overrides; and an outbox for pushing closed invoices
downstream.
