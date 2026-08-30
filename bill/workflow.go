package bill

import (
	"fmt"
	"sort"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// TaskQueue is the single queue this service's worker polls.
const TaskQueue = "fees-bill-task-queue"

// Update / Query names. These are the workflow's public contract, so they are
// constants shared by the workflow and the API layer that calls into it.
const (
	UpdateAddLineItem = "addLineItem"
	UpdateCloseBill   = "closeBill"
	QueryGetBill      = "getBill"
)

// Rejection types returned by the Update validators. These are carried on the
// error all the way back to the API layer, which maps them onto HTTP status
// codes — so the workflow decides *why* a write was refused and the transport
// layer only decides how to spell it.
const (
	errTypeBillClosed       = "BillClosed"
	errTypeInvalidLineItem  = "InvalidLineItem"
	errTypeIdempotencyReuse = "IdempotencyKeyReused"
)

// StartBillInput is the workflow argument, supplied when the fee period opens.
type StartBillInput struct {
	BillID      string    `json:"bill_id"`
	CustomerID  string    `json:"customer_id"`
	PeriodStart time.Time `json:"period_start"`
	PeriodEnd   time.Time `json:"period_end"`
}

// AddLineItemInput is the Update argument for accruing a fee.
type AddLineItemInput struct {
	Description string   `json:"description"`
	AmountMinor int64    `json:"amount_minor"`
	Currency    Currency `json:"currency"`
	// IdempotencyKey is the caller's key, carried into the workflow so a reuse
	// with different parameters can be detected and refused.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

// AddLineItemResult returns the accepted item and the subtotal it landed in, so
// the caller sees the effect of its own write without a follow-up query.
//
// Note what is absent: no converted amount and no grand total. Adding a line
// item performs no conversion at all, so there is no USD figure to report yet —
// and inventing one per item is precisely the bug this design removes.
type AddLineItemResult struct {
	LineItem LineItem `json:"line_item"`
	// Subtotal is the running total for this line item's own currency, exact.
	Subtotal Money `json:"subtotal"`
	// Subtotals is every currency's running subtotal, exact.
	Subtotals map[string]Money `json:"subtotals"`
}

// billState is the workflow's in-memory state. It is the single source of truth
// for an open bill — deliberately not mirrored into Postgres while the bill is
// live, so there is exactly one writer and no read-modify-write race.
type billState struct {
	input     StartBillInput
	lineItems []LineItem
	// subtotals maps currency -> exact running sum in that currency's own minor
	// units. Same-currency addition is exact, so this can never drift no matter
	// how many line items accrue.
	subtotals map[string]int64

	closed      bool
	closing     bool // close accepted, draining in-flight work
	settling    bool // a close attempt is running its activities right now
	closedAt    time.Time
	closeReason CloseReason
	settlement  *Settlement

	// seenKeys maps each idempotency key the bill has accepted to the
	// fingerprint of the line item it accepted under that key, so the same key
	// coming back with different parameters can be refused.
	seenKeys map[string]string

	// inFlight counts Update handlers that have been admitted but are still
	// awaiting an Activity.
	inFlight int
}

// BillWorkflow is one bill, for one fee period.
//
// The workflow runs for the whole period, accepting Updates as fees accrue, and
// completes when the bill closes — either because a close was requested or
// because the period elapsed.
func BillWorkflow(ctx workflow.Context, in StartBillInput) (BillState, error) {
	state := &billState{
		input:     in,
		subtotals: map[string]int64{},
		seenKeys:  map[string]string{},
	}
	log := workflow.GetLogger(ctx)

	// Read-only view of the bill. Serving this from workflow memory is why
	// "what is on this bill right now?" costs no database round-trip.
	//
	// Note that this returns the *unconverted* per-currency subtotals. A query
	// handler cannot execute an Activity — it must be side-effect free and
	// cannot schedule commands — so the conversion into a single grand total is
	// done by the API layer after this returns. That is the correct split
	// anyway: the conversion is a read-time projection, not bill state.
	if err := workflow.SetQueryHandler(ctx, QueryGetBill, func() (BillState, error) {
		return state.snapshot(), nil
	}); err != nil {
		return BillState{}, fmt.Errorf("register query handler: %w", err)
	}

	// Accrual. Modelled as an Update rather than a Signal because the caller
	// needs a synchronous answer: a Signal is fire-and-forget and could not
	// report back "rejected, this bill is closed" (requirement 4).
	err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateAddLineItem,
		state.addLineItem,
		workflow.UpdateHandlerOptions{Validator: state.validateAddLineItem},
	)
	if err != nil {
		return BillState{}, fmt.Errorf("register %s handler: %w", UpdateAddLineItem, err)
	}

	err = workflow.SetUpdateHandlerWithOptions(ctx, UpdateCloseBill,
		state.closeBill,
		workflow.UpdateHandlerOptions{Validator: state.validateClose},
	)
	if err != nil {
		return BillState{}, fmt.Errorf("register %s handler: %w", UpdateCloseBill, err)
	}

	// Wait for an explicit close, or for the fee period to elapse.
	//
	// This timer is a large part of why Temporal is here. A billing period is
	// days or months long; expressing that as a durable timer inside the
	// workflow means no cron sweeper, no "find bills that should have closed"
	// reconciliation job, and no risk of a period silently never closing
	// because a scheduler missed a tick.
	periodRemaining := in.PeriodEnd.Sub(workflow.Now(ctx))
	elapsed, err := workflow.AwaitWithTimeout(ctx, periodRemaining, func() bool {
		return state.closed
	})
	if err != nil {
		return BillState{}, fmt.Errorf("awaiting bill close: %w", err)
	}

	if !elapsed {
		// Period ran out with no close request. Close it ourselves so the
		// period always terminates with a final, settled total.
		log.Info("fee period elapsed, closing bill automatically", "bill_id", in.BillID)
		if err := state.finalize(ctx, ClosedByPeriod); err != nil {
			return BillState{}, err
		}
	}

	// Do not complete while an Update handler is still running: completing the
	// workflow out from under an in-flight handler would strand its caller.
	if err := workflow.Await(ctx, func() bool {
		return workflow.AllHandlersFinished(ctx)
	}); err != nil {
		return BillState{}, fmt.Errorf("draining handlers: %w", err)
	}

	log.Info("bill closed",
		"bill_id", in.BillID,
		"customer_id", in.CustomerID,
		"chargeable_cents", state.settlement.Chargeable.Amount,
		"line_items", len(state.lineItems),
		"reason", state.closeReason,
	)
	return state.snapshot(), nil
}

// validateAddLineItem rejects a line item before it is written to workflow
// history. A rejected Update leaves no trace in the bill's history at all,
// which is the correct outcome: a fee that was never accepted is not an event
// that happened.
func (s *billState) validateAddLineItem(in AddLineItemInput) error {
	// Requirement 4: a closed bill has already been charged, so it cannot
	// accrue anything further. `closing` is checked too — once a close has been
	// admitted, the total it returns must be final, so the window is shut
	// immediately rather than when the close finishes settling.
	if s.closed || s.closing {
		return temporal.NewApplicationError(
			fmt.Sprintf("bill %s is closed and cannot accept new line items", s.input.BillID),
			errTypeBillClosed)
	}
	if in.Description == "" {
		return temporal.NewApplicationError("description is required", errTypeInvalidLineItem)
	}
	if in.AmountMinor <= 0 {
		return temporal.NewApplicationError(
			fmt.Sprintf("amount_minor must be positive, got %d", in.AmountMinor),
			errTypeInvalidLineItem)
	}
	if !in.Currency.Valid() {
		return temporal.NewApplicationError(
			fmt.Sprintf("unsupported currency %q, expected USD or GEL", in.Currency),
			errTypeInvalidLineItem)
	}

	// An idempotency key promises "this is the same request as before". If the
	// parameters differ, that promise is false and the caller has a bug —
	// refuse rather than pick one of the two charges.
	//
	// A key reused with *identical* parameters never reaches here: it produces
	// the same Update ID, so Temporal replays the original result without
	// involving the workflow at all. Only a genuine mismatch gets this far.
	if in.IdempotencyKey != "" {
		want := lineItemFingerprint(in.Description, in.AmountMinor, in.Currency)
		if got, seen := s.seenKeys[in.IdempotencyKey]; seen && got != want {
			return temporal.NewApplicationError(
				fmt.Sprintf("idempotency key %q was already used on bill %s with different "+
					"parameters; use a new key for a different charge",
					in.IdempotencyKey, s.input.BillID),
				errTypeIdempotencyReuse)
		}
	}
	return nil
}

// addLineItem accrues one fee against the open bill.
//
// This handler performs no I/O and never yields: the amount is recorded in the
// currency it arrived in and added to that currency's exact subtotal. No
// conversion, no Activity, no rounding. A line item worth a fraction of a US
// cent is therefore recorded at full value rather than truncated to nothing.
func (s *billState) addLineItem(ctx workflow.Context, in AddLineItemInput) (AddLineItemResult, error) {
	cur := string(in.Currency)

	item := LineItem{
		ID:          fmt.Sprintf("li-%03d", len(s.lineItems)+1),
		Description: in.Description,
		Amount:      NewMoney(in.AmountMinor, in.Currency),
		AddedAt:     workflow.Now(ctx),
	}

	s.lineItems = append(s.lineItems, item)
	s.subtotals[cur] += in.AmountMinor
	if in.IdempotencyKey != "" {
		s.seenKeys[in.IdempotencyKey] = lineItemFingerprint(in.Description, in.AmountMinor, in.Currency)
	}

	return AddLineItemResult{
		LineItem:  item,
		Subtotal:  NewMoney(s.subtotals[cur], in.Currency),
		Subtotals: s.subtotalsMoney(),
	}, nil
}

// validateClose rejects a second close on an already-closed bill.
func (s *billState) validateClose() error {
	// Only a *settled* bill refuses a close. A bill that is merely `closing`
	// had an earlier attempt fail part-way, and that attempt must be
	// retryable — otherwise one transient failure would strand the bill with
	// no way to ever close it.
	//
	// Note the asymmetry with validateAddLineItem, which still refuses on
	// `closing`. That is deliberate: once a close has been admitted the
	// invoice total is fixed, and a retry has to settle the same figure the
	// first attempt did. Letting new line items in between attempts would
	// change the total behind the settlement's back — and the remainder
	// Activity is idempotent per bill, so it would replay the original
	// answer and silently under-bill the newly added items.
	if s.closed {
		return temporal.NewApplicationError(
			fmt.Sprintf("bill %s is already closed", s.input.BillID), errTypeBillClosed)
	}
	return nil
}

// closeBill finalizes the bill and returns the settled invoice.
func (s *billState) closeBill(ctx workflow.Context) (BillState, error) {
	if err := s.finalize(ctx, ClosedByRequest); err != nil {
		return BillState{}, err
	}
	return s.snapshot(), nil
}

// finalize is the shared close path for both the requested and period-elapsed
// cases: shut the door, drain in-flight work, convert once per currency, settle
// against the customer's carried remainder, then durably archive.
func (s *billState) finalize(ctx workflow.Context, reason CloseReason) error {
	// Converge on an in-flight close rather than starting a second one.
	//
	// Two closes arriving in the same workflow task both pass validation —
	// neither has set `closed` yet, and a validator may not mutate state, so
	// the second cannot be rejected at admission. Without this, both would run
	// the settlement concurrently: the Activities are idempotent so the money
	// stays right, but each caller would be handed an invoice stamped with its
	// own closedAt. Waiting here means every concurrent closer returns the
	// same invoice.
	if s.settling {
		if err := workflow.Await(ctx, func() bool { return !s.settling }); err != nil {
			return fmt.Errorf("awaiting in-flight close: %w", err)
		}
		if s.closed {
			return nil // someone else settled it; our caller returns their invoice
		}
		// The in-flight attempt failed. Fall through and try again.
	}
	s.settling = true
	defer func() { s.settling = false }()

	// Shut the door synchronously — before any yield — so no accrual can slip
	// in between the decision to close and the total being computed.
	s.closing = true

	// Drain handlers that were already admitted. Adding a line item does not
	// yield today, so this is a no-op in practice; it is kept because that is a
	// property of the current handler, not a guarantee of the design, and a
	// future handler that does yield would otherwise be silently dropped from
	// the invoice while its caller was told it succeeded.
	if err := workflow.Await(ctx, func() bool { return s.inFlight == 0 }); err != nil {
		return fmt.Errorf("draining in-flight line items: %w", err)
	}

	convertCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        100 * time.Millisecond,
			BackoffCoefficient:     2.0,
			MaximumInterval:        2 * time.Second,
			MaximumAttempts:        5,
			NonRetryableErrorTypes: []string{errTypeRateUnavailable},
		},
	})

	// Convert once per currency present on the bill.
	//
	// The iteration order is sorted rather than the map's own order. Go
	// randomizes map iteration, and issuing Activity calls in a different order
	// on replay would not match the recorded history — a determinism violation
	// that would wedge the workflow. Sorting makes the order a property of the
	// data instead of the runtime.
	currencies := make([]string, 0, len(s.subtotals))
	for cur := range s.subtotals {
		currencies = append(currencies, cur)
	}
	sort.Strings(currencies)

	var grossMicros int64
	rates := map[string]string{}

	for _, cur := range currencies {
		amount := s.subtotals[cur]

		if Currency(cur) == settlementCurrency {
			// No conversion to perform, and no reason to pay an Activity
			// round-trip to be told that USD is USD. Widening to micros is
			// exact integer arithmetic and safe in workflow code.
			micros, err := minorToMicros(amount, settlementCurrency)
			if err != nil {
				return fmt.Errorf("widen %s subtotal: %w", cur, err)
			}
			grossMicros += micros
			continue
		}

		var conv ConvertResult
		err := workflow.ExecuteActivity(convertCtx, activityConvertCurrency, ConvertRequest{
			AmountMinor: amount,
			From:        Currency(cur),
			To:          settlementCurrency,
		}).Get(convertCtx, &conv)
		if err != nil {
			// A subtotal that cannot be priced must not half-settle: no state
			// is committed on any path that returns an error here, so the
			// close can be retried once rates are available. The bill stays
			// shut to new line items in the meantime, so the retry settles
			// exactly the figure this attempt was going to.
			return fmt.Errorf("convert %s subtotal to %s: %w", cur, settlementCurrency, err)
		}

		grossMicros += conv.AmountMicros
		rates[cur] = conv.RateApplied
	}

	// Settle against the customer's carried sub-cent remainder, and round to
	// whole cents exactly once — here, at the very end, after every conversion
	// and after the carried fraction has been folded in.
	remainderCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        200 * time.Millisecond,
			BackoffCoefficient:     2.0,
			MaximumInterval:        5 * time.Second,
			MaximumAttempts:        10,
			NonRetryableErrorTypes: []string{errTypeCustomerMissing},
		},
	})

	var settled ApplyRemainderResult
	err := workflow.ExecuteActivity(remainderCtx, activityApplyRemainder, ApplyRemainderRequest{
		CustomerID:  s.input.CustomerID,
		BillID:      s.input.BillID,
		GrossMicros: grossMicros,
	}).Get(remainderCtx, &settled)
	if err != nil {
		return fmt.Errorf("apply carried remainder for bill %s: %w", s.input.BillID, err)
	}

	// Build the invoice as local values rather than committing it to the
	// workflow's state yet.
	//
	// The commit happens only after the archive Activity succeeds, further
	// down. Setting `closed` here instead would release the main goroutine's
	// `Await(state.closed)` the moment the archive was scheduled — so an
	// archive that exhausted its retries would still let the workflow complete,
	// leaving a bill closed to its customer with no row in the system of
	// record. That is precisely the window this design claims not to have.
	closedAt := workflow.Now(ctx)
	settlement := &Settlement{
		GrossMicros:            grossMicros,
		RemainderAppliedMicros: settled.RemainderAppliedMicros,
		Chargeable:             NewMoney(settled.ChargeableCents, settlementCurrency),
		CarriedRemainderMicros: settled.NewRemainderMicros,
		RatesApplied:           rates,
	}

	// Archive before committing. Temporal retries this, so in the common case
	// the bill is durably recorded before anyone is told it closed.
	info := workflow.GetInfo(ctx)
	archiveCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    10,
		},
	})

	err = workflow.ExecuteActivity(archiveCtx, activityArchiveBill, BillSnapshot{
		State:      s.snapshotClosed(closedAt, reason, settlement),
		WorkflowID: info.WorkflowExecution.ID,
		RunID:      info.WorkflowExecution.RunID,
		ArchivedAt: closedAt,
	}).Get(archiveCtx, nil)
	if err != nil {
		return fmt.Errorf("archive closed bill %s: %w", s.input.BillID, err)
	}

	// Committed. From here the bill is settled and archived, the workflow is
	// free to complete, and no further mutation is possible.
	s.closed = true
	s.closedAt = closedAt
	s.closeReason = reason
	s.settlement = settlement
	return nil
}

// snapshotClosed builds the read model for a bill that is being closed, from
// values that have not yet been committed to the workflow's state.
//
// It exists so the archive Activity can be handed the finished invoice before
// the workflow itself commits to it — the ordering that makes "the workflow
// completed" imply "the invoice is in Postgres".
func (s *billState) snapshotClosed(closedAt time.Time, reason CloseReason, settlement *Settlement) BillState {
	st := s.snapshot()
	st.Status = StatusClosed
	st.ClosedAt = &closedAt
	st.CloseReason = &reason
	st.Settlement = settlement
	return st
}

// snapshot builds the workflow's read model — exact, unconverted, no
// projections. Both the Query handler and the close Update return this.
func (s *billState) snapshot() BillState {
	st := BillState{
		BillID:        s.input.BillID,
		CustomerID:    s.input.CustomerID,
		Status:        StatusOpen,
		PeriodStart:   s.input.PeriodStart,
		PeriodEnd:     s.input.PeriodEnd,
		Subtotals:     s.subtotalsMoney(),
		LineItems:     s.itemsCopy(),
		LineItemCount: len(s.lineItems),
	}
	if s.closed {
		closedAt, reason := s.closedAt, s.closeReason
		st.Status = StatusClosed
		st.ClosedAt = &closedAt
		st.CloseReason = &reason
		st.Settlement = s.settlement
	}
	return st
}

// subtotalsMoney renders the exact per-currency subtotals for a response.
func (s *billState) subtotalsMoney() map[string]Money {
	out := make(map[string]Money, len(s.subtotals))
	for cur, amount := range s.subtotals {
		out[cur] = NewMoney(amount, Currency(cur))
	}
	return out
}

// itemsCopy returns a defensive copy so a query response can never alias — and
// therefore never mutate — live workflow state.
func (s *billState) itemsCopy() []LineItem {
	out := make([]LineItem, len(s.lineItems))
	copy(out, s.lineItems)
	return out
}
