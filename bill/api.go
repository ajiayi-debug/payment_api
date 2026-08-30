package bill

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"encore.dev/beta/errs"
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
)

// workflowIDFor maps a bill onto its workflow. One bill is one workflow, and
// the ID is derived rather than looked up — so routing a request to the right
// bill needs no database read, and Temporal's own uniqueness constraint on
// workflow IDs is what prevents two workflows ever backing the same bill.
func workflowIDFor(billID string) string { return "bill-" + billID }

// ---------------------------------------------------------------------------
// Customers
// ---------------------------------------------------------------------------

// CreateCustomerRequest creates a customer.
type CreateCustomerRequest struct {
	// CustomerID is optional; a UUID is generated when omitted.
	CustomerID string `json:"customer_id"`
}

// CreateCustomer registers a customer that bills can be raised against.
//
// A customer is a plain database row, not a workflow. It has no duration and no
// lifecycle of its own — it is an identity, plus the one number that has to
// outlive any individual bill: the carried sub-cent remainder.
//
//encore:api public method=POST path=/customers
func (s *Service) CreateCustomer(ctx context.Context, req *CreateCustomerRequest) (*Customer, error) {
	id := req.CustomerID
	if id == "" {
		id = uuid.NewString()
	}

	c, err := insertCustomer(ctx, id)
	if err != nil {
		if errors.Is(err, errCustomerExists) {
			return nil, &errs.Error{
				Code:    errs.AlreadyExists,
				Message: fmt.Sprintf("customer %s already exists", id),
			}
		}
		return nil, &errs.Error{Code: errs.Unavailable, Message: err.Error()}
	}
	return &c, nil
}

// GetCustomer returns a customer and their carried remainder balance.
//
//encore:api public method=GET path=/customers/:customerID
func (s *Service) GetCustomer(ctx context.Context, customerID string) (*Customer, error) {
	c, err := loadCustomer(ctx, customerID)
	if err != nil {
		if errors.Is(err, errCustomerNotFound) {
			return nil, &errs.Error{
				Code:    errs.NotFound,
				Message: fmt.Sprintf("customer %s not found", customerID),
			}
		}
		return nil, &errs.Error{Code: errs.Unavailable, Message: err.Error()}
	}
	return &c, nil
}

// ListCustomersParams carries paging for the customer listing.
type ListCustomersParams struct {
	Limit int `query:"limit"`
}

// ListCustomersResponse is the customer listing.
type ListCustomersResponse struct {
	Customers []Customer `json:"customers"`
}

// ListCustomers returns customers, newest first.
//
//encore:api public method=GET path=/customers
func (s *Service) ListCustomers(ctx context.Context, p *ListCustomersParams) (*ListCustomersResponse, error) {
	customers, err := listCustomers(ctx, clampLimit(p.Limit))
	if err != nil {
		return nil, &errs.Error{Code: errs.Unavailable, Message: err.Error()}
	}
	return &ListCustomersResponse{Customers: customers}, nil
}

func clampLimit(limit int) int {
	if limit <= 0 || limit > 200 {
		return 50
	}
	return limit
}

// ---------------------------------------------------------------------------
// POST /bills — open a new bill for a fee period
// ---------------------------------------------------------------------------

// CreateBillRequest opens a bill. Exactly one of the period fields is required:
// PeriodEnd for a fixed date, or PeriodDuration for a relative window.
type CreateBillRequest struct {
	// CustomerID is required. A bill is always raised for a customer, because
	// the customer is what carries the sub-cent remainder between bills.
	CustomerID string `json:"customer_id"`
	// BillID is optional. Supply one to make creation idempotent under retry;
	// omit it and the service generates a UUID.
	BillID string `json:"bill_id"`
	// PeriodEnd is an absolute end instant for the fee period (RFC 3339).
	// Required unless PeriodDuration is given.
	PeriodEnd *time.Time `json:"period_end"`
	// PeriodDuration is a Go duration string, e.g. "720h" or "30s". Ignored if
	// PeriodEnd is set. Short values are handy for watching the automatic
	// period-elapsed close happen.
	PeriodDuration string `json:"period_duration"`
}

// CreateBill starts the bill's workflow, which runs for the whole fee period.
//
//encore:api public method=POST path=/bills
func (s *Service) CreateBill(ctx context.Context, req *CreateBillRequest) (*BillView, error) {
	if req.CustomerID == "" {
		return nil, &errs.Error{
			Code:    errs.InvalidArgument,
			Message: "customer_id is required",
		}
	}
	// Fail here rather than at close. The customer's remainder is read during
	// settlement, and a bill that accrued fees for a month before discovering
	// its customer does not exist is a much worse failure than a rejected
	// create.
	if _, err := loadCustomer(ctx, req.CustomerID); err != nil {
		if errors.Is(err, errCustomerNotFound) {
			return nil, &errs.Error{
				Code:    errs.NotFound,
				Message: fmt.Sprintf("customer %s not found", req.CustomerID),
			}
		}
		return nil, &errs.Error{Code: errs.Unavailable, Message: err.Error()}
	}

	billID := req.BillID
	if billID == "" {
		billID = uuid.NewString()
	}

	start := time.Now().UTC()
	end, err := resolvePeriodEnd(start, req)
	if err != nil {
		return nil, err
	}

	in := StartBillInput{
		BillID:      billID,
		CustomerID:  req.CustomerID,
		PeriodStart: start,
		PeriodEnd:   end,
	}

	// Check for an existing bill before starting.
	//
	// This is not the integrity guarantee — the reuse and conflict policies
	// below are, and Temporal enforces them server-side. It is here because the
	// Go SDK does not surface a duplicate start as an error: when a workflow
	// with this ID already exists, ExecuteWorkflow returns a handle to the
	// *existing* run with err == nil. Without this check the endpoint would
	// answer 200 describing a bill it never created, while the caller's real
	// bill sat untouched behind it.
	//
	// Two concurrent creates racing on the same ID can both pass this check.
	// Temporal still creates exactly one run, so no fee is lost or duplicated;
	// the loser just receives a success for a bill the winner opened.
	if _, err := s.temporal.DescribeWorkflowExecution(ctx, workflowIDFor(billID), ""); err == nil {
		return nil, &errs.Error{
			Code:    errs.AlreadyExists,
			Message: fmt.Sprintf("bill %s already exists", billID),
		}
	} else {
		var notFound *serviceerror.NotFound
		if !errors.As(err, &notFound) {
			return nil, &errs.Error{
				Code:    errs.Unavailable,
				Message: fmt.Sprintf("could not check for existing bill %s: %v", billID, err),
			}
		}
	}

	_, err = s.temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        workflowIDFor(billID),
		TaskQueue: TaskQueue,
		// Re-using a bill ID must never quietly reset a bill that already has
		// fees on it, so both duplicate cases are made to fail loudly:
		//
		//   ReusePolicy    — a *closed* bill with this ID already exists.
		//   ConflictPolicy — an *open* bill with this ID is running right now.
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	}, BillWorkflow, in)
	if err != nil {
		// Retained as a backstop in case a future SDK version does surface
		// this; today the check above is what actually catches duplicates.
		var already *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &already) {
			return nil, &errs.Error{
				Code:    errs.AlreadyExists,
				Message: fmt.Sprintf("bill %s already exists", billID),
			}
		}
		return nil, &errs.Error{
			Code:    errs.Unavailable,
			Message: fmt.Sprintf("could not start bill workflow: %v", err),
		}
	}

	return &BillView{
		BillID:      billID,
		CustomerID:  req.CustomerID,
		Status:      StatusOpen,
		PeriodStart: start,
		PeriodEnd:   end,
		Subtotals:   map[string]Money{},
		GrandTotal:  NewMoney(0, settlementCurrency),
		LineItems:   []LineItem{},
		Source:      "workflow",
	}, nil
}

// resolvePeriodEnd works out when the fee period closes.
func resolvePeriodEnd(start time.Time, req *CreateBillRequest) (time.Time, error) {
	switch {
	case req.PeriodEnd != nil:
		end := req.PeriodEnd.UTC()
		if !end.After(start) {
			return time.Time{}, &errs.Error{
				Code:    errs.InvalidArgument,
				Message: "period_end must be in the future",
			}
		}
		return end, nil

	case req.PeriodDuration != "":
		d, err := time.ParseDuration(req.PeriodDuration)
		if err != nil {
			return time.Time{}, &errs.Error{
				Code:    errs.InvalidArgument,
				Message: fmt.Sprintf("invalid period_duration %q: %v", req.PeriodDuration, err),
			}
		}
		if d <= 0 {
			return time.Time{}, &errs.Error{
				Code:    errs.InvalidArgument,
				Message: "period_duration must be positive",
			}
		}
		return start.Add(d), nil

	default:
		// No default period.
		//
		// A bill is opened "at the start of a period", and a period has an end:
		// the service has no business deciding whether a customer is billed
		// weekly or quarterly. Inventing a default would mean a bill silently
		// settling on a date nobody chose, which is a poor failure mode for a
		// financial API — much worse than a rejected request.
		return time.Time{}, &errs.Error{
			Code: errs.InvalidArgument,
			Message: "a fee period is required: supply either period_duration " +
				`(e.g. "720h") or period_end (RFC 3339)`,
		}
	}
}

// ---------------------------------------------------------------------------
// POST /bills/:billID/line-items — accrue a fee
// ---------------------------------------------------------------------------

// AddLineItemRequest accrues one fee against an open bill.
type AddLineItemRequest struct {
	Description string `json:"description"`
	// AmountMinor is the amount in minor units — cents for USD, tetri for GEL.
	// 1250 means 12.50. Integers only; this API never accepts a float amount.
	AmountMinor int64 `json:"amount_minor"`
	// Currency is USD or GEL. The item is recorded in this currency and is not
	// converted — conversion happens once per currency when the bill is read or
	// closed, never per line item.
	Currency Currency `json:"currency"`
	// IdempotencyKey is optional but recommended. Retrying with the same key
	// and the same parameters returns the original result instead of charging
	// the fee twice. Reusing a key with *different* parameters is refused with
	// a 409 rather than silently replaying the first charge.
	IdempotencyKey string `json:"idempotency_key"`
}

// AddLineItem adds a line item to an existing open bill.
//
//encore:api public method=POST path=/bills/:billID/line-items
func (s *Service) AddLineItem(ctx context.Context, billID string, req *AddLineItemRequest) (*AddLineItemResult, error) {
	// The Update ID carries the payload fingerprint alongside the caller's key.
	// An identical retry therefore lands on the same ID and Temporal replays
	// the original result; a key reused with different parameters lands on a
	// different ID, reaches the workflow, and is refused there.
	updateID := uuid.NewString()
	if req.IdempotencyKey != "" {
		updateID = updateIDFor(req.IdempotencyKey,
			lineItemFingerprint(req.Description, req.AmountMinor, req.Currency))
	}

	handle, err := s.temporal.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID: workflowIDFor(billID),
		UpdateID:   updateID,
		UpdateName: UpdateAddLineItem,
		Args: []any{AddLineItemInput{
			Description:    req.Description,
			AmountMinor:    req.AmountMinor,
			Currency:       req.Currency,
			IdempotencyKey: req.IdempotencyKey,
		}},
		// Block until the update has actually been applied, so the HTTP
		// response reflects committed state rather than an accepted intent.
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return nil, s.mapWorkflowErr(ctx, billID, err)
	}

	var res AddLineItemResult
	if err := handle.Get(ctx, &res); err != nil {
		return nil, s.mapWorkflowErr(ctx, billID, err)
	}
	return &res, nil
}

// ---------------------------------------------------------------------------
// GET /bills/:billID — current state and converted grand total
// ---------------------------------------------------------------------------

// GetBillParams carries optional query parameters for reading a bill.
type GetBillParams struct {
	// DisplayCurrency renders the grand total in a currency other than USD,
	// e.g. ?display_currency=GEL. This is a presentation-time projection: the
	// per-currency subtotals are unaffected, and nothing about the bill's
	// stored state changes.
	//
	// Encore restricts query-string fields to built-in types, so this is a
	// plain string that gets validated into a Currency below.
	DisplayCurrency string `query:"display_currency"`
}

// GetBill returns the bill's status, its exact per-currency subtotals, and a
// grand total converted into a single currency.
//
// An open bill is read straight from its running workflow via a Temporal Query,
// which needs no database round-trip for the subtotals. A bill whose workflow
// has completed is served from the Postgres archive instead.
//
//encore:api public method=GET path=/bills/:billID
func (s *Service) GetBill(ctx context.Context, billID string, p *GetBillParams) (*BillView, error) {
	target := settlementCurrency
	if p.DisplayCurrency != "" {
		target = Currency(p.DisplayCurrency)
		if !target.Valid() {
			return nil, &errs.Error{
				Code:    errs.InvalidArgument,
				Message: fmt.Sprintf("unsupported display_currency %q, expected USD or GEL", target),
			}
		}
	}

	state, source, err := s.readBill(ctx, billID)
	if err != nil {
		return nil, err
	}

	view, err := s.project(ctx, state, source, target)
	if err != nil {
		return nil, err
	}
	return &view, nil
}

// readBill resolves a bill from the live workflow, falling back to the archive.
func (s *Service) readBill(ctx context.Context, billID string) (BillState, string, error) {
	enc, err := s.temporal.QueryWorkflow(ctx, workflowIDFor(billID), "", QueryGetBill)
	if err == nil {
		var state BillState
		if err := enc.Get(&state); err != nil {
			return BillState{}, "", &errs.Error{
				Code:    errs.Internal,
				Message: fmt.Sprintf("decode bill query result: %v", err),
			}
		}
		return state, "workflow", nil
	}

	// The workflow is gone or completed past its retention window. This is
	// exactly the case the archive exists for.
	archived, archErr := loadArchivedBill(ctx, billID)
	if archErr == nil {
		return archived, "archive", nil
	}
	if errors.Is(archErr, errBillNotArchived) {
		return BillState{}, "", &errs.Error{
			Code:    errs.NotFound,
			Message: fmt.Sprintf("bill %s not found", billID),
		}
	}
	return BillState{}, "", &errs.Error{
		Code:    errs.Unavailable,
		Message: fmt.Sprintf("could not read bill %s: %v", billID, archErr),
	}
}

// project turns the workflow's exact, unconverted state into an API response by
// adding the one thing the workflow deliberately does not compute: a single
// grand total in a chosen currency.
//
// For a closed bill the chargeable amount was already settled — including the
// carried remainder — so it is reported as-is rather than recomputed, and only
// re-expressed if a different display currency was asked for.
func (s *Service) project(ctx context.Context, state BillState, source string, target Currency) (BillView, error) {
	view := BillView{
		BillID:        state.BillID,
		CustomerID:    state.CustomerID,
		Status:        state.Status,
		PeriodStart:   state.PeriodStart,
		PeriodEnd:     state.PeriodEnd,
		Subtotals:     state.Subtotals,
		LineItems:     state.LineItems,
		LineItemCount: state.LineItemCount,
		ClosedAt:      state.ClosedAt,
		CloseReason:   state.CloseReason,
		Settlement:    state.Settlement,
		Source:        source,
	}
	if view.Subtotals == nil {
		view.Subtotals = map[string]Money{}
	}
	if view.LineItems == nil {
		view.LineItems = []LineItem{}
	}

	// Closed bill: the settled figure is authoritative. It is reported as-is,
	// not recomputed, so an invoice never changes because a rate moved after
	// it was issued.
	if state.Settlement != nil {
		settled := state.Settlement.Chargeable
		if target == settlementCurrency {
			view.GrandTotal = settled
			return view, nil
		}
		total, _, err := s.convertSubtotals(ctx,
			map[string]Money{string(settlementCurrency): settled}, target)
		if err != nil {
			return BillView{}, err
		}
		view.GrandTotal = total
		return view, nil
	}

	// Open bill: convert the exact subtotals at read time. This is an estimate
	// of what would be charged if the bill closed now, and it deliberately
	// excludes the customer's carried remainder — reading a bill must never
	// consume it, so repeated reads stay side-effect free and idempotent.
	total, _, err := s.convertSubtotals(ctx, state.Subtotals, target)
	if err != nil {
		return BillView{}, err
	}
	view.GrandTotal = total
	return view, nil
}

// convertSubtotals converts each currency subtotal into target and sums them,
// once per currency, returning the floored minor-unit total and the exact
// micro-unit total.
//
// This runs in the API layer rather than the workflow because a Temporal query
// handler cannot execute an Activity — it must be side-effect free and cannot
// schedule commands. It uses the same rate lookup and the same conversion
// arithmetic the Activity does, so an open bill's estimate and the settled
// figure are produced by identical code.
func (s *Service) convertSubtotals(ctx context.Context, subtotals map[string]Money, target Currency) (Money, int64, error) {
	currencies := make([]string, 0, len(subtotals))
	for cur := range subtotals {
		currencies = append(currencies, cur)
	}
	sort.Strings(currencies)

	var totalMicros int64
	for _, cur := range currencies {
		amount := subtotals[cur].Amount
		from := Currency(cur)

		if from == target {
			micros, err := minorToMicros(amount, from)
			if err != nil {
				return Money{}, 0, &errs.Error{Code: errs.Internal, Message: err.Error()}
			}
			totalMicros += micros
			continue
		}

		rate, err := lookupRate(ctx, from, target)
		if err != nil {
			return Money{}, 0, &errs.Error{
				Code:    errs.Unavailable,
				Message: fmt.Sprintf("no exchange rate available for %s->%s", from, target),
			}
		}
		micros, err := convertToMicros(amount, from, target, rate)
		if err != nil {
			return Money{}, 0, &errs.Error{Code: errs.Internal, Message: err.Error()}
		}
		totalMicros += micros
	}

	minor, _, err := splitMicros(totalMicros, target)
	if err != nil {
		return Money{}, 0, &errs.Error{Code: errs.Internal, Message: err.Error()}
	}
	return NewMoney(minor, target), totalMicros, nil
}

// ---------------------------------------------------------------------------
// POST /bills/:billID/close — close the bill and return the invoice
// ---------------------------------------------------------------------------

// CloseBillRequest closes a bill. The body is optional.
type CloseBillRequest struct {
	// IdempotencyKey is optional. Retrying a close with the same key returns
	// the original invoice instead of a conflict — useful when the first
	// response was lost in transit. Without a key, closing an already-closed
	// bill is a conflict.
	IdempotencyKey string `json:"idempotency_key"`
	// DisplayCurrency optionally renders the chargeable total in another
	// currency. The settled amount itself is always in USD.
	DisplayCurrency string `json:"display_currency"`
}

// CloseBill closes an active bill and returns the invoice: the per-currency
// subtotals actually charged, the settled chargeable total, and every line item
// making it up.
//
// The total is computed by the workflow from the items it actually accepted;
// the caller does not submit an expected total. There is nothing for the client
// and server to disagree about.
//
//encore:api public method=POST path=/bills/:billID/close
func (s *Service) CloseBill(ctx context.Context, billID string, req *CloseBillRequest) (*BillView, error) {
	target := settlementCurrency
	if req.DisplayCurrency != "" {
		target = Currency(req.DisplayCurrency)
		if !target.Valid() {
			return nil, &errs.Error{
				Code:    errs.InvalidArgument,
				Message: fmt.Sprintf("unsupported display_currency %q, expected USD or GEL", target),
			}
		}
	}

	// Default to a fresh update ID so a second, unrelated close attempt is
	// reported as a conflict. A caller that actually wants a safe retry opts in
	// with an idempotency key, exactly as it would when adding a line item.
	updateID := req.IdempotencyKey
	if updateID == "" {
		updateID = uuid.NewString()
	}

	handle, err := s.temporal.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowIDFor(billID),
		UpdateID:     updateID,
		UpdateName:   UpdateCloseBill,
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return nil, s.mapWorkflowErr(ctx, billID, err)
	}

	var state BillState
	if err := handle.Get(ctx, &state); err != nil {
		return nil, s.mapWorkflowErr(ctx, billID, err)
	}

	view, err := s.project(ctx, state, "workflow", target)
	if err != nil {
		return nil, err
	}
	return &view, nil
}

// ---------------------------------------------------------------------------
// GET /bills — closed bills, for reporting
// ---------------------------------------------------------------------------

// ListBillsParams carries filtering and paging for the closed-bill listing.
type ListBillsParams struct {
	CustomerID string `query:"customer_id"`
	Limit      int    `query:"limit"`
}

// ListBillsResponse is the archive listing.
type ListBillsResponse struct {
	Bills []BillView `json:"bills"`
}

// ListBills returns closed bills, newest first, from the Postgres archive.
//
// Reporting reads deliberately never touch Temporal: workflow history is an
// execution log with a retention policy, not a queryable system of record.
//
//encore:api public method=GET path=/bills
func (s *Service) ListBills(ctx context.Context, p *ListBillsParams) (*ListBillsResponse, error) {
	bills, err := listArchivedBills(ctx, p.CustomerID, clampLimit(p.Limit))
	if err != nil {
		return nil, &errs.Error{
			Code:    errs.Unavailable,
			Message: fmt.Sprintf("could not list bills: %v", err),
		}
	}
	return &ListBillsResponse{Bills: bills}, nil
}

// ---------------------------------------------------------------------------
// Error mapping
// ---------------------------------------------------------------------------

// mapWorkflowErr translates a Temporal failure into the right HTTP semantics.
//
// The interesting case is "workflow not found": that means either the bill was
// never created, or it closed and its workflow completed. Those are a 404 and a
// 409 respectively, and the archive is what tells them apart.
func (s *Service) mapWorkflowErr(ctx context.Context, billID string, err error) error {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		switch appErr.Type() {
		case errTypeBillClosed:
			return &errs.Error{Code: errs.Aborted, Message: appErr.Message()}
		case errTypeInvalidLineItem:
			return &errs.Error{Code: errs.InvalidArgument, Message: appErr.Message()}
		case errTypeIdempotencyReuse:
			// 409: the request conflicts with an earlier use of the same key.
			return &errs.Error{Code: errs.Aborted, Message: appErr.Message()}
		case errTypeRateUnavailable:
			return &errs.Error{
				Code:    errs.Unavailable,
				Message: fmt.Sprintf("currency conversion unavailable: %s", appErr.Message()),
			}
		case errTypeCustomerMissing:
			return &errs.Error{
				Code:    errs.FailedPrecondition,
				Message: fmt.Sprintf("cannot settle bill: %s", appErr.Message()),
			}
		}
	}

	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		if _, archErr := loadArchivedBill(ctx, billID); archErr == nil {
			return &errs.Error{
				Code:    errs.Aborted,
				Message: fmt.Sprintf("bill %s is closed and cannot be modified", billID),
			}
		}
		return &errs.Error{
			Code:    errs.NotFound,
			Message: fmt.Sprintf("bill %s not found", billID),
		}
	}

	return &errs.Error{
		Code:    errs.Unavailable,
		Message: fmt.Sprintf("bill operation failed: %v", err),
	}
}
