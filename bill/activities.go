package bill

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
)

// Activity names, referenced by the workflow. Registered as strings so the
// workflow never holds a direct function reference across the boundary.
const (
	activityConvertCurrency = "ConvertCurrency"
	activityApplyRemainder  = "ApplyRemainder"
	activityArchiveBill     = "ArchiveBill"
)

// Non-retryable failure types. Retrying these for 30 seconds will not conjure a
// missing rate or a missing customer; it only delays the caller's error.
const (
	errTypeRateUnavailable = "RateUnavailable"
	errTypeCustomerMissing = "CustomerMissing"
)

// ConvertRequest asks for one currency subtotal to be converted.
type ConvertRequest struct {
	AmountMinor int64    `json:"amount_minor"`
	From        Currency `json:"from"`
	To          Currency `json:"to"`
}

// ConvertResult is the converted amount plus the rate that produced it.
//
// The amount is in micro-units of the target currency and is deliberately not
// rounded to whole minor units — rounding is a single final step that happens
// once per bill, after the carried remainder has been added.
//
// The rate is returned so it can be recorded on the settlement: an invoice that
// says "28.43 USD" without saying which rate produced it is not auditable.
type ConvertResult struct {
	AmountMicros int64  `json:"amount_micros"`
	RateApplied  string `json:"rate_applied"`
}

// ConvertCurrency converts one currency subtotal into micro-units of another.
//
// This is called at most once per currency present on a bill — never per line
// item. That is the property that keeps the arithmetic exact: same-currency
// addition cannot lose precision, so accruing 10,000 GEL line items into a GEL
// subtotal is lossless, and only the single conversion of that finished
// subtotal can round at all.
//
// It is an Activity rather than workflow code because it reads the exchange
// rate table. Workflow code must be deterministic — it is re-executed from
// history on replay — so all I/O has to sit behind an Activity boundary. As a
// bonus, the rate that was used gets recorded permanently in workflow history,
// so a replay years later reproduces the original figure rather than today's.
func ConvertCurrency(ctx context.Context, req ConvertRequest) (ConvertResult, error) {
	if !req.From.Valid() {
		return ConvertResult{}, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("unsupported source currency %q", req.From), errTypeRateUnavailable, nil)
	}
	if !req.To.Valid() {
		return ConvertResult{}, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("unsupported target currency %q", req.To), errTypeRateUnavailable, nil)
	}

	// Short-circuit the identity conversion. USD->USD is a guaranteed 1.0, so
	// paying for a database round-trip to be told so is pure waste.
	if req.From == req.To {
		micros, err := minorToMicros(req.AmountMinor, req.From)
		if err != nil {
			return ConvertResult{}, temporal.NewNonRetryableApplicationError(
				err.Error(), errTypeRateUnavailable, err)
		}
		return ConvertResult{AmountMicros: micros, RateApplied: "1"}, nil
	}

	rate, err := lookupRate(ctx, req.From, req.To)
	if err != nil {
		if errors.Is(err, errRateNotFound) {
			return ConvertResult{}, temporal.NewNonRetryableApplicationError(
				err.Error(), errTypeRateUnavailable, err)
		}
		return ConvertResult{}, err // transient DB error: let Temporal retry
	}

	micros, err := convertToMicros(req.AmountMinor, req.From, req.To, rate)
	if err != nil {
		return ConvertResult{}, temporal.NewNonRetryableApplicationError(
			err.Error(), errTypeRateUnavailable, err)
	}

	return ConvertResult{AmountMicros: micros, RateApplied: rate.String()}, nil
}

// ApplyRemainderRequest settles a bill's converted gross against its customer's
// carried sub-cent remainder.
type ApplyRemainderRequest struct {
	CustomerID  string `json:"customer_id"`
	BillID      string `json:"bill_id"`
	GrossMicros int64  `json:"gross_micros"`
}

// ApplyRemainderResult is the split: what was carried in, what is charged, and
// what is carried out.
type ApplyRemainderResult struct {
	RemainderAppliedMicros int64 `json:"remainder_applied_micros"`
	ChargeableCents        int64 `json:"chargeable_cents"`
	NewRemainderMicros     int64 `json:"new_remainder_micros"`
}

// ApplyRemainder performs the Stripe-style sub-cent carry-forward.
//
// A bill's converted total can legitimately land between two cents. Discarding
// that fraction on every invoice means a customer accruing small amounts is
// never billed for them at all. Instead the fraction is persisted against the
// customer and added to their next bill before rounding, so fractions
// eventually accumulate into a real chargeable cent.
//
// This is I/O and a read-modify-write, so it lives in an Activity — both
// because workflow code must stay deterministic, and because the database row
// lock is what makes the read-modify-write safe.
func ApplyRemainder(ctx context.Context, req ApplyRemainderRequest) (ApplyRemainderResult, error) {
	split, err := applyRemainder(ctx, req.CustomerID, req.BillID, req.GrossMicros)
	if err != nil {
		if errors.Is(err, errCustomerNotFound) {
			return ApplyRemainderResult{}, temporal.NewNonRetryableApplicationError(
				err.Error(), errTypeCustomerMissing, err)
		}
		return ApplyRemainderResult{}, err // transient DB error: let Temporal retry
	}
	return ApplyRemainderResult{
		RemainderAppliedMicros: split.RemainderApplied,
		ChargeableCents:        split.ChargeableCents,
		NewRemainderMicros:     split.NewRemainder,
	}, nil
}

// BillSnapshot is the immutable record written when a bill closes.
type BillSnapshot struct {
	State      BillState `json:"state"`
	WorkflowID string    `json:"workflow_id"`
	RunID      string    `json:"run_id"`
	ArchivedAt time.Time `json:"archived_at"`
}

// ArchiveBill persists a closed bill's snapshot to Postgres.
//
// Running this as an Activity — rather than having the API handler write the
// row after the close call returns — is the whole reliability argument for
// Temporal here. If the process dies between "bill closed" and "row written",
// Temporal retries the Activity until it succeeds. There is no window in which
// a bill is closed but unrecorded.
func ArchiveBill(ctx context.Context, snap BillSnapshot) error {
	return archiveClosedBill(ctx, snap)
}
