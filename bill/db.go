package bill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"encore.dev/storage/sqldb"
	"github.com/shopspring/decimal"
)

// feesDB holds the three things that genuinely belong in Postgres: the exchange
// rate table, the customers whose carried remainders outlive any single bill,
// and the archive of closed bills. Everything about a *live* bill lives in its
// workflow.
var feesDB = sqldb.NewDatabase("fees", sqldb.DatabaseConfig{
	Migrations: "./migrations",
})

// ---------------------------------------------------------------------------
// Exchange rates
// ---------------------------------------------------------------------------

// errRateNotFound signals that no rate row exists for the requested direction.
var errRateNotFound = errors.New("exchange rate not found")

// lookupRate reads the stored rate for base->quote.
//
// There is no fallback to inverting the opposite direction and no fallback to a
// hardcoded default: a missing rate is an error, and the caller fails the
// conversion rather than guessing. A wrong number is worse than no number in a
// billing system.
func lookupRate(ctx context.Context, base, quote Currency) (decimal.Decimal, error) {
	var raw string
	err := feesDB.QueryRow(ctx, `
		SELECT rate::text
		FROM exchange_rate
		WHERE base_currency = $1 AND quote_currency = $2
	`, string(base), string(quote)).Scan(&raw)

	if errors.Is(err, sqldb.ErrNoRows) {
		return decimal.Zero, fmt.Errorf("%w: %s->%s", errRateNotFound, base, quote)
	} else if err != nil {
		return decimal.Zero, fmt.Errorf("query exchange rate %s->%s: %w", base, quote, err)
	}

	rate, err := decimal.NewFromString(raw)
	if err != nil {
		return decimal.Zero, fmt.Errorf("parse exchange rate %s->%s (%q): %w", base, quote, raw, err)
	}
	return rate, nil
}

// ---------------------------------------------------------------------------
// Customers
// ---------------------------------------------------------------------------

var (
	errCustomerNotFound = errors.New("customer not found")
	errCustomerExists   = errors.New("customer already exists")
)

// insertCustomer creates a customer with a zero carried remainder.
func insertCustomer(ctx context.Context, id string) (Customer, error) {
	var c Customer
	err := feesDB.QueryRow(ctx, `
		INSERT INTO customer (id) VALUES ($1)
		ON CONFLICT (id) DO NOTHING
		RETURNING id, remainder_micros_usd, created_at, updated_at
	`, id).Scan(&c.ID, &c.RemainderMicrosUSD, &c.CreatedAt, &c.UpdatedAt)

	if errors.Is(err, sqldb.ErrNoRows) {
		// ON CONFLICT DO NOTHING returns no row when the id was already taken.
		return Customer{}, fmt.Errorf("%w: %s", errCustomerExists, id)
	} else if err != nil {
		return Customer{}, fmt.Errorf("insert customer %s: %w", id, err)
	}

	c.RemainderDisplay = formatMicros(c.RemainderMicrosUSD)
	return c, nil
}

// loadCustomer reads a customer.
func loadCustomer(ctx context.Context, id string) (Customer, error) {
	var c Customer
	err := feesDB.QueryRow(ctx, `
		SELECT id, remainder_micros_usd, created_at, updated_at
		FROM customer WHERE id = $1
	`, id).Scan(&c.ID, &c.RemainderMicrosUSD, &c.CreatedAt, &c.UpdatedAt)

	if errors.Is(err, sqldb.ErrNoRows) {
		return Customer{}, fmt.Errorf("%w: %s", errCustomerNotFound, id)
	} else if err != nil {
		return Customer{}, fmt.Errorf("load customer %s: %w", id, err)
	}

	c.RemainderDisplay = formatMicros(c.RemainderMicrosUSD)
	return c, nil
}

// listCustomers returns customers for reporting, newest first.
func listCustomers(ctx context.Context, limit int) ([]Customer, error) {
	rows, err := feesDB.Query(ctx, `
		SELECT id, remainder_micros_usd, created_at, updated_at
		FROM customer ORDER BY created_at DESC LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("list customers: %w", err)
	}
	defer rows.Close()

	out := make([]Customer, 0, limit)
	for rows.Next() {
		var c Customer
		if err := rows.Scan(&c.ID, &c.RemainderMicrosUSD, &c.CreatedAt, &c.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan customer: %w", err)
		}
		c.RemainderDisplay = formatMicros(c.RemainderMicrosUSD)
		out = append(out, c)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------------------
// Sub-cent remainder carry-forward
// ---------------------------------------------------------------------------

// remainderSplit is the result of settling one bill against its customer's
// carried remainder.
type remainderSplit struct {
	RemainderApplied int64 // micro-USD carried in from prior bills
	ChargeableCents  int64 // whole cents the customer is billed
	NewRemainder     int64 // micro-USD carried out to the next bill
}

// applyRemainder settles grossMicros against the customer's carried remainder
// and persists the new one, returning the split.
//
// Two things make this safe to run under Temporal's at-least-once Activity
// execution:
//
//   - It runs in a transaction with SELECT ... FOR UPDATE, so two of the same
//     customer's bills closing concurrently serialize on the customer row
//     instead of interleaving a read-modify-write.
//   - It is idempotent per bill. The customer row records which bill last
//     settled against it and what that produced; a retry for the same bill
//     replays the recorded answer rather than consuming the remainder twice.
//     Without this, an Activity retry after a successful commit would charge
//     the carried fraction a second time.
func applyRemainder(ctx context.Context, customerID, billID string, grossMicros int64) (remainderSplit, error) {
	if grossMicros < 0 {
		return remainderSplit{}, fmt.Errorf("gross micros must not be negative, got %d", grossMicros)
	}

	tx, err := feesDB.Begin(ctx)
	if err != nil {
		return remainderSplit{}, fmt.Errorf("begin remainder tx: %w", err)
	}
	defer tx.Rollback()

	var (
		carried        int64
		lastBillID     *string
		lastApplied    *int64
		lastChargeable *int64
		lastRemainder  *int64
	)
	err = tx.QueryRow(ctx, `
		SELECT remainder_micros_usd, last_close_bill_id, last_close_applied_micros,
		       last_close_chargeable_cents, last_close_remainder_micros
		FROM customer WHERE id = $1
		FOR UPDATE
	`, customerID).Scan(&carried, &lastBillID, &lastApplied, &lastChargeable, &lastRemainder)

	if errors.Is(err, sqldb.ErrNoRows) {
		return remainderSplit{}, fmt.Errorf("%w: %s", errCustomerNotFound, customerID)
	} else if err != nil {
		return remainderSplit{}, fmt.Errorf("lock customer %s: %w", customerID, err)
	}

	// Replay: this bill already settled against this customer, so return what
	// that settlement produced instead of consuming the remainder a second
	// time. All three figures are recorded, so the replayed answer is identical
	// to the original rather than an approximation of it.
	if lastBillID != nil && *lastBillID == billID &&
		lastApplied != nil && lastChargeable != nil && lastRemainder != nil {
		return remainderSplit{
			RemainderApplied: *lastApplied,
			ChargeableCents:  *lastChargeable,
			NewRemainder:     *lastRemainder,
		}, nil
	}

	total := carried + grossMicros
	cents, newRemainder, err := splitMicros(total, settlementCurrency)
	if err != nil {
		return remainderSplit{}, err
	}

	_, err = tx.Exec(ctx, `
		UPDATE customer
		SET remainder_micros_usd        = $2,
		    last_close_bill_id          = $3,
		    last_close_applied_micros   = $4,
		    last_close_chargeable_cents = $5,
		    last_close_remainder_micros = $6,
		    updated_at                  = NOW()
		WHERE id = $1
	`, customerID, newRemainder, billID, carried, cents, newRemainder)
	if err != nil {
		return remainderSplit{}, fmt.Errorf("update customer %s remainder: %w", customerID, err)
	}

	if err := tx.Commit(); err != nil {
		return remainderSplit{}, fmt.Errorf("commit remainder tx: %w", err)
	}

	return remainderSplit{
		RemainderApplied: carried,
		ChargeableCents:  cents,
		NewRemainder:     newRemainder,
	}, nil
}

// ---------------------------------------------------------------------------
// Closed-bill archive
// ---------------------------------------------------------------------------

// archiveClosedBill writes the immutable snapshot of a closed bill.
//
// It is idempotent on bill_id. The archive write runs as a Temporal Activity,
// and Temporal guarantees at-least-once execution — so this will occasionally
// run twice for the same bill and must not produce two rows or an error.
func archiveClosedBill(ctx context.Context, snap BillSnapshot) error {
	items, err := json.Marshal(snap.State.LineItems)
	if err != nil {
		return fmt.Errorf("marshal line items for bill %s: %w", snap.State.BillID, err)
	}
	subtotals, err := json.Marshal(snap.State.Subtotals)
	if err != nil {
		return fmt.Errorf("marshal subtotals for bill %s: %w", snap.State.BillID, err)
	}
	settlement := snap.State.Settlement
	if settlement == nil {
		return fmt.Errorf("bill %s cannot be archived without a settlement", snap.State.BillID)
	}
	rates, err := json.Marshal(settlement.RatesApplied)
	if err != nil {
		return fmt.Errorf("marshal rates for bill %s: %w", snap.State.BillID, err)
	}

	_, err = feesDB.Exec(ctx, `
		INSERT INTO closed_bill (
			bill_id, customer_id, workflow_id, run_id, subtotals, line_items,
			line_item_count, converted_gross_micros, remainder_applied_micros,
			chargeable_cents, carried_remainder_micros, rates_applied,
			period_start, period_end, closed_at, close_reason
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
		ON CONFLICT (bill_id) DO NOTHING
	`,
		snap.State.BillID, snap.State.CustomerID, snap.WorkflowID, snap.RunID,
		subtotals, items, len(snap.State.LineItems),
		settlement.GrossMicros, settlement.RemainderAppliedMicros,
		settlement.Chargeable.Amount, settlement.CarriedRemainderMicros, rates,
		snap.State.PeriodStart, snap.State.PeriodEnd,
		snap.State.ClosedAt, string(*snap.State.CloseReason),
	)
	if err != nil {
		return fmt.Errorf("archive bill %s: %w", snap.State.BillID, err)
	}
	return nil
}

// errBillNotArchived signals the bill has no archive row (it never closed, or
// it never existed).
var errBillNotArchived = errors.New("bill not found in archive")

// loadArchivedBill reads a closed bill's snapshot back out of Postgres. This is
// the read path for bills whose workflow has completed and aged out of
// Temporal's retention window.
func loadArchivedBill(ctx context.Context, billID string) (BillState, error) {
	var (
		st           BillState
		rawSubtotals []byte
		rawItems     []byte
		rawRates     []byte
		settlement   Settlement
		chargeable   int64
		closedAt     time.Time
		reason       string
	)

	err := feesDB.QueryRow(ctx, `
		SELECT bill_id, customer_id, subtotals, line_items,
		       converted_gross_micros, remainder_applied_micros, chargeable_cents,
		       carried_remainder_micros, rates_applied,
		       period_start, period_end, closed_at, close_reason
		FROM closed_bill WHERE bill_id = $1
	`, billID).Scan(
		&st.BillID, &st.CustomerID, &rawSubtotals, &rawItems,
		&settlement.GrossMicros, &settlement.RemainderAppliedMicros, &chargeable,
		&settlement.CarriedRemainderMicros, &rawRates,
		&st.PeriodStart, &st.PeriodEnd, &closedAt, &reason,
	)

	if errors.Is(err, sqldb.ErrNoRows) {
		return BillState{}, fmt.Errorf("%w: %s", errBillNotArchived, billID)
	} else if err != nil {
		return BillState{}, fmt.Errorf("load archived bill %s: %w", billID, err)
	}

	if err := json.Unmarshal(rawItems, &st.LineItems); err != nil {
		return BillState{}, fmt.Errorf("unmarshal line items for bill %s: %w", billID, err)
	}
	if err := json.Unmarshal(rawSubtotals, &st.Subtotals); err != nil {
		return BillState{}, fmt.Errorf("unmarshal subtotals for bill %s: %w", billID, err)
	}
	if err := json.Unmarshal(rawRates, &settlement.RatesApplied); err != nil {
		return BillState{}, fmt.Errorf("unmarshal rates for bill %s: %w", billID, err)
	}

	cr := CloseReason(reason)
	settlement.Chargeable = NewMoney(chargeable, settlementCurrency)
	st.Status = StatusClosed
	st.LineItemCount = len(st.LineItems)
	st.ClosedAt = &closedAt
	st.CloseReason = &cr
	st.Settlement = &settlement
	return st, nil
}

// listArchivedBills returns closed bills newest-first, for reporting.
func listArchivedBills(ctx context.Context, customerID string, limit int) ([]BillView, error) {
	rows, err := feesDB.Query(ctx, `
		SELECT bill_id, customer_id, subtotals, chargeable_cents, line_item_count,
		       period_start, period_end, closed_at, close_reason
		FROM closed_bill
		WHERE ($1 = '' OR customer_id = $1)
		ORDER BY closed_at DESC
		LIMIT $2
	`, customerID, limit)
	if err != nil {
		return nil, fmt.Errorf("list archived bills: %w", err)
	}
	defer rows.Close()

	views := make([]BillView, 0, limit)
	for rows.Next() {
		var (
			v            BillView
			rawSubtotals []byte
			chargeable   int64
			closedAt     time.Time
			reason       string
		)
		if err := rows.Scan(&v.BillID, &v.CustomerID, &rawSubtotals, &chargeable,
			&v.LineItemCount, &v.PeriodStart, &v.PeriodEnd, &closedAt, &reason); err != nil {
			return nil, fmt.Errorf("scan archived bill: %w", err)
		}
		if err := json.Unmarshal(rawSubtotals, &v.Subtotals); err != nil {
			return nil, fmt.Errorf("unmarshal subtotals for bill %s: %w", v.BillID, err)
		}
		cr := CloseReason(reason)
		v.Status = StatusClosed
		v.GrandTotal = NewMoney(chargeable, settlementCurrency)
		v.ClosedAt = &closedAt
		v.CloseReason = &cr
		v.Source = "archive"
		v.LineItems = []LineItem{}
		views = append(views, v)
	}
	return views, rows.Err()
}
