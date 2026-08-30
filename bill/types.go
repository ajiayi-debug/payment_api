// Package bill implements the PaveBank Fees API.
//
// A bill is modelled as a long-running Temporal workflow that lives for the
// duration of a fee period. Line items accrue against it progressively via
// Temporal Updates and are stored in the currency they were charged in, never
// converted on the way in. The workflow keeps one exact subtotal per currency;
// conversion into a single billable figure happens once, at the boundary —
// when the bill is read, and when it closes.
//
// Once a bill closes, a snapshot is archived to Postgres so reporting never has
// to go through Temporal's workflow history.
package bill

import "time"

// Currency is an ISO-4217 code. This submission is scoped to GEL and USD.
type Currency string

const (
	USD Currency = "USD"
	GEL Currency = "GEL"
)

// settlementCurrency is the currency a bill's grand total is expressed in.
const settlementCurrency = USD

// Valid reports whether c is a currency this service knows how to handle.
func (c Currency) Valid() bool {
	switch c {
	case USD, GEL:
		return true
	}
	return false
}

// BillStatus is the bill's lifecycle state.
//
//	OPEN ──add line items──▶ OPEN
//	  │
//	  ├── close requested ──▶ CLOSED
//	  └── period elapsed  ──▶ CLOSED
//
// CLOSED is terminal: the workflow completes and no further mutation is
// possible, which is what makes requirement 4 (reject writes to a closed bill)
// enforceable rather than merely checked.
type BillStatus string

const (
	StatusOpen   BillStatus = "OPEN"
	StatusClosed BillStatus = "CLOSED"
)

// CloseReason records which of the two paths closed the bill.
type CloseReason string

const (
	ClosedByRequest CloseReason = "CLOSE_REQUESTED"
	ClosedByPeriod  CloseReason = "PERIOD_ELAPSED"
)

// Money is an exact monetary amount held in minor units (cents / tetri).
//
// Amounts are never floats. A float64 cannot represent 0.10 exactly, and fee
// accrual is a long chain of additions where that error compounds.
type Money struct {
	// Amount is the value in minor units, e.g. 1250 == 12.50.
	Amount int64 `json:"amount"`
	// Currency is the unit Amount is denominated in.
	Currency Currency `json:"currency"`
	// Display is a human-readable rendering, e.g. "12.50". Output only.
	Display string `json:"display"`
}

// LineItem is a single fee accrued against a bill.
//
// It records the amount exactly as submitted and never anything derived from
// it. No conversion happens when a line item is added — that is the whole point
// of the per-currency ledger: summing many GEL items in GEL is exact, so the
// only place precision can be lost is a conversion, and there is now at most
// one conversion per currency for the entire bill.
type LineItem struct {
	ID          string `json:"id"`
	Description string `json:"description"`
	// Amount is what the caller submitted, in the currency they submitted it in.
	Amount  Money     `json:"amount"`
	AddedAt time.Time `json:"added_at"`
}

// BillState is the bill exactly as the workflow holds it: exact, unconverted,
// and free of any read-time projection. It is what the Temporal Query returns
// and what the close Update returns.
type BillState struct {
	BillID      string     `json:"bill_id"`
	CustomerID  string     `json:"customer_id"`
	Status      BillStatus `json:"status"`
	PeriodStart time.Time  `json:"period_start"`
	PeriodEnd   time.Time  `json:"period_end"`

	// Subtotals is one exact running sum per currency present on the bill,
	// each in that currency's own minor units. No conversion has touched these.
	Subtotals map[string]Money `json:"subtotals"`

	LineItems     []LineItem `json:"line_items"`
	LineItemCount int        `json:"line_item_count"`

	// The fields below are populated only once the bill has closed.

	ClosedAt    *time.Time   `json:"closed_at,omitempty"`
	CloseReason *CloseReason `json:"close_reason,omitempty"`

	// Settlement is the arithmetic that produced the final charge, kept so an
	// invoice can be audited without re-deriving it from today's rates.
	Settlement *Settlement `json:"settlement,omitempty"`
}

// Settlement records how a closed bill's per-currency subtotals became a single
// chargeable amount, including the customer's carried sub-cent remainder.
//
// All micro figures are micro-USD: millionths of a dollar, so 1 cent = 10,000
// micros. Carrying the intermediate value at that resolution is what lets the
// leftover fraction survive to the customer's next bill instead of being
// rounded away on every invoice.
type Settlement struct {
	// GrossMicros is the subtotals converted to USD and summed, before the
	// customer's carried remainder is applied.
	GrossMicros int64 `json:"gross_micros"`
	// RemainderAppliedMicros is the fraction carried in from prior bills.
	RemainderAppliedMicros int64 `json:"remainder_applied_micros"`
	// Chargeable is the whole-cent amount the customer is actually billed.
	Chargeable Money `json:"chargeable"`
	// CarriedRemainderMicros is the leftover fraction carried out to the
	// customer's next bill. Always less than one cent.
	CarriedRemainderMicros int64 `json:"carried_remainder_micros"`
	// RatesApplied is the rate used per source currency, e.g. {"GEL": "0.37037037"}.
	// USD is absent: no conversion is performed on the settlement currency.
	RatesApplied map[string]string `json:"rates_applied"`
}

// BillView is the API's read model: a BillState plus the read-time conversions
// the API layer adds on top of it.
type BillView struct {
	BillID      string     `json:"bill_id"`
	CustomerID  string     `json:"customer_id"`
	Status      BillStatus `json:"status"`
	PeriodStart time.Time  `json:"period_start"`
	PeriodEnd   time.Time  `json:"period_end"`

	// Subtotals is the exact per-currency breakdown, unconverted.
	Subtotals map[string]Money `json:"subtotals"`

	// GrandTotal is the subtotals converted into one currency, in that
	// currency's minor units — the same representation as every other amount
	// in this API.
	//
	// It means one thing in both states, with Status carrying the difference:
	// while the bill is OPEN it is what would be charged if the bill closed
	// now, and it deliberately excludes the customer's carried remainder
	// because reading a bill must not consume it. Once CLOSED it is the
	// settled, chargeable amount.
	//
	// Sub-minor-unit precision is deliberately not exposed here. The exact
	// figures live in Settlement, which is the audit record for how this
	// number was produced; and Subtotals are always exact and unconverted, so
	// a bill worth a third of a cent still reports its 1 tetri faithfully even
	// though the grand total rounds to 0.00.
	GrandTotal Money `json:"grand_total"`

	LineItems     []LineItem `json:"line_items"`
	LineItemCount int        `json:"line_item_count"`

	ClosedAt    *time.Time   `json:"closed_at,omitempty"`
	CloseReason *CloseReason `json:"close_reason,omitempty"`
	Settlement  *Settlement  `json:"settlement,omitempty"`

	// Source records where this view was read from: "workflow" for a live
	// Temporal query, "archive" for the Postgres snapshot of a closed bill.
	Source string `json:"source"`
}

// Customer is the persistent entity a bill belongs to.
//
// It exists for one reason beyond identity: to hold the sub-cent remainder that
// has to survive between bills.
type Customer struct {
	ID string `json:"id"`
	// RemainderMicrosUSD is the sub-cent fraction carried forward to this
	// customer's next bill, in micro-USD. Always in [0, 10000).
	RemainderMicrosUSD int64 `json:"remainder_micros_usd"`
	// RemainderDisplay renders that fraction as USD for humans, e.g. "0.003704".
	RemainderDisplay string    `json:"remainder_display"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}
