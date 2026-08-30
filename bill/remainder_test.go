package bill

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// newTestCustomer creates a customer with a unique id for a single test.
func newTestCustomer(t *testing.T, ctx context.Context) string {
	t.Helper()
	id := "cust-" + uuid.NewString()
	_, err := insertCustomer(ctx, id)
	require.NoError(t, err)
	return id
}

func TestInsertCustomerRejectsDuplicates(t *testing.T) {
	ctx := context.Background()
	id := newTestCustomer(t, ctx)

	_, err := insertCustomer(ctx, id)
	require.ErrorIs(t, err, errCustomerExists)
}

func TestLoadCustomerNotFound(t *testing.T) {
	_, err := loadCustomer(context.Background(), "cust-does-not-exist")
	require.ErrorIs(t, err, errCustomerNotFound)
}

// TestRemainderCarriesAcrossBills walks a customer through three bills, each
// worth a third of a cent. Individually none of them is chargeable; together
// they must eventually produce a real cent rather than vanishing.
func TestRemainderCarriesAcrossBills(t *testing.T) {
	ctx := context.Background()
	customer := newTestCustomer(t, ctx)

	// 3_700 micro-USD == 0.0037 USD, the value of one tetri.
	const perBill = 3_700

	first, err := applyRemainder(ctx, customer, "bill-1", perBill)
	require.NoError(t, err)
	require.Equal(t, int64(0), first.RemainderApplied, "nothing carried in on the first bill")
	require.Equal(t, int64(0), first.ChargeableCents, "0.0037 USD is not a whole cent")
	require.Equal(t, int64(3_700), first.NewRemainder, "all of it carries forward")

	second, err := applyRemainder(ctx, customer, "bill-2", perBill)
	require.NoError(t, err)
	require.Equal(t, int64(3_700), second.RemainderApplied)
	require.Equal(t, int64(0), second.ChargeableCents, "0.0074 USD is still under a cent")
	require.Equal(t, int64(7_400), second.NewRemainder)

	third, err := applyRemainder(ctx, customer, "bill-3", perBill)
	require.NoError(t, err)
	require.Equal(t, int64(7_400), third.RemainderApplied)
	require.Equal(t, int64(1), third.ChargeableCents, "the accumulated fractions became a cent")
	require.Equal(t, int64(1_100), third.NewRemainder)

	// Nothing was created or destroyed along the way: everything accrued is
	// either billed or still carried.
	totalAccrued := int64(perBill * 3)
	billed := (first.ChargeableCents + second.ChargeableCents + third.ChargeableCents) * 10_000
	require.Equal(t, totalAccrued, billed+third.NewRemainder)

	// And the customer's stored balance matches what the last bill carried out.
	c, err := loadCustomer(ctx, customer)
	require.NoError(t, err)
	require.Equal(t, int64(1_100), c.RemainderMicrosUSD)
	require.Equal(t, "0.001100", c.RemainderDisplay)
}

// TestApplyRemainderIsIdempotent is the one that matters for correctness under
// Temporal: Activities run at least once, so a retried close must not consume
// the carried remainder a second time.
func TestApplyRemainderIsIdempotent(t *testing.T) {
	ctx := context.Background()
	customer := newTestCustomer(t, ctx)

	// Seed a carried balance via a first bill.
	_, err := applyRemainder(ctx, customer, "bill-seed", 6_500)
	require.NoError(t, err)

	first, err := applyRemainder(ctx, customer, "bill-retry", 3_700)
	require.NoError(t, err)
	require.Equal(t, int64(6_500), first.RemainderApplied)
	require.Equal(t, int64(1), first.ChargeableCents)
	require.Equal(t, int64(200), first.NewRemainder)

	// The Activity is retried. Same bill, same input.
	for attempt := 0; attempt < 3; attempt++ {
		retry, err := applyRemainder(ctx, customer, "bill-retry", 3_700)
		require.NoError(t, err)
		require.Equal(t, first, retry, "retry %d returned a different settlement", attempt)
	}

	// The customer's balance was not touched again by the retries.
	c, err := loadCustomer(ctx, customer)
	require.NoError(t, err)
	require.Equal(t, int64(200), c.RemainderMicrosUSD)
}

func TestApplyRemainderRejectsUnknownCustomer(t *testing.T) {
	_, err := applyRemainder(context.Background(), "cust-nope", "bill-x", 1_000)
	require.ErrorIs(t, err, errCustomerNotFound)
}

func TestApplyRemainderRejectsNegativeGross(t *testing.T) {
	ctx := context.Background()
	customer := newTestCustomer(t, ctx)
	_, err := applyRemainder(ctx, customer, "bill-neg", -1)
	require.Error(t, err)
}

func TestLookupRateBothDirectionsAreStored(t *testing.T) {
	ctx := context.Background()

	gelToUSD, err := lookupRate(ctx, GEL, USD)
	require.NoError(t, err)
	usdToGEL, err := lookupRate(ctx, USD, GEL)
	require.NoError(t, err)

	// Deliberately not exact inverses — that is the point of storing both.
	// Inverting one to get the other would bake in a rounding error.
	product := gelToUSD.Mul(usdToGEL)
	require.NotEqual(t, "1", product.String(),
		"if these were exact inverses, storing both directions would be pointless")
}

func TestLookupRateMissingDirection(t *testing.T) {
	_, err := lookupRate(context.Background(), "EUR", USD)
	require.ErrorIs(t, err, errRateNotFound)
}

func TestArchiveRoundTrip(t *testing.T) {
	ctx := context.Background()
	customer := newTestCustomer(t, ctx)
	billID := "bill-" + uuid.NewString()

	reason := ClosedByRequest
	closedAt := mustTime(t)

	snap := BillSnapshot{
		WorkflowID: workflowIDFor(billID),
		RunID:      uuid.NewString(),
		State: BillState{
			BillID:      billID,
			CustomerID:  customer,
			Status:      StatusClosed,
			PeriodStart: closedAt,
			PeriodEnd:   closedAt,
			Subtotals: map[string]Money{
				"USD": NewMoney(1250, USD),
				"GEL": NewMoney(10000, GEL),
			},
			LineItems: []LineItem{
				{ID: "li-001", Description: "API calls", Amount: NewMoney(1250, USD), AddedAt: closedAt},
				{ID: "li-002", Description: "Wire fee", Amount: NewMoney(10000, GEL), AddedAt: closedAt},
			},
			LineItemCount: 2,
			ClosedAt:      &closedAt,
			CloseReason:   &reason,
			Settlement: &Settlement{
				GrossMicros:            49_537_037,
				RemainderAppliedMicros: 0,
				Chargeable:             NewMoney(4953, USD),
				CarriedRemainderMicros: 7_037,
				RatesApplied:           map[string]string{"GEL": "0.37037037"},
			},
		},
	}

	require.NoError(t, archiveClosedBill(ctx, snap))
	// At-least-once execution: archiving twice must not fail or duplicate.
	require.NoError(t, archiveClosedBill(ctx, snap))

	got, err := loadArchivedBill(ctx, billID)
	require.NoError(t, err)
	require.Equal(t, StatusClosed, got.Status)
	require.Equal(t, customer, got.CustomerID)
	require.Equal(t, int64(1250), got.Subtotals["USD"].Amount)
	require.Equal(t, int64(10000), got.Subtotals["GEL"].Amount)
	require.Len(t, got.LineItems, 2)
	require.Equal(t, int64(4953), got.Settlement.Chargeable.Amount)
	require.Equal(t, int64(7_037), got.Settlement.CarriedRemainderMicros)
	require.Equal(t, "0.37037037", got.Settlement.RatesApplied["GEL"])

	bills, err := listArchivedBills(ctx, customer, 10)
	require.NoError(t, err)
	require.Len(t, bills, 1)
	require.Equal(t, billID, bills[0].BillID)
	require.Equal(t, "archive", bills[0].Source)
}

func mustTime(t *testing.T) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, "2026-08-01T00:00:00Z")
	require.NoError(t, err)
	return ts
}

func TestLoadArchivedBillNotFound(t *testing.T) {
	_, err := loadArchivedBill(context.Background(), "bill-never-existed")
	require.ErrorIs(t, err, errBillNotArchived)
}
