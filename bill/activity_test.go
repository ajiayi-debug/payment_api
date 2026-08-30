package bill

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

// newActivityEnv builds Temporal's activity test environment with the real
// activities registered under the names the workflow calls them by.
//
// These run the genuine implementations against the Encore test database — no
// stubs. The workflow tests mock these out to isolate workflow logic; this file
// is the other half, checking the activities themselves behave the way the
// workflow assumes they do, including their error types.
func newActivityEnv(t *testing.T) *testsuite.TestActivityEnvironment {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(ConvertCurrency, activity.RegisterOptions{Name: activityConvertCurrency})
	env.RegisterActivityWithOptions(ApplyRemainder, activity.RegisterOptions{Name: activityApplyRemainder})
	env.RegisterActivityWithOptions(ArchiveBill, activity.RegisterOptions{Name: activityArchiveBill})
	return env
}

// --- ConvertCurrency -------------------------------------------------------

func TestActivityConvertCurrency(t *testing.T) {
	env := newActivityEnv(t)

	val, err := env.ExecuteActivity(activityConvertCurrency, ConvertRequest{
		AmountMinor: 10000, From: GEL, To: USD,
	})
	require.NoError(t, err)

	var res ConvertResult
	require.NoError(t, val.Get(&res))

	// 100.00 GEL * 0.37037037 = 37.037037 USD, kept at micro resolution rather
	// than rounded to cents — rounding is the settlement's job, not this one's.
	require.Equal(t, int64(37_037_037), res.AmountMicros)
	require.Equal(t, "0.37037037", res.RateApplied)
}

func TestActivityConvertCurrencySkipsIdentity(t *testing.T) {
	env := newActivityEnv(t)

	val, err := env.ExecuteActivity(activityConvertCurrency, ConvertRequest{
		AmountMinor: 1250, From: USD, To: USD,
	})
	require.NoError(t, err)

	var res ConvertResult
	require.NoError(t, val.Get(&res))

	// No rate lookup happens at all for USD->USD; the amount is just widened.
	require.Equal(t, int64(12_500_000), res.AmountMicros)
	require.Equal(t, "1", res.RateApplied)
}

// TestActivityConvertCurrencySubCentSurvives is the activity-level version of
// the bug this design exists to prevent: a single tetri must come back as a
// real value, not zero.
func TestActivityConvertCurrencySubCentSurvives(t *testing.T) {
	env := newActivityEnv(t)

	val, err := env.ExecuteActivity(activityConvertCurrency, ConvertRequest{
		AmountMinor: 1, From: GEL, To: USD,
	})
	require.NoError(t, err)

	var res ConvertResult
	require.NoError(t, val.Get(&res))
	require.Equal(t, int64(3_704), res.AmountMicros, "1 tetri is 0.003704 USD, not 0")
}

// TestActivityConvertCurrencyUnknownIsNonRetryable matters because the workflow
// lists this error type in its RetryPolicy: a missing rate will not fix itself,
// so retrying only delays the caller's error.
func TestActivityConvertCurrencyUnknownIsNonRetryable(t *testing.T) {
	env := newActivityEnv(t)

	_, err := env.ExecuteActivity(activityConvertCurrency, ConvertRequest{
		AmountMinor: 100, From: "EUR", To: USD,
	})
	require.Error(t, err)

	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr))
	require.Equal(t, errTypeRateUnavailable, appErr.Type())
	require.True(t, appErr.NonRetryable(), "a missing rate must not be retried")
}

// --- ApplyRemainder --------------------------------------------------------

func TestActivityApplyRemainder(t *testing.T) {
	ctx := context.Background()
	customer := newTestCustomer(t, ctx)
	env := newActivityEnv(t)

	val, err := env.ExecuteActivity(activityApplyRemainder, ApplyRemainderRequest{
		CustomerID:  customer,
		BillID:      "bill-" + uuid.NewString(),
		GrossMicros: 72_968_149,
	})
	require.NoError(t, err)

	var res ApplyRemainderResult
	require.NoError(t, val.Get(&res))
	require.Equal(t, int64(0), res.RemainderAppliedMicros)
	require.Equal(t, int64(7_296), res.ChargeableCents)
	require.Equal(t, int64(8_149), res.NewRemainderMicros)
}

// TestActivityApplyRemainderRetryDoesNotDoubleCharge exercises the guarantee
// through the Temporal activity boundary rather than the raw database helper:
// Temporal runs activities at least once, so the same invocation arriving twice
// must not consume the carried fraction a second time.
func TestActivityApplyRemainderRetryDoesNotDoubleCharge(t *testing.T) {
	ctx := context.Background()
	customer := newTestCustomer(t, ctx)
	billID := "bill-" + uuid.NewString()
	req := ApplyRemainderRequest{CustomerID: customer, BillID: billID, GrossMicros: 15_000}

	env := newActivityEnv(t)
	val, err := env.ExecuteActivity(activityApplyRemainder, req)
	require.NoError(t, err)
	var first ApplyRemainderResult
	require.NoError(t, val.Get(&first))
	require.Equal(t, int64(1), first.ChargeableCents)
	require.Equal(t, int64(5_000), first.NewRemainderMicros)

	// The activity is retried with identical input.
	env2 := newActivityEnv(t)
	val2, err := env2.ExecuteActivity(activityApplyRemainder, req)
	require.NoError(t, err)
	var retry ApplyRemainderResult
	require.NoError(t, val2.Get(&retry))
	require.Equal(t, first, retry, "a retried settlement must replay, not re-settle")

	c, err := loadCustomer(ctx, customer)
	require.NoError(t, err)
	require.Equal(t, int64(5_000), c.RemainderMicrosUSD, "balance untouched by the retry")
}

func TestActivityApplyRemainderUnknownCustomerIsNonRetryable(t *testing.T) {
	env := newActivityEnv(t)

	_, err := env.ExecuteActivity(activityApplyRemainder, ApplyRemainderRequest{
		CustomerID:  "cust-does-not-exist",
		BillID:      "bill-x",
		GrossMicros: 1_000,
	})
	require.Error(t, err)

	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr))
	require.Equal(t, errTypeCustomerMissing, appErr.Type())
	require.True(t, appErr.NonRetryable())
}

// --- ArchiveBill -----------------------------------------------------------

func TestActivityArchiveBillIsIdempotent(t *testing.T) {
	ctx := context.Background()
	customer := newTestCustomer(t, ctx)
	billID := "bill-" + uuid.NewString()

	reason := ClosedByPeriod
	at := mustTime(t)
	snap := BillSnapshot{
		WorkflowID: workflowIDFor(billID),
		RunID:      uuid.NewString(),
		State: BillState{
			BillID:        billID,
			CustomerID:    customer,
			Status:        StatusClosed,
			PeriodStart:   at,
			PeriodEnd:     at,
			Subtotals:     map[string]Money{"GEL": NewMoney(100, GEL)},
			LineItems:     []LineItem{{ID: "li-001", Description: "micro fee", Amount: NewMoney(100, GEL), AddedAt: at}},
			LineItemCount: 1,
			ClosedAt:      &at,
			CloseReason:   &reason,
			Settlement: &Settlement{
				GrossMicros:            370_370,
				Chargeable:             NewMoney(37, USD),
				CarriedRemainderMicros: 370,
				RatesApplied:           map[string]string{"GEL": "0.37037037"},
			},
		},
	}

	env := newActivityEnv(t)
	_, err := env.ExecuteActivity(activityArchiveBill, snap)
	require.NoError(t, err)

	env2 := newActivityEnv(t)
	_, err = env2.ExecuteActivity(activityArchiveBill, snap)
	require.NoError(t, err, "at-least-once execution means this will happen")

	got, err := loadArchivedBill(ctx, billID)
	require.NoError(t, err)
	require.Equal(t, int64(37), got.Settlement.Chargeable.Amount)

	bills, err := listArchivedBills(ctx, customer, 10)
	require.NoError(t, err)
	require.Len(t, bills, 1, "archiving twice must not produce two rows")
}

// TestActivityArchiveBillRejectsUnsettledBill guards the ordering the close
// path depends on: a bill is never archived before it has been settled.
func TestActivityArchiveBillRejectsUnsettledBill(t *testing.T) {
	ctx := context.Background()
	customer := newTestCustomer(t, ctx)
	reason := ClosedByRequest
	at := mustTime(t)

	env := newActivityEnv(t)
	_, err := env.ExecuteActivity(activityArchiveBill, BillSnapshot{
		WorkflowID: "wf", RunID: "run",
		State: BillState{
			BillID: "bill-" + uuid.NewString(), CustomerID: customer,
			Subtotals: map[string]Money{}, LineItems: []LineItem{},
			ClosedAt: &at, CloseReason: &reason,
			Settlement: nil, // never settled
		},
	})
	require.Error(t, err)
	_ = ctx
}
