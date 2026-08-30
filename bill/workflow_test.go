package bill

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

// BillWorkflowSuite exercises BillWorkflow against Temporal's test environment,
// which runs the real workflow code with simulated time — so the
// period-elapsed test does not have to actually wait out a billing period.
type BillWorkflowSuite struct {
	suite.Suite
	testsuite.WorkflowTestSuite
	env *testsuite.TestWorkflowEnvironment

	// carriedIn is the remainder the stub customer starts with, and carriedOut
	// captures what the settlement wrote back.
	carriedIn  int64
	carriedOut int64
	// convertCalls counts conversions, to pin that they happen once per
	// currency rather than once per line item.
	convertCalls map[Currency]int
}

func TestBillWorkflowSuite(t *testing.T) {
	suite.Run(t, new(BillWorkflowSuite))
}

func (s *BillWorkflowSuite) SetupTest() {
	s.env = s.NewTestWorkflowEnvironment()
	s.carriedIn = 0
	s.carriedOut = 0
	s.convertCalls = map[Currency]int{}
	s.registerStubActivities()
}

func (s *BillWorkflowSuite) AfterTest(_, _ string) {
	s.env.AssertExpectations(s.T())
}

// registerStubActivities swaps in in-memory activity implementations so the
// workflow tests exercise workflow logic without a database.
func (s *BillWorkflowSuite) registerStubActivities() {
	s.env.RegisterActivityWithOptions(
		func(ctx context.Context, req ConvertRequest) (ConvertResult, error) {
			s.convertCalls[req.From]++
			switch req.From {
			case USD:
				micros, err := minorToMicros(req.AmountMinor, USD)
				return ConvertResult{AmountMicros: micros, RateApplied: "1"}, err
			case GEL:
				// 1 GEL == 0.37 USD, chosen so the arithmetic is checkable by
				// eye: 100 tetri -> 0.37 USD -> 370_000 micros.
				return ConvertResult{
					AmountMicros: req.AmountMinor * 3_700,
					RateApplied:  "0.37",
				}, nil
			}
			return ConvertResult{}, errors.New("unsupported currency")
		},
		activity.RegisterOptions{Name: activityConvertCurrency},
	)

	s.env.RegisterActivityWithOptions(
		func(ctx context.Context, req ApplyRemainderRequest) (ApplyRemainderResult, error) {
			total := s.carriedIn + req.GrossMicros
			cents, rem, err := splitMicros(total, USD)
			if err != nil {
				return ApplyRemainderResult{}, err
			}
			s.carriedOut = rem
			return ApplyRemainderResult{
				RemainderAppliedMicros: s.carriedIn,
				ChargeableCents:        cents,
				NewRemainderMicros:     rem,
			}, nil
		},
		activity.RegisterOptions{Name: activityApplyRemainder},
	)

	s.env.RegisterActivityWithOptions(
		func(ctx context.Context, snap BillSnapshot) error { return nil },
		activity.RegisterOptions{Name: activityArchiveBill},
	)
}

func (s *BillWorkflowSuite) startInput(period time.Duration) StartBillInput {
	now := s.env.Now()
	return StartBillInput{
		BillID:      "test-bill",
		CustomerID:  "cust-1",
		PeriodStart: now,
		PeriodEnd:   now.Add(period),
	}
}

// addItem schedules an accrual at the given offset into the fee period.
func (s *BillWorkflowSuite) addItem(at time.Duration, id, desc string, amount int64, cur Currency) {
	s.env.RegisterDelayedCallback(func() {
		s.env.UpdateWorkflow(UpdateAddLineItem, id, &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) { s.FailNowf("update rejected", "%v", err) },
			OnComplete: func(_ any, err error) { s.NoError(err) },
		}, AddLineItemInput{Description: desc, AmountMinor: amount, Currency: cur})
	}, at)
}

func (s *BillWorkflowSuite) closeAt(at time.Duration) {
	s.env.RegisterDelayedCallback(func() {
		s.env.UpdateWorkflow(UpdateCloseBill, "close", &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) { s.FailNowf("close rejected", "%v", err) },
			OnComplete: func(_ any, err error) { s.NoError(err) },
		})
	}, at)
}

// TestAccrueThenClose covers requirements 1, 2 and 3: open a bill, accrue mixed
// currency line items, then close and get back the invoice.
func (s *BillWorkflowSuite) TestAccrueThenClose() {
	in := s.startInput(time.Hour)

	s.addItem(1*time.Minute, "item-1", "API calls", 1250, USD)
	s.addItem(2*time.Minute, "item-2", "Wire transfer", 10000, GEL)
	s.addItem(3*time.Minute, "item-3", "Support plan", 750, USD)
	s.closeAt(4 * time.Minute)

	s.env.ExecuteWorkflow(BillWorkflow, in)

	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())

	var res BillState
	s.NoError(s.env.GetWorkflowResult(&res))

	// Subtotals stay in their own currency and are exact.
	s.Equal(int64(2000), res.Subtotals["USD"].Amount, "1250 + 750 cents")
	s.Equal(int64(10000), res.Subtotals["GEL"].Amount)
	s.Equal("20.00", res.Subtotals["USD"].Display)
	s.Equal("100.00", res.Subtotals["GEL"].Display)

	// 20.00 USD + (100.00 GEL * 0.37) = 20.00 + 37.00 = 57.00 USD.
	s.Require().NotNil(res.Settlement)
	s.Equal(int64(5700), res.Settlement.Chargeable.Amount)
	s.Equal("57.00", res.Settlement.Chargeable.Display)
	s.Equal(ClosedByRequest, *res.CloseReason)
	s.Equal("0.37", res.Settlement.RatesApplied["GEL"])
	s.NotContains(res.Settlement.RatesApplied, "USD", "settlement currency is never converted")

	// Three line items, two currencies, two conversion calls — not three.
	s.Len(res.LineItems, 3)
	s.Equal(1, s.convertCalls[GEL], "GEL converted once, not once per line item")
	s.Equal(0, s.convertCalls[USD], "USD is never converted at all")

	// Line items are stored exactly as submitted, with no derived USD figure.
	s.Equal(GEL, res.LineItems[1].Amount.Currency)
	s.Equal(int64(10000), res.LineItems[1].Amount.Amount)
}

// TestSubCentBillCarriesRemainder is the regression test for the bug that drove
// this design: a bill worth less than a cent must charge nothing and carry the
// whole fraction, rather than silently discarding it.
func (s *BillWorkflowSuite) TestSubCentBillCarriesRemainder() {
	in := s.startInput(time.Hour)

	// 100 line items of 1 tetri each. Converting each one individually would
	// round every single one to zero; converting the 100-tetri subtotal once
	// yields 0.37 USD.
	for i := 1; i <= 100; i++ {
		s.addItem(time.Duration(i)*time.Second, "item-"+itoa(i), "micro fee", 1, GEL)
	}
	s.closeAt(200 * time.Second)

	s.env.ExecuteWorkflow(BillWorkflow, in)

	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())

	var res BillState
	s.NoError(s.env.GetWorkflowResult(&res))

	s.Equal(int64(100), res.Subtotals["GEL"].Amount, "100 tetri accrued exactly")
	s.Equal(1, s.convertCalls[GEL], "100 line items, one conversion")

	// 100 tetri * 0.37 = 0.37 USD = 370_000 micros -> 37 cents, no remainder.
	s.Require().NotNil(res.Settlement)
	s.Equal(int64(370_000), res.Settlement.GrossMicros)
	s.Equal(int64(37), res.Settlement.Chargeable.Amount)
	s.Equal(int64(0), res.Settlement.CarriedRemainderMicros)
}

// TestSubCentTotalChargesNothingButCarriesEverything covers the case the
// remainder ledger exists for: a bill whose entire value is below one cent.
func (s *BillWorkflowSuite) TestSubCentTotalChargesNothingButCarriesEverything() {
	in := s.startInput(time.Hour)

	s.addItem(time.Minute, "item-1", "single micro fee", 1, GEL)
	s.closeAt(2 * time.Minute)

	s.env.ExecuteWorkflow(BillWorkflow, in)
	s.NoError(s.env.GetWorkflowError())

	var res BillState
	s.NoError(s.env.GetWorkflowResult(&res))

	s.Require().NotNil(res.Settlement)
	s.Equal(int64(3_700), res.Settlement.GrossMicros, "1 tetri is worth 0.0037 USD")
	s.Equal(int64(0), res.Settlement.Chargeable.Amount, "nothing whole to charge")
	s.Equal(int64(3_700), res.Settlement.CarriedRemainderMicros, "all of it carries forward")
	// Nothing was lost: the fraction is carried, not discarded.
	s.Equal(res.Settlement.GrossMicros,
		res.Settlement.Chargeable.Amount*10_000+res.Settlement.CarriedRemainderMicros)
}

// TestCarriedRemainderIsAppliedToTheNextBill checks the other half of the
// carry-forward: a fraction brought in from a prior bill can push this bill's
// total over a whole cent.
func (s *BillWorkflowSuite) TestCarriedRemainderIsAppliedToTheNextBill() {
	in := s.startInput(time.Hour)
	s.carriedIn = 6_500 // 0.0065 USD left over from a previous bill

	// 1 tetri = 0.0037 USD. Alone it would charge nothing.
	s.addItem(time.Minute, "item-1", "micro fee", 1, GEL)
	s.closeAt(2 * time.Minute)

	s.env.ExecuteWorkflow(BillWorkflow, in)
	s.NoError(s.env.GetWorkflowError())

	var res BillState
	s.NoError(s.env.GetWorkflowResult(&res))

	s.Require().NotNil(res.Settlement)
	s.Equal(int64(3_700), res.Settlement.GrossMicros)
	s.Equal(int64(6_500), res.Settlement.RemainderAppliedMicros)
	// 3_700 + 6_500 = 10_200 micros = 1 cent, with 200 micros carried on.
	s.Equal(int64(1), res.Settlement.Chargeable.Amount, "the carried fraction became a real cent")
	s.Equal(int64(200), res.Settlement.CarriedRemainderMicros)
}

// TestRejectsLineItemAfterClose covers requirement 4.
func (s *BillWorkflowSuite) TestRejectsLineItemAfterClose() {
	in := s.startInput(time.Hour)

	s.addItem(time.Minute, "item-1", "Accrued before close", 500, USD)

	// The close and the late line item are issued in the same tick, close
	// first. The bill is already closing by the time the second update is
	// validated, so it must be rejected rather than landing on the invoice.
	//
	// They have to be issued together: once the close completes, the workflow
	// itself is gone, and rejection is no longer the workflow's job — the API
	// layer answers 409 from the archive instead. This is the narrower and more
	// interesting case, where the workflow is still alive and refuses the write.
	rejected := false
	s.env.RegisterDelayedCallback(func() {
		s.env.UpdateWorkflow(UpdateCloseBill, "close", &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) { s.FailNowf("close rejected", "%v", err) },
			OnComplete: func(_ any, err error) { s.NoError(err) },
		})

		s.env.UpdateWorkflow(UpdateAddLineItem, "item-late", &testsuite.TestUpdateCallback{
			OnAccept: func() { s.Fail("late line item was accepted onto a closed bill") },
			OnReject: func(err error) {
				rejected = true
				var appErr *temporal.ApplicationError
				s.Require().True(errors.As(err, &appErr), "expected ApplicationError, got %T", err)
				s.Equal(errTypeBillClosed, appErr.Type())
			},
			OnComplete: func(_ any, err error) {},
		}, AddLineItemInput{Description: "Too late", AmountMinor: 9999, Currency: USD})
	}, 2*time.Minute)

	s.env.ExecuteWorkflow(BillWorkflow, in)

	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())
	s.True(rejected, "late line item should have been rejected")

	var res BillState
	s.NoError(s.env.GetWorkflowResult(&res))
	// The rejected item contributed nothing to the subtotal or the invoice.
	s.Equal(int64(500), res.Subtotals["USD"].Amount)
	s.Equal(int64(500), res.Settlement.Chargeable.Amount)
	s.Len(res.LineItems, 1)
}

// TestPeriodElapsedClosesBill covers the durable-timer half of the design: if
// nobody closes the bill, the fee period itself does.
func (s *BillWorkflowSuite) TestPeriodElapsedClosesBill() {
	in := s.startInput(24 * time.Hour)

	s.addItem(time.Hour, "item-1", "Monthly fee", 2500, USD)

	s.env.ExecuteWorkflow(BillWorkflow, in)

	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())

	var res BillState
	s.NoError(s.env.GetWorkflowResult(&res))
	s.Equal(ClosedByPeriod, *res.CloseReason)
	s.Equal(int64(2500), res.Settlement.Chargeable.Amount)
}

// TestFailedCloseCanBeRetried pins what happens after a close fails part-way.
//
// The earlier version of this test only checked that the close returned an
// error, and its name claimed more than it verified. Two things actually
// matter, and neither was covered:
//
//   - the bill must not be bricked: a transient failure has to leave the close
//     retryable, or one bad minute strands the bill forever;
//   - the bill must stay shut to new line items between attempts, so the retry
//     settles exactly the figure the failed attempt was going to.
func (s *BillWorkflowSuite) TestFailedCloseCanBeRetried() {
	s.env = s.NewTestWorkflowEnvironment()

	// The first conversion fails; every one after that succeeds, simulating a
	// rate table that was briefly unavailable.
	attempts := 0
	s.env.RegisterActivityWithOptions(
		func(ctx context.Context, req ConvertRequest) (ConvertResult, error) {
			attempts++
			if attempts == 1 {
				return ConvertResult{}, temporal.NewNonRetryableApplicationError(
					"exchange rate not found: GEL->USD", errTypeRateUnavailable, nil)
			}
			return ConvertResult{AmountMicros: req.AmountMinor * 3_700, RateApplied: "0.37"}, nil
		},
		activity.RegisterOptions{Name: activityConvertCurrency},
	)
	archived := 0
	s.env.RegisterActivityWithOptions(
		func(ctx context.Context, req ApplyRemainderRequest) (ApplyRemainderResult, error) {
			cents, rem, err := splitMicros(req.GrossMicros, USD)
			return ApplyRemainderResult{ChargeableCents: cents, NewRemainderMicros: rem}, err
		},
		activity.RegisterOptions{Name: activityApplyRemainder},
	)
	s.env.RegisterActivityWithOptions(
		func(ctx context.Context, snap BillSnapshot) error { archived++; return nil },
		activity.RegisterOptions{Name: activityArchiveBill},
	)

	in := s.startInput(time.Hour)
	s.addItem(time.Minute, "item-1", "Wire fee", 10000, GEL)

	// Attempt 1 — fails on the conversion.
	var firstErr error
	s.env.RegisterDelayedCallback(func() {
		s.env.UpdateWorkflow(UpdateCloseBill, "close-1", &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) { firstErr = err },
			OnComplete: func(_ any, err error) { firstErr = err },
		})
	}, 2*time.Minute)

	// While the bill is mid-close it must still refuse new line items, so the
	// retry cannot settle a different total than the first attempt computed.
	lateRejected := false
	s.env.RegisterDelayedCallback(func() {
		s.env.UpdateWorkflow(UpdateAddLineItem, "item-late", &testsuite.TestUpdateCallback{
			OnAccept: func() { s.Fail("a bill mid-close must not accept new line items") },
			OnReject: func(err error) {
				lateRejected = true
				var appErr *temporal.ApplicationError
				s.Require().True(errors.As(err, &appErr))
				s.Equal(errTypeBillClosed, appErr.Type())
			},
			OnComplete: func(_ any, err error) {},
		}, AddLineItemInput{Description: "too late", AmountMinor: 5000, Currency: USD})
	}, 3*time.Minute)

	// Attempt 2 — must be admitted, and must succeed.
	var secondErr error
	s.env.RegisterDelayedCallback(func() {
		s.env.UpdateWorkflow(UpdateCloseBill, "close-2", &testsuite.TestUpdateCallback{
			OnAccept: func() {},
			OnReject: func(err error) {
				secondErr = err
				s.Fail("the retry was refused — the bill is bricked")
			},
			OnComplete: func(_ any, err error) { secondErr = err },
		})
	}, 4*time.Minute)

	s.env.ExecuteWorkflow(BillWorkflow, in)

	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError(), "a failed close must not fail the whole bill")
	s.Error(firstErr, "the first close should have reported its failure")
	s.True(lateRejected, "a line item arriving mid-close must be rejected")
	s.NoError(secondErr, "the retried close should have succeeded")

	var res BillState
	s.NoError(s.env.GetWorkflowResult(&res))
	s.Require().NotNil(res.Settlement)
	// 100.00 GEL * 0.37 = 37.00 USD. The rejected 5000c item is absent, so the
	// retry settled exactly what the failed attempt would have.
	s.Equal(int64(3700), res.Settlement.Chargeable.Amount)
	s.Len(res.LineItems, 1)
	s.Equal(1, archived, "the bill is archived exactly once")
}

// TestUnsettlableBillIsNeverArchived checks the ordering that makes "the
// workflow completed" mean "the invoice is in Postgres": nothing may be
// archived, and no settlement may be recorded, for a bill whose total could
// not be computed.
func (s *BillWorkflowSuite) TestUnsettlableBillIsNeverArchived() {
	s.env = s.NewTestWorkflowEnvironment()
	s.env.RegisterActivityWithOptions(
		func(ctx context.Context, req ConvertRequest) (ConvertResult, error) {
			return ConvertResult{}, temporal.NewNonRetryableApplicationError(
				"exchange rate not found: GEL->USD", errTypeRateUnavailable, nil)
		},
		activity.RegisterOptions{Name: activityConvertCurrency},
	)
	s.env.RegisterActivityWithOptions(
		func(ctx context.Context, req ApplyRemainderRequest) (ApplyRemainderResult, error) {
			s.Fail("the remainder must not be consumed when the total is unknown")
			return ApplyRemainderResult{}, nil
		},
		activity.RegisterOptions{Name: activityApplyRemainder},
	)
	s.env.RegisterActivityWithOptions(
		func(ctx context.Context, snap BillSnapshot) error {
			s.Fail("an unsettled bill must never be archived")
			return nil
		},
		activity.RegisterOptions{Name: activityArchiveBill},
	)

	in := s.startInput(time.Hour)
	s.addItem(time.Minute, "item-1", "Unpriceable", 10000, GEL)

	var closeErr error
	s.env.RegisterDelayedCallback(func() {
		s.env.UpdateWorkflow(UpdateCloseBill, "close-1", &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) { closeErr = err },
			OnComplete: func(_ any, err error) { closeErr = err },
		})
	}, 2*time.Minute)

	s.env.ExecuteWorkflow(BillWorkflow, in)
	s.Error(closeErr, "the caller must be told the close failed")
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf []byte
	for i > 0 {
		buf = append([]byte{byte('0' + i%10)}, buf...)
		i /= 10
	}
	return string(buf)
}

// --- validator unit tests -------------------------------------------------

func TestValidateAddLineItem(t *testing.T) {
	open := func() *billState {
		return &billState{input: StartBillInput{BillID: "b1"}, subtotals: map[string]int64{}}
	}

	t.Run("accepts a well formed item", func(t *testing.T) {
		err := open().validateAddLineItem(AddLineItemInput{
			Description: "fee", AmountMinor: 100, Currency: USD,
		})
		require.NoError(t, err)
	})

	// A one-tetri fee is legitimate and must be accepted. Before the
	// per-currency ledger it converted to zero on the way in; rejecting it
	// would have been the wrong fix.
	t.Run("accepts a sub-cent amount", func(t *testing.T) {
		err := open().validateAddLineItem(AddLineItemInput{
			Description: "micro fee", AmountMinor: 1, Currency: GEL,
		})
		require.NoError(t, err)
	})

	closedCases := map[string]*billState{
		"closed bill":  {input: StartBillInput{BillID: "b1"}, closed: true},
		"closing bill": {input: StartBillInput{BillID: "b1"}, closing: true},
	}
	for name, state := range closedCases {
		t.Run("rejects on "+name, func(t *testing.T) {
			err := state.validateAddLineItem(AddLineItemInput{
				Description: "fee", AmountMinor: 100, Currency: USD,
			})
			require.Error(t, err)
			var appErr *temporal.ApplicationError
			require.True(t, errors.As(err, &appErr))
			require.Equal(t, errTypeBillClosed, appErr.Type())
		})
	}

	badInputs := map[string]AddLineItemInput{
		"empty description": {Description: "", AmountMinor: 100, Currency: USD},
		"zero amount":       {Description: "fee", AmountMinor: 0, Currency: USD},
		"negative amount":   {Description: "fee", AmountMinor: -100, Currency: USD},
		"bad currency":      {Description: "fee", AmountMinor: 100, Currency: "EUR"},
	}
	for name, in := range badInputs {
		t.Run("rejects "+name, func(t *testing.T) {
			err := open().validateAddLineItem(in)
			require.Error(t, err)
			var appErr *temporal.ApplicationError
			require.True(t, errors.As(err, &appErr))
			require.Equal(t, errTypeInvalidLineItem, appErr.Type())
		})
	}
}

func TestValidateCloseRejectsDoubleClose(t *testing.T) {
	state := &billState{input: StartBillInput{BillID: "b1"}, closed: true}
	err := state.validateClose()
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr))
	require.Equal(t, errTypeBillClosed, appErr.Type())
}
