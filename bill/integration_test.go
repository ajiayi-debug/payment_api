package bill

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
)

// These tests run the bill workflow against a real Temporal server, with real
// activities and the real database — no mocks anywhere.
//
// The workflow tests in workflow_test.go use Temporal's in-memory test
// environment, which is fast and controls time but also fakes the parts most
// likely to surprise you: payload serialization through the data converter,
// how an Update rejection actually surfaces to a client, whether a completed
// workflow still answers queries, and what the SDK really returns when you
// start a duplicate workflow ID. This file covers exactly those.
//
// If the `temporal` CLI is not on PATH the whole file skips rather than fails,
// so `encore test ./...` still works on a machine without it.

var (
	devServerOnce sync.Once
	devServer     *testsuite.DevServer
	devServerErr  error
)

// TestMain tears the shared dev server down once every test has finished.
func TestMain(m *testing.M) {
	code := m.Run()
	if devServer != nil {
		_ = devServer.Stop()
	}
	os.Exit(code)
}

// temporalClient starts a throwaway Temporal server the first time it is asked
// for one, and hands the same client to every integration test after that.
//
// The server binds a free port and keeps its state in memory, so it neither
// collides with nor pollutes a dev server the developer already has running.
func temporalClient(t *testing.T) client.Client {
	t.Helper()

	devServerOnce.Do(func() {
		exe, err := exec.LookPath("temporal")
		if err != nil {
			devServerErr = err
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		devServer, devServerErr = testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
			ExistingPath: exe,
			LogLevel:     "error",
		})
	})

	if devServerErr != nil {
		t.Skipf("temporal dev server unavailable (%v) — skipping integration test", devServerErr)
	}
	return devServer.Client()
}

// startWorker runs a worker with the real workflow and the real activities on a
// task queue unique to this test, so tests cannot see each other's work.
func startWorker(t *testing.T, c client.Client) string {
	t.Helper()

	queue := "test-" + uuid.NewString()
	w := worker.New(c, queue, worker.Options{})
	w.RegisterWorkflow(BillWorkflow)
	w.RegisterActivityWithOptions(ConvertCurrency, activity.RegisterOptions{Name: activityConvertCurrency})
	w.RegisterActivityWithOptions(ApplyRemainder, activity.RegisterOptions{Name: activityApplyRemainder})
	w.RegisterActivityWithOptions(ArchiveBill, activity.RegisterOptions{Name: activityArchiveBill})

	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	return queue
}

// testBill is a running bill plus the handles needed to drive it.
type testBill struct {
	c        client.Client
	billID   string
	customer string
	run      client.WorkflowRun
}

// startBill creates a customer and starts a bill workflow for it.
func startBill(t *testing.T, period time.Duration) testBill {
	t.Helper()
	ctx := context.Background()

	c := temporalClient(t)
	queue := startWorker(t, c)
	customer := newTestCustomer(t, ctx)
	billID := "bill-" + uuid.NewString()

	now := time.Now().UTC()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       workflowIDFor(billID),
		TaskQueue:                queue,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	}, BillWorkflow, StartBillInput{
		BillID:      billID,
		CustomerID:  customer,
		PeriodStart: now,
		PeriodEnd:   now.Add(period),
	})
	require.NoError(t, err)

	return testBill{c: c, billID: billID, customer: customer, run: run}
}

// add sends an addLineItem Update and waits for it to be applied.
func (b testBill) add(t *testing.T, updateID, desc string, amount int64, cur Currency) (AddLineItemResult, error) {
	t.Helper()
	ctx := context.Background()

	in := AddLineItemInput{
		Description: desc, AmountMinor: amount, Currency: cur, IdempotencyKey: updateID,
	}
	handle, err := b.c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowIDFor(b.billID),
		UpdateID:     updateIDFor(updateID, lineItemFingerprint(desc, amount, cur)),
		UpdateName:   UpdateAddLineItem,
		Args:         []any{in},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return AddLineItemResult{}, err
	}
	var res AddLineItemResult
	if err := handle.Get(ctx, &res); err != nil {
		return AddLineItemResult{}, err
	}
	return res, nil
}

// query reads the bill through a real Temporal Query.
func (b testBill) query(t *testing.T) BillState {
	t.Helper()
	enc, err := b.c.QueryWorkflow(context.Background(), workflowIDFor(b.billID), "", QueryGetBill)
	require.NoError(t, err)
	var state BillState
	require.NoError(t, enc.Get(&state))
	return state
}

// close sends the closeBill Update.
func (b testBill) close(t *testing.T, updateID string) (BillState, error) {
	t.Helper()
	ctx := context.Background()

	handle, err := b.c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowIDFor(b.billID),
		UpdateID:     updateID,
		UpdateName:   UpdateCloseBill,
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return BillState{}, err
	}
	var state BillState
	if err := handle.Get(ctx, &state); err != nil {
		return BillState{}, err
	}
	return state, nil
}

// --------------------------------------------------------------------------

// TestIntegrationFullBillLifecycle walks the whole thing end to end against a
// real server: accrue in two currencies, query, close, and check the invoice
// landed in Postgres.
func TestIntegrationFullBillLifecycle(t *testing.T) {
	b := startBill(t, time.Hour)

	_, err := b.add(t, "item-1", "API calls", 1250, USD)
	require.NoError(t, err)
	_, err = b.add(t, "item-2", "Wire transfer", 10000, GEL)
	require.NoError(t, err)
	res, err := b.add(t, "item-3", "Support plan", 750, USD)
	require.NoError(t, err)

	// The Update response reports the subtotal its own currency landed in.
	require.Equal(t, int64(2000), res.Subtotal.Amount)
	require.Equal(t, USD, res.Subtotal.Currency)

	// A real Query against the running workflow.
	state := b.query(t)
	require.Equal(t, StatusOpen, state.Status)
	require.Equal(t, int64(2000), state.Subtotals["USD"].Amount)
	require.Equal(t, int64(10000), state.Subtotals["GEL"].Amount)
	require.Len(t, state.LineItems, 3)
	require.Nil(t, state.Settlement, "an open bill has not settled")

	closed, err := b.close(t, "close-1")
	require.NoError(t, err)

	// 20.00 USD + 100.00 GEL * 0.37037037
	//   = 20.000000 + 37.037037 = 57.037037 USD
	//   = 57_037_037 micro-USD -> 5703 cents, 7037 micros carried.
	require.Equal(t, StatusClosed, closed.Status)
	require.Equal(t, ClosedByRequest, *closed.CloseReason)

	st := closed.Settlement
	require.NotNil(t, st)
	require.Equal(t, int64(57_037_037), st.GrossMicros)
	require.Equal(t, int64(0), st.RemainderAppliedMicros, "a new customer carries nothing in")
	require.Equal(t, int64(5703), st.Chargeable.Amount)
	require.Equal(t, "57.03", st.Chargeable.Display)
	require.Equal(t, int64(7_037), st.CarriedRemainderMicros)
	require.Equal(t, "0.37037037", st.RatesApplied["GEL"])
	require.NotContains(t, st.RatesApplied, "USD", "the settlement currency is never converted")

	// The close archived the invoice through a real Activity.
	archived, err := loadArchivedBill(context.Background(), b.billID)
	require.NoError(t, err)
	require.Equal(t, int64(5703), archived.Settlement.Chargeable.Amount)
	require.Equal(t, int64(2000), archived.Subtotals["USD"].Amount)
	require.Equal(t, int64(10000), archived.Subtotals["GEL"].Amount)
	require.Len(t, archived.LineItems, 3)

	// And the carried fraction landed on the customer.
	cust, err := loadCustomer(context.Background(), b.customer)
	require.NoError(t, err)
	require.Equal(t, int64(7_037), cust.RemainderMicrosUSD)
}

// TestIntegrationRejectsLineItemOnClosedBill is requirement 4 proven against a
// real server. The in-memory environment can only show the workflow refusing
// the update; here the workflow has genuinely completed, and the rejection
// comes back from Temporal as a NotFound the API layer turns into a 409.
func TestIntegrationRejectsLineItemOnClosedBill(t *testing.T) {
	b := startBill(t, time.Hour)

	_, err := b.add(t, "item-1", "Accrued before close", 500, USD)
	require.NoError(t, err)

	_, err = b.close(t, "close-1")
	require.NoError(t, err)

	_, err = b.add(t, "item-late", "Sneaky late fee", 99999, USD)
	require.Error(t, err, "a closed bill must not accept line items")

	var notFound *serviceerror.NotFound
	require.True(t, errors.As(err, &notFound),
		"expected NotFound from the completed workflow, got %T: %v", err, err)

	// And the archived invoice is unchanged by the attempt.
	archived, err := loadArchivedBill(context.Background(), b.billID)
	require.NoError(t, err)
	require.Equal(t, int64(500), archived.Settlement.Chargeable.Amount)
	require.Len(t, archived.LineItems, 1)
}

// TestIntegrationRejectsInvalidLineItem checks that a validator rejection
// survives the round trip as a typed ApplicationError, which is what the API
// layer switches on to choose a status code.
func TestIntegrationRejectsInvalidLineItem(t *testing.T) {
	b := startBill(t, time.Hour)

	_, err := b.add(t, "bad-1", "Euro fee", 100, "EUR")
	require.Error(t, err)

	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr), "expected ApplicationError, got %T", err)
	require.Equal(t, errTypeInvalidLineItem, appErr.Type())

	// A rejected Update leaves no trace: the bill is untouched.
	state := b.query(t)
	require.Empty(t, state.LineItems)
	require.Empty(t, state.Subtotals)
}

// TestIntegrationUpdateIDDeduplicates is the property the API's
// idempotency_key relies on. It cannot be tested in the in-memory environment,
// because deduplication is the server's job, not the workflow's.
func TestIntegrationUpdateIDDeduplicates(t *testing.T) {
	b := startBill(t, time.Hour)

	first, err := b.add(t, "same-key", "API calls", 1250, USD)
	require.NoError(t, err)
	require.Equal(t, int64(1250), first.Subtotal.Amount)

	// The client retries: same update ID, same payload.
	retry, err := b.add(t, "same-key", "API calls", 1250, USD)
	require.NoError(t, err)
	require.Equal(t, first.Subtotal.Amount, retry.Subtotal.Amount,
		"a retry must replay the original result, not accrue again")

	state := b.query(t)
	require.Len(t, state.LineItems, 1, "the fee must be charged exactly once")
	require.Equal(t, int64(1250), state.Subtotals["USD"].Amount)
}

// TestIntegrationQueryWorksOnCompletedWorkflow documents why GetBill queries
// Temporal first and only then falls back to the archive: a completed workflow
// still answers queries while it is inside the retention window.
func TestIntegrationQueryWorksOnCompletedWorkflow(t *testing.T) {
	b := startBill(t, time.Hour)

	_, err := b.add(t, "item-1", "API calls", 1250, USD)
	require.NoError(t, err)
	_, err = b.close(t, "close-1")
	require.NoError(t, err)

	state := b.query(t)
	require.Equal(t, StatusClosed, state.Status)
	require.NotNil(t, state.Settlement)
	require.Equal(t, int64(1250), state.Settlement.Chargeable.Amount)
}

// TestIntegrationDuplicateStartReturnsExistingRun pins the SDK behaviour that
// CreateBill has to work around: starting a workflow whose ID already exists
// does NOT return an error, it returns a handle to the existing run.
//
// If a future SDK version starts reporting this as an error, this test fails
// and the explicit existence check in CreateBill can be simplified.
func TestIntegrationDuplicateStartReturnsExistingRun(t *testing.T) {
	b := startBill(t, time.Hour)
	ctx := context.Background()

	_, err := b.add(t, "item-1", "API calls", 1250, USD)
	require.NoError(t, err)

	second, err := b.c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       workflowIDFor(b.billID),
		TaskQueue:                "some-other-queue",
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	}, BillWorkflow, StartBillInput{BillID: b.billID, CustomerID: b.customer})

	require.NoError(t, err, "the SDK swallows the duplicate; CreateBill checks explicitly instead")
	require.Equal(t, b.run.GetRunID(), second.GetRunID(), "it returned the existing run")

	// Crucially, the original bill is untouched — no second run, no reset.
	state := b.query(t)
	require.Len(t, state.LineItems, 1)
	require.Equal(t, int64(1250), state.Subtotals["USD"].Amount)
}

// TestIntegrationPeriodElapsedClosesBill exercises the durable timer for real
// rather than with simulated time.
func TestIntegrationPeriodElapsedClosesBill(t *testing.T) {
	b := startBill(t, 3*time.Second)

	_, err := b.add(t, "item-1", "Monthly fee", 2500, USD)
	require.NoError(t, err)

	// No close is ever requested; the fee period must close the bill itself.
	var closed BillState
	require.NoError(t, b.run.Get(context.Background(), &closed))

	require.Equal(t, StatusClosed, closed.Status)
	require.Equal(t, ClosedByPeriod, *closed.CloseReason)
	require.Equal(t, int64(2500), closed.Settlement.Chargeable.Amount)

	// The automatic close archives on exactly the same path as a requested one.
	archived, err := loadArchivedBill(context.Background(), b.billID)
	require.NoError(t, err)
	require.Equal(t, ClosedByPeriod, *archived.CloseReason)
}

// TestIntegrationSubCentCarriesAcrossRealBills is the headline behaviour proven
// end to end: three consecutive bills, each worth a third of a cent, on one
// customer — the third one charges a real cent.
func TestIntegrationSubCentCarriesAcrossRealBills(t *testing.T) {
	ctx := context.Background()
	c := temporalClient(t)
	queue := startWorker(t, c)
	customer := newTestCustomer(t, ctx)

	type outcome struct{ applied, charged, carried int64 }
	var got []outcome

	for i := 0; i < 3; i++ {
		billID := "bill-" + uuid.NewString()
		now := time.Now().UTC()

		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:        workflowIDFor(billID),
			TaskQueue: queue,
		}, BillWorkflow, StartBillInput{
			BillID:      billID,
			CustomerID:  customer,
			PeriodStart: now,
			PeriodEnd:   now.Add(time.Hour),
		})
		require.NoError(t, err)

		b := testBill{c: c, billID: billID, customer: customer, run: run}
		_, err = b.add(t, "item-1", "single tetri", 1, GEL)
		require.NoError(t, err)

		closed, err := b.close(t, "close-1")
		require.NoError(t, err)

		s := closed.Settlement
		got = append(got, outcome{s.RemainderAppliedMicros, s.Chargeable.Amount, s.CarriedRemainderMicros})
	}

	// 1 tetri = 3704 micro-USD. Nothing is chargeable until the fractions from
	// three bills together cross a whole cent.
	require.Equal(t, []outcome{
		{applied: 0, charged: 0, carried: 3_704},
		{applied: 3_704, charged: 0, carried: 7_408},
		{applied: 7_408, charged: 1, carried: 1_112},
	}, got)

	// Nothing was created or destroyed: everything accrued is billed or carried.
	const accrued = 3 * 3_704
	billed := (got[0].charged + got[1].charged + got[2].charged) * 10_000
	require.Equal(t, int64(accrued), billed+got[2].carried)

	final, err := loadCustomer(ctx, customer)
	require.NoError(t, err)
	require.Equal(t, int64(1_112), final.RemainderMicrosUSD)
}

// TestIntegrationIdempotencyKeyReuseIsRefused is the end-to-end proof for the
// defect this guard exists to prevent: before it, reusing a key with different
// parameters returned HTTP 200 carrying the *original* charge, and the charge
// the caller actually asked for was silently dropped.
func TestIntegrationIdempotencyKeyReuseIsRefused(t *testing.T) {
	b := startBill(t, time.Hour)

	first, err := b.add(t, "same-key", "first charge", 1000, USD)
	require.NoError(t, err)
	require.Equal(t, int64(1000), first.Subtotal.Amount)

	// An identical retry still replays, as it must.
	retry, err := b.add(t, "same-key", "first charge", 1000, USD)
	require.NoError(t, err)
	require.Equal(t, first.Subtotal.Amount, retry.Subtotal.Amount)

	// The same key with a different charge must be refused outright.
	_, err = b.add(t, "same-key", "COMPLETELY DIFFERENT charge", 5000, GEL)
	require.Error(t, err, "a different charge under a used key must not succeed")

	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr), "expected ApplicationError, got %T", err)
	require.Equal(t, errTypeIdempotencyReuse, appErr.Type())

	// And nothing landed: one item, the original amount, no GEL subtotal.
	state := b.query(t)
	require.Len(t, state.LineItems, 1)
	require.Equal(t, int64(1000), state.Subtotals["USD"].Amount)
	require.NotContains(t, state.Subtotals, "GEL",
		"the refused charge must not have been accrued")
}
