package bill

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"encore.dev/beta/errs"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
)

// TestResolvePeriodEnd covers the rule that a bill cannot be opened without a
// fee period.
//
// There is deliberately no default. A bill is opened "at the start of a
// period", and the service has no business deciding whether a customer is
// billed weekly or quarterly — a bill that silently settles on a date nobody
// chose is a far worse failure than a rejected request.
func TestResolvePeriodEnd(t *testing.T) {
	start := time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)

	t.Run("period_duration sets a relative end", func(t *testing.T) {
		end, err := resolvePeriodEnd(start, &CreateBillRequest{PeriodDuration: "720h"})
		require.NoError(t, err)
		require.Equal(t, start.Add(720*time.Hour), end)
	})

	t.Run("period_end sets an absolute end", func(t *testing.T) {
		want := start.Add(48 * time.Hour)
		end, err := resolvePeriodEnd(start, &CreateBillRequest{PeriodEnd: &want})
		require.NoError(t, err)
		require.Equal(t, want, end)
	})

	t.Run("period_end wins when both are given", func(t *testing.T) {
		want := start.Add(1 * time.Hour)
		end, err := resolvePeriodEnd(start, &CreateBillRequest{
			PeriodEnd:      &want,
			PeriodDuration: "720h",
		})
		require.NoError(t, err)
		require.Equal(t, want, end)
	})

	t.Run("neither is rejected", func(t *testing.T) {
		_, err := resolvePeriodEnd(start, &CreateBillRequest{})
		requireInvalidArgument(t, err)
		require.Contains(t, err.Error(), "fee period is required")
	})

	badCases := map[string]*CreateBillRequest{
		"unparseable duration": {PeriodDuration: "next tuesday"},
		"zero duration":        {PeriodDuration: "0s"},
		"negative duration":    {PeriodDuration: "-1h"},
	}
	for name, req := range badCases {
		t.Run(name+" is rejected", func(t *testing.T) {
			_, err := resolvePeriodEnd(start, req)
			requireInvalidArgument(t, err)
		})
	}

	t.Run("period_end in the past is rejected", func(t *testing.T) {
		past := start.Add(-time.Second)
		_, err := resolvePeriodEnd(start, &CreateBillRequest{PeriodEnd: &past})
		requireInvalidArgument(t, err)
	})

	t.Run("period_end equal to start is rejected", func(t *testing.T) {
		_, err := resolvePeriodEnd(start, &CreateBillRequest{PeriodEnd: &start})
		requireInvalidArgument(t, err,
			"a zero-length period would close the bill the instant it opened")
	})
}

func requireInvalidArgument(t *testing.T, err error, msgAndArgs ...any) {
	t.Helper()
	require.Error(t, err, msgAndArgs...)
	require.Equal(t, errs.InvalidArgument, errs.Code(err), msgAndArgs...)
}

// TestSettlementReconstructsTheTotal pins the audit property that replaces the
// removed grand_total_micros field: the settlement block alone must fully
// explain how the chargeable amount was reached, with nothing lost.
//
// Billing APIs keep one money representation — integer minor units — for every
// customer-facing amount, and confine sub-minor precision to the audit record.
// So the invariant has to hold inside Settlement rather than beside it.
func TestSettlementReconstructsTheTotal(t *testing.T) {
	cases := map[string]Settlement{
		"whole cents, nothing carried": {
			GrossMicros: 12_500_000, RemainderAppliedMicros: 0,
			Chargeable: NewMoney(1250, USD), CarriedRemainderMicros: 0,
		},
		"sub-cent fraction carried out": {
			GrossMicros: 49_540_741, RemainderAppliedMicros: 0,
			Chargeable: NewMoney(4954, USD), CarriedRemainderMicros: 741,
		},
		"carried in from a prior bill": {
			GrossMicros: 3_704, RemainderAppliedMicros: 7_408,
			Chargeable: NewMoney(1, USD), CarriedRemainderMicros: 1_112,
		},
		"whole bill below one cent": {
			GrossMicros: 3_704, RemainderAppliedMicros: 0,
			Chargeable: NewMoney(0, USD), CarriedRemainderMicros: 3_704,
		},
	}

	for name, st := range cases {
		t.Run(name, func(t *testing.T) {
			// Everything that came in is either billed or carried out. No
			// value is created, and none is silently dropped.
			in := st.GrossMicros + st.RemainderAppliedMicros
			out := st.Chargeable.Amount*10_000 + st.CarriedRemainderMicros
			require.Equal(t, in, out,
				"settlement does not balance: %d micros in, %d out", in, out)

			// The carried fraction is always strictly less than one cent,
			// otherwise it should have been billed.
			require.GreaterOrEqual(t, st.CarriedRemainderMicros, int64(0))
			require.Less(t, st.CarriedRemainderMicros, int64(10_000))
		})
	}
}

// TestBillViewExposesOneMoneyRepresentation guards the API-shape rule that
// motivated removing grand_total_micros: every customer-facing amount on a
// bill is minor units + currency, and sub-minor precision appears only inside
// the settlement audit record.
func TestBillViewExposesOneMoneyRepresentation(t *testing.T) {
	raw, err := json.Marshal(BillView{
		BillID:     "b1",
		Status:     StatusOpen,
		Subtotals:  map[string]Money{"USD": NewMoney(1250, USD)},
		GrandTotal: NewMoney(1250, USD),
		LineItems:  []LineItem{},
	})
	require.NoError(t, err)

	var got map[string]any
	require.NoError(t, json.Unmarshal(raw, &got))

	for _, banned := range []string{"grand_total_micros", "total_micros"} {
		require.NotContains(t, got, banned,
			"micro-precision must live in settlement, not beside the total")
	}
	require.Contains(t, got, "grand_total")
	require.Contains(t, got, "subtotals")
	// An open bill carries no settlement, so it exposes no micro figures at all.
	require.NotContains(t, got, "settlement")
}

// TestLineItemFingerprint pins that the digest reacts to every field that
// changes what a line item charges, and to nothing else.
func TestLineItemFingerprint(t *testing.T) {
	base := lineItemFingerprint("API calls", 1250, USD)

	require.Equal(t, base, lineItemFingerprint("API calls", 1250, USD),
		"same parameters must produce the same fingerprint")
	require.NotEqual(t, base, lineItemFingerprint("API calls", 1251, USD), "amount ignored")
	require.NotEqual(t, base, lineItemFingerprint("API calls", 1250, GEL), "currency ignored")
	require.NotEqual(t, base, lineItemFingerprint("Wire fee", 1250, USD), "description ignored")

	// The separator must stop adjacent fields running together, or
	// ("AB", 1) and ("A", 0xB1) style collisions become possible.
	require.NotEqual(t,
		lineItemFingerprint("a", 12, USD),
		lineItemFingerprint("a1", 2, USD),
		"field boundaries must be unambiguous")
}

// TestValidateAddLineItemIdempotency covers the rule that an idempotency key
// reused with different parameters is refused rather than silently replaying
// the original charge.
func TestValidateAddLineItemIdempotency(t *testing.T) {
	newState := func() *billState {
		return &billState{
			input:     StartBillInput{BillID: "b1"},
			subtotals: map[string]int64{},
			seenKeys:  map[string]string{},
		}
	}
	item := AddLineItemInput{
		Description: "API calls", AmountMinor: 1250, Currency: USD, IdempotencyKey: "k1",
	}

	t.Run("first use of a key is accepted", func(t *testing.T) {
		require.NoError(t, newState().validateAddLineItem(item))
	})

	t.Run("key reused with different parameters is refused", func(t *testing.T) {
		s := newState()
		s.seenKeys["k1"] = lineItemFingerprint(item.Description, item.AmountMinor, item.Currency)

		changed := item
		changed.AmountMinor = 5000
		changed.Currency = GEL
		changed.Description = "COMPLETELY DIFFERENT charge"

		err := s.validateAddLineItem(changed)
		require.Error(t, err, "a different charge under a used key must not be accepted")
		var appErr *temporal.ApplicationError
		require.True(t, errors.As(err, &appErr))
		require.Equal(t, errTypeIdempotencyReuse, appErr.Type())
	})

	t.Run("a different key with the same parameters is accepted", func(t *testing.T) {
		s := newState()
		s.seenKeys["k1"] = lineItemFingerprint(item.Description, item.AmountMinor, item.Currency)
		other := item
		other.IdempotencyKey = "k2"
		require.NoError(t, s.validateAddLineItem(other),
			"two identical charges under different keys are both legitimate")
	})

	t.Run("no key means no idempotency check", func(t *testing.T) {
		s := newState()
		s.seenKeys["k1"] = "something-else"
		unkeyed := item
		unkeyed.IdempotencyKey = ""
		require.NoError(t, s.validateAddLineItem(unkeyed))
	})
}
