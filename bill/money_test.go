package bill

import (
	"testing"

	"github.com/shopspring/decimal"
)

func TestFormatMinor(t *testing.T) {
	tests := []struct {
		amount int64
		cur    Currency
		want   string
	}{
		{0, USD, "0.00"},
		{5, USD, "0.05"},
		{1250, USD, "12.50"},
		{100000, GEL, "1000.00"},
		{-1250, USD, "-12.50"},
	}
	for _, tt := range tests {
		if got := formatMinor(tt.amount, tt.cur); got != tt.want {
			t.Errorf("formatMinor(%d, %s) = %q, want %q", tt.amount, tt.cur, got, tt.want)
		}
	}
}

func TestMinorToMicros(t *testing.T) {
	got, err := minorToMicros(1250, USD)
	if err != nil {
		t.Fatalf("minorToMicros: %v", err)
	}
	if want := int64(12_500_000); got != want {
		t.Errorf("minorToMicros(1250, USD) = %d, want %d", got, want)
	}
}

func TestConvertToMicros(t *testing.T) {
	gelToUSD := decimal.RequireFromString("0.37037037")
	usdToGEL := decimal.RequireFromString("2.70000000")

	tests := []struct {
		name     string
		amount   int64
		from, to Currency
		rate     decimal.Decimal
		want     int64
	}{
		// 100.00 GEL * 0.37037037 = 37.037037 USD = 37_037_037 micros.
		{"100 GEL to USD", 10000, GEL, USD, gelToUSD, 37_037_037},
		{"100 USD to GEL", 10000, USD, GEL, usdToGEL, 270_000_000},
		{"zero stays zero", 0, GEL, USD, gelToUSD, 0},
		// The case that used to truncate to nothing: 1 tetri is worth
		// 0.0037037 USD, which is now representable rather than rounded to 0.
		{"one tetri survives", 1, GEL, USD, gelToUSD, 3704},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := convertToMicros(tt.amount, tt.from, tt.to, tt.rate)
			if err != nil {
				t.Fatalf("convertToMicros: %v", err)
			}
			if got != tt.want {
				t.Errorf("convertToMicros(%d, %s->%s) = %d, want %d",
					tt.amount, tt.from, tt.to, got, tt.want)
			}
		})
	}
}

func TestConvertToMicrosRejectsNonPositiveRate(t *testing.T) {
	for _, rate := range []string{"0", "-1.5"} {
		if _, err := convertToMicros(100, GEL, USD, decimal.RequireFromString(rate)); err == nil {
			t.Errorf("convertToMicros with rate %s: expected error, got nil", rate)
		}
	}
}

func TestSplitMicros(t *testing.T) {
	tests := []struct {
		micros        int64
		wantCents     int64
		wantRemainder int64
	}{
		{0, 0, 0},
		{3704, 0, 3704},          // a third of a cent: charges nothing, carries it all
		{10_000, 1, 0},           // exactly one cent
		{37_037_037, 3703, 7037}, // 37.037037 USD -> 3703 cents + 0.7037 of a cent
		{9_999, 0, 9999},         // just under a cent still carries
	}
	for _, tt := range tests {
		cents, rem, err := splitMicros(tt.micros, USD)
		if err != nil {
			t.Fatalf("splitMicros(%d): %v", tt.micros, err)
		}
		if cents != tt.wantCents || rem != tt.wantRemainder {
			t.Errorf("splitMicros(%d) = (%d cents, %d micros), want (%d, %d)",
				tt.micros, cents, rem, tt.wantCents, tt.wantRemainder)
		}
		// The split must never lose or invent value.
		if got := cents*10_000 + rem; got != tt.micros {
			t.Errorf("splitMicros(%d) does not reconstruct: %d", tt.micros, got)
		}
	}
}

func TestSplitMicrosRejectsNegative(t *testing.T) {
	if _, _, err := splitMicros(-1, USD); err == nil {
		t.Error("splitMicros(-1): expected error, got nil")
	}
}

// The bug that motivated the per-currency ledger: converting each line item
// individually and summing the rounded results loses the entire charge when the
// items are small. Summing first and converting once does not.
func TestPerCurrencyLedgerBeatsPerItemConversion(t *testing.T) {
	gelToUSD := decimal.RequireFromString("0.37037037")
	const items, each = 100, int64(1) // 100 line items of 1 tetri = 1.00 GEL

	// The old approach: convert and round each item, then sum.
	var perItemCents int64
	for i := 0; i < items; i++ {
		micros, err := convertToMicros(each, GEL, USD, gelToUSD)
		if err != nil {
			t.Fatalf("convertToMicros: %v", err)
		}
		cents, _, err := splitMicros(micros, USD)
		if err != nil {
			t.Fatalf("splitMicros: %v", err)
		}
		perItemCents += cents
	}
	if perItemCents != 0 {
		t.Fatalf("expected the per-item approach to lose everything, got %d cents", perItemCents)
	}

	// The current approach: sum in GEL (exact), convert the subtotal once.
	subtotal := each * items
	micros, err := convertToMicros(subtotal, GEL, USD, gelToUSD)
	if err != nil {
		t.Fatalf("convertToMicros: %v", err)
	}
	cents, remainder, err := splitMicros(micros, USD)
	if err != nil {
		t.Fatalf("splitMicros: %v", err)
	}

	if cents != 37 {
		t.Errorf("subtotal conversion = %d cents, want 37", cents)
	}
	// And the sliver that is still below a cent is carried, not discarded.
	if remainder != 370 {
		t.Errorf("carried remainder = %d micros, want 370", remainder)
	}
}
