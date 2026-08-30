package bill

import (
	"fmt"

	"github.com/shopspring/decimal"
)

// microsPerMajorUnit is the resolution the settlement arithmetic runs at:
// millionths of a major unit, i.e. micro-USD. One cent is 10,000 micros.
//
// This is not a precision workaround. Precision is protected by never
// converting a line item at all; micros exist because a *bill's* converted
// total can legitimately land between two cents, and that fraction has to be
// representable in order to be carried to the customer's next bill.
const (
	microsExponent     int32 = 6
	microsPerMajorUnit int64 = 1_000_000
)

// microsPerMinorUnit is how many micros make up one minor unit of c — 10,000
// for any two-decimal currency.
func microsPerMinorUnit(c Currency) (int64, error) {
	exp, ok := minorUnitExponent[c]
	if !ok {
		return 0, fmt.Errorf("unknown currency %q", c)
	}
	// e.g. USD: 1_000_000 / 10^2 == 10_000 micros per cent.
	return microsPerMajorUnit / pow10(int64(exp)), nil
}

func pow10(n int64) int64 {
	out := int64(1)
	for i := int64(0); i < n; i++ {
		out *= 10
	}
	return out
}

// minorUnitExponent is the number of decimal places in each currency's minor
// unit. Both currencies in scope happen to use 2, but the arithmetic is written
// against this table rather than assuming it, since zero-decimal currencies
// (JPY, KRW) are a real thing and assuming 2 everywhere is a classic bug.
var minorUnitExponent = map[Currency]int32{
	USD: 2,
	GEL: 2,
}

// NewMoney builds a Money with its Display field rendered.
func NewMoney(amount int64, c Currency) Money {
	return Money{Amount: amount, Currency: c, Display: formatMinor(amount, c)}
}

// formatMinor renders minor units as a decimal string, e.g. 1250 -> "12.50".
func formatMinor(amount int64, c Currency) string {
	exp, ok := minorUnitExponent[c]
	if !ok {
		exp = 2
	}
	return decimal.New(amount, -exp).StringFixed(exp)
}

// formatMicros renders micro-units as a decimal string, e.g. 3704 -> "0.003704".
func formatMicros(micros int64) string {
	return decimal.New(micros, -microsExponent).StringFixed(microsExponent)
}

// minorToMicros widens an exact minor-unit amount to micros.
//
// This is exact and involves no I/O, so the workflow calls it directly for the
// settlement currency rather than paying for an Activity round-trip to be told
// that USD converts to USD at 1.0.
func minorToMicros(amount int64, c Currency) (int64, error) {
	per, err := microsPerMinorUnit(c)
	if err != nil {
		return 0, err
	}
	if per != 0 && (amount > maxInt64/per || amount < -maxInt64/per) {
		return 0, fmt.Errorf("amount %d %s overflows when widened to micros", amount, c)
	}
	return amount * per, nil
}

const maxInt64 = int64(^uint64(0) >> 1)

// convertToMicros converts an amount in from's minor units into micro-units of
// to, at the supplied rate, where rate is expressed as "1 from == rate to".
//
// The result is deliberately NOT rounded to a whole minor unit. Rounding to
// cents is a single, final step that happens once per bill in the settlement,
// after the customer's carried remainder has been added — not here, and never
// per line item.
//
// Rates are never inverted or chained: inverting a rounded rate (1/0.37037037)
// reintroduces exactly the error that storing both directions exists to avoid.
func convertToMicros(amount int64, from, to Currency, rate decimal.Decimal) (int64, error) {
	if rate.LessThanOrEqual(decimal.Zero) {
		return 0, fmt.Errorf("exchange rate %s->%s is not positive: %s", from, to, rate)
	}

	fromExp, ok := minorUnitExponent[from]
	if !ok {
		return 0, fmt.Errorf("unknown currency %q", from)
	}
	if _, ok := minorUnitExponent[to]; !ok {
		return 0, fmt.Errorf("unknown currency %q", to)
	}

	// minor(from) -> major(from) -> major(to) -> micro(to)
	major := decimal.New(amount, -fromExp).Mul(rate)
	micros := major.Shift(microsExponent).Round(0)

	if !micros.IsInteger() || micros.NumDigits() > 18 {
		return 0, fmt.Errorf("converted amount out of range: %s", micros)
	}
	return micros.IntPart(), nil
}

// splitMicros divides a micro amount into whole minor units and the sub-unit
// fraction left over, e.g. 3_704_629 micro-USD -> 370 cents, 4629 micros.
//
// The split floors rather than rounding to nearest, and that is the point:
// whatever is shaved off is not discarded, it is returned as the remainder and
// carried to the customer's next bill. Rounding to nearest here would sometimes
// charge for value that was never accrued.
func splitMicros(micros int64, c Currency) (minorUnits int64, remainder int64, err error) {
	per, err := microsPerMinorUnit(c)
	if err != nil {
		return 0, 0, err
	}
	if micros < 0 {
		return 0, 0, fmt.Errorf("cannot split a negative amount: %d micros", micros)
	}
	return micros / per, micros % per, nil
}
