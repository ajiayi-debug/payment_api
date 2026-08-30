package bill

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// lineItemFingerprint is a stable digest of the parameters that decide what a
// line item actually charges.
//
// It is deterministic — a fixed field order and no map iteration — so workflow
// code may call it during replay and get the same answer it got originally.
func lineItemFingerprint(description string, amountMinor int64, currency Currency) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%s", description, amountMinor, currency)))
	return hex.EncodeToString(sum[:8])
}

// updateIDFor derives the Temporal Update ID used to deduplicate an accrual.
//
// The fingerprint is part of the ID on purpose. Keying only on the client's
// idempotency key would make Temporal replay the *first* result whenever that
// key came back with different parameters, so a client that reused a key by
// mistake would be told 200 and shown a charge it did not ask for, while the
// charge it did ask for was silently dropped. Folding the payload in means a
// mismatched retry arrives as a genuinely new Update, which the workflow's
// validator can then refuse — see billState.validateAddLineItem.
func updateIDFor(idempotencyKey, fingerprint string) string {
	return idempotencyKey + ":" + fingerprint
}
