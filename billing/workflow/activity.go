package workflow

import (
	"context"
	"fmt"
	"strings"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
)

// ChargeBill collects the money for a sealed bill.
//
// This is a mock — a real implementation would call a payment processor — but
// two of its properties are deliberate and would carry over unchanged:
//
//   - It is idempotent. The reference is derived from the bill ID rather than
//     from a clock or a random source, so a second execution (which
//     at-least-once activity semantics permit after a worker crash) produces
//     the same receipt instead of charging the customer twice. A real
//     implementation would pass the bill ID as the processor's idempotency key,
//     which is the same idea.
//   - A malformed request fails non-retryably. Retrying a request the processor
//     is never going to accept only burns the retry budget and delays the
//     failure the operator needs to see.
//
// Activities, unlike workflows, may do whatever they like — network calls,
// wall-clock reads, randomness — because Temporal records their result rather
// than replaying their execution.
func ChargeBill(ctx context.Context, req ChargeRequest) (*ChargeReceipt, error) {
	logger := activity.GetLogger(ctx)

	switch {
	case req.BillID == "":
		return nil, temporal.NewNonRetryableApplicationError(
			"bill_id is required", "InvalidChargeRequest", nil)
	case !req.Total.Currency.Valid():
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("unsupported currency %q", req.Total.Currency), "InvalidChargeRequest", nil)
	}

	ref := chargeReference(req.BillID)
	logger.Info("collected payment",
		"bill_id", req.BillID,
		"customer_id", req.CustomerID,
		"total", req.Total.String(),
		"items", req.ItemCount,
		"reference", ref)

	return &ChargeReceipt{Reference: ref}, nil
}

// chargeReference derives a stable payment reference from the bill ID.
func chargeReference(billID string) string {
	return "ch_" + strings.NewReplacer("::", "_", " ", "_").Replace(billID)
}
