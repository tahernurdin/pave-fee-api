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
//     from a clock or a random source, so the second execution at-least-once
//     semantics permit produces the same receipt instead of charging twice. A
//     real implementation would pass the bill ID as the processor's idempotency
//     key, which is the same idea.
//   - A malformed request fails non-retryably. Retrying something the processor
//     will never accept only burns the budget and delays the failure an operator
//     needs to see.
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
