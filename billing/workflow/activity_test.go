package workflow

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"encore.app/billing/money"
)

func newActivityEnv(t *testing.T) *testsuite.TestActivityEnvironment {
	t.Helper()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(ChargeBill)
	return env
}

func executeCharge(t *testing.T, req ChargeRequest) (ChargeReceipt, error) {
	t.Helper()

	val, err := newActivityEnv(t).ExecuteActivity(ChargeBill, req)
	if err != nil {
		return ChargeReceipt{}, err
	}

	var receipt ChargeReceipt
	require.NoError(t, val.Get(&receipt))
	return receipt, nil
}

func TestChargeBill(t *testing.T) {
	t.Parallel()

	receipt, err := executeCharge(t, ChargeRequest{
		BillID:     testBillID,
		CustomerID: testCustomerID,
		Total:      usd(2150),
		ItemCount:  3,
	})
	require.NoError(t, err)
	// The reference carries the currency because the bill id does, so the USD
	// and GEL bills a customer may hold for the same month cannot collide on
	// one payment reference.
	require.Equal(t, "ch_bill_cust_42_USD_2026-01", receipt.Reference)
}

// Activities run at-least-once: a worker can crash after the charge lands but
// before the result is recorded, and Temporal will run it again. Deriving the
// reference from the bill ID rather than from a clock keeps the second run from
// looking like a second charge.
func TestChargeBillIsIdempotent(t *testing.T) {
	t.Parallel()

	req := ChargeRequest{BillID: testBillID, CustomerID: testCustomerID, Total: usd(2150), ItemCount: 3}

	first, err := executeCharge(t, req)
	require.NoError(t, err)
	second, err := executeCharge(t, req)
	require.NoError(t, err)

	require.Equal(t, first.Reference, second.Reference)
}

// A request the processor will never accept must not consume the retry budget.
func TestChargeBillFailsNonRetryablyOnBadRequest(t *testing.T) {
	t.Parallel()

	tests := map[string]ChargeRequest{
		"missing bill id":      {CustomerID: testCustomerID, Total: usd(100)},
		"unsupported currency": {BillID: testBillID, Total: money.Money{Amount: 100, Currency: "EUR"}},
	}

	for name, req := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := executeCharge(t, req)
			require.Error(t, err)

			var appErr *temporal.ApplicationError
			require.ErrorAs(t, err, &appErr)
			require.True(t, appErr.NonRetryable(), "want a non-retryable error, got %v", err)
			require.Equal(t, "InvalidChargeRequest", appErr.Type())
		})
	}
}
