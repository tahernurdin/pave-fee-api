package billingworker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"encore.app/workflow"
	"encore.dev/storage/sqldb"
)

// billsDB is the billing service's projection, reached by name.
//
// The schema and its migrations stay with billing, which is the service that
// owns them and does all the reading. This service holds the only write path
// into the table, because a write to the projection is an activity and
// activities execute here.
//
// Sharing the database rather than giving the worker its own is the point: the
// projection is one table describing one set of bills, and a second copy would
// be a second thing that could be wrong.
var billsDB = sqldb.Named("billing")

// Projected statuses, spelled with the workflow's own vocabulary so that the
// service writing this column and the service filtering on it cannot drift
// apart. The transient StatusClosing is deliberately not projected: a bill
// whose charge is still running reads as open, and the row moves to closed only
// when the invoice is final.
const (
	statusOpen   = string(workflow.StatusOpen)
	statusClosed = string(workflow.StatusClosed)
)

// PersistBill upserts a bill into the projection.
//
// It is a Temporal activity, registered under workflow.PersistBillActivity and
// called only from BillWorkflow. Activities are at-least-once, so it is written
// as an idempotent upsert of the whole row rather than as a delta.
//
// It lives in this service rather than in the workflow package because it
// touches a database, and the workflow package deliberately imports nothing
// from Encore.
func PersistBill(ctx context.Context, req workflow.PersistBillRequest) error {
	bill := req.Bill
	if bill.BillID == "" {
		return errors.New("persist bill: bill_id is required")
	}

	// The presence of a charge is what distinguishes the two writes: the one
	// that announces an open bill, and the one that seals the invoice.
	status := statusOpen
	var (
		closedAt    *time.Time
		closeReason string
		invoiceJSON []byte
	)
	if req.Charge != nil {
		status = statusClosed
		closedAt = bill.ClosedAt
		closeReason = string(bill.CloseReason)

		encoded, err := json.Marshal(workflow.Invoice{Bill: bill, Charge: *req.Charge})
		if err != nil {
			return fmt.Errorf("persist bill %s: encode invoice: %w", bill.BillID, err)
		}
		invoiceJSON = encoded
	}

	// The ON CONFLICT guard stops a late retry of the open write from reverting
	// a bill that has since closed. Activity attempts can overlap, and a
	// projection that can go backwards is worse than one that lags.
	_, err := billsDB.Exec(ctx, `
		INSERT INTO bills (
			id, customer_id, currency, period, status,
			period_start, period_end, opened_at, closed_at, close_reason,
			total_minor_units, invoice, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, now())
		ON CONFLICT (id) DO UPDATE SET
			status            = EXCLUDED.status,
			period_end        = EXCLUDED.period_end,
			closed_at         = EXCLUDED.closed_at,
			close_reason      = EXCLUDED.close_reason,
			total_minor_units = EXCLUDED.total_minor_units,
			invoice           = COALESCE(EXCLUDED.invoice, bills.invoice),
			updated_at        = now()
		WHERE bills.status <> $13 OR EXCLUDED.invoice IS NOT NULL
	`,
		bill.BillID, bill.CustomerID, string(bill.Currency),
		bill.PeriodStart.UTC().Format(workflow.PeriodLayout), status,
		bill.PeriodStart, bill.PeriodEnd, bill.OpenedAt, closedAt, closeReason,
		bill.Total.Amount, invoiceJSON, statusClosed,
	)
	if err != nil {
		return fmt.Errorf("persist bill %s: %w", bill.BillID, err)
	}
	return nil
}
