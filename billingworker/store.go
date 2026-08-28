package billingworker

import (
	"context"
	"errors"
	"fmt"

	"encore.app/billstore"
	"encore.app/workflow"
	"encore.dev/storage/sqldb"
)

// store is this service's write access to the billing projection.
//
// The schema and its migrations stay with billing, which owns them and does all
// the reading; this service reaches the same database by name, and the SQL lives
// in billstore so the insert and the selects cannot drift apart. One table for
// one set of bills — a second copy would be a second thing that could be wrong.
var store = billstore.New(sqldb.Named("billing"))

// PersistBill upserts a bill into the projection.
//
// It is a Temporal activity, registered under workflow.PersistBillActivity and
// called only from BillWorkflow. Activities are at-least-once, so the write it
// makes is an idempotent upsert of the whole row rather than a delta.
//
// It lives in this service rather than in the workflow package because it
// touches a database, and the workflow package deliberately imports nothing
// from Encore.
func PersistBill(ctx context.Context, req workflow.PersistBillRequest) error {
	if req.Bill.BillID == "" {
		return errors.New("persist bill: bill_id is required")
	}
	if err := store.Upsert(ctx, req.Bill, req.Charge); err != nil {
		return fmt.Errorf("persist bill: %w", err)
	}
	return nil
}
