package billingworker

import "encore.dev/config"

// Config is the worker's environment-specific wiring, resolved from config.cue
// at compile time.
//
// It is deliberately a subset of billing.Config: the worker needs to reach the
// same Temporal cluster and namespace, and needs nothing else. MaxPeriodSeconds
// in particular is not here — the period is resolved once, when the bill is
// created, and reaches the workflow as part of its input.
//
// The two Temporal fields must resolve to the same values as billing's. Encore
// config is per-service, so nothing enforces that at compile time; see
// billing.WorkerHealth, which is what catches it having gone wrong.
type Config struct {
	// TemporalHostPort is the address of the Temporal frontend service.
	TemporalHostPort config.String
	// TemporalNamespace is the namespace bills are executed in.
	TemporalNamespace config.String
}

var cfg = config.Load[*Config]()
