package billing

import "encore.dev/config"

// Config is the billing service's environment-specific wiring, resolved from
// config.cue at compile time.
//
// The Temporal address belongs here rather than in a secret or a hardcoded
// constant: it differs per environment but is not sensitive, and Encore's
// config system is the idiomatic place for exactly that. Credentials for a
// real cluster would go through Encore's secrets manager instead.
type Config struct {
	// TemporalHostPort is the address of the Temporal frontend service.
	TemporalHostPort config.String
	// TemporalNamespace is the namespace bills are created in.
	TemporalNamespace config.String

	// MaxPeriodSeconds caps how long a bill stays open, counted from the moment
	// it is created. Zero — the production value — means uncapped: a bill runs
	// to the end of its calendar month.
	//
	// It exists because a durable timer whose only observable firing is weeks
	// away is a timer nobody can demonstrate. Lowering it locally makes the
	// period-end close happen in seconds, so the behaviour can be watched
	// rather than taken on trust.
	//
	// It only ever brings the period's end forward; the start stays the first
	// instant of the month. That is what keeps the bill id honest, since the id
	// names the month the period starts in, and keeps two of a customer's bills
	// unable to overlap.
	MaxPeriodSeconds config.Int
}

var cfg = config.Load[*Config]()
