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
}

var cfg = config.Load[*Config]()
