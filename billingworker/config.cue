package billingworker

// These two must resolve to the same values as billing/config.cue. Encore
// config is per-service, so this is a copy rather than a reference, and these
// are the only two settings the services can drift on — the task queue is
// derived by workflow.TaskQueue, which neither of them can override.
//
// A drifted copy is a worker polling in a namespace, or on a cluster, the API
// never publishes to. billing.WorkerHealth reports either as unavailable, since
// from its side the two look the same: nobody polling.

// Each list acts as a series of case statements: the conditions that match
// contribute a value, and [0] takes the first of them.

TemporalHostPort: [
	// `temporal server start-dev` listens here by default.
	if #Meta.Environment.Cloud == "local" {"localhost:7233"},

	// Placeholder: replace with your Temporal Cloud or self-hosted cluster.
	"temporal.internal:7233",
][0]

TemporalNamespace: [
	if #Meta.Environment.Cloud == "local" {"default"},

	// Cloud environments get their own namespace so a staging bill can never
	// be signalled by production, or vice versa.
	#Meta.Environment.Name,
][0]
