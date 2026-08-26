package billing

// Each list acts as a series of case statements: the conditions that match
// contribute a value, and [0] takes the first of them.

TemporalHostPort: [
	// `temporal server start-dev` listens here by default.
	if #Meta.Environment.Cloud == "local" {"localhost:7233"},

	// TODO: point this at your Temporal Cloud or self-hosted cluster.
	"temporal.internal:7233",
][0]

TemporalNamespace: [
	if #Meta.Environment.Cloud == "local" {"default"},

	// Cloud environments get their own namespace so a staging bill can never
	// be signalled by production, or vice versa.
	#Meta.Environment.Name,
][0]
