package billing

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

MaxPeriodSeconds: [
	// Local development: bills close five minutes after they are opened, so the
	// period-end timer can be watched firing instead of waiting for the 1st.
	// Raise it (or set it to 0) to exercise a full month locally.
	if #Meta.Environment.Cloud == "local" {300},

	// Everywhere else a bill runs to the end of its calendar month.
	0,
][0]
