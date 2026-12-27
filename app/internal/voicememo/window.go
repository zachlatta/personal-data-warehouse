// Package voicememo contains the voice memo workflow age policy.
//
// It holds one constant on purpose. The app's external feeds and the phone's
// Google Recorder uploader must agree on it, and neither should import the
// other: the feeds bring server and warehouse code the uploader has no use for.
package voicememo

// WorkflowWindowHours is the age window of the external voice memo workflow feed.
// Recorder recovery only accepts recordings strictly older than this window.
// TestRecoveryWindowMatchesExternalFeed checks the cutoff in the feed SQL literal.
const WorkflowWindowHours = 48
