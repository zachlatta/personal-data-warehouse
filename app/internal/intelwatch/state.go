package intelwatch

import "time"

// State is the one shared row of a watch. A zero time means "never".
type State struct {
	// FailingSince is the first failure of the current run of failures.
	FailingSince time.Time
	// AlertedSince is the FailingSince of the outage whose down alert reached a
	// phone and whose recovery alert has not yet.
	AlertedSince time.Time
	// RecoveredAt is when the alerted outage ended; zero while it goes on.
	RecoveredAt time.Time
	// SendingUntil is one copy's claim on the alert it is sending. It runs out
	// by itself, so a copy that dies while sending does not lose the alert.
	SendingUntil time.Time
	// LastCheckedAt is the newest check any copy recorded.
	LastCheckedAt time.Time
}

type AlertKind string

const (
	AlertDown      AlertKind = "down"
	AlertRecovered AlertKind = "recovered"
)

// Alert is one push that is due.
type Alert struct {
	Kind AlertKind
	// Since is when the outage began.
	Since time.Time
	// Until is when it ended (AlertRecovered only).
	Until time.Time
}

// Outcome is what one check changed.
type Outcome struct {
	// Started: this check is the first failure.
	Started bool
	// Ended: this check is the first good answer after a failure at EndedSince.
	Ended      bool
	EndedSince time.Time
	// Unalerted: the failures that ended never put an alert on a phone.
	Unalerted bool
	// Due is the alert this copy has claimed and must now send.
	Due *Alert
}

// Rules are the watch's timings.
type Rules struct {
	// Threshold is how long the failures last before the down alert.
	Threshold time.Duration
	// MaxGap is the longest pause between checks across which failures still
	// count as consecutive. After a longer one (PDW was off) nobody knows what
	// happened in between, so the count starts again.
	MaxGap time.Duration
	// Lease is how long a claim lasts. It must outlast one push.
	Lease time.Duration
}

// advance applies one check to the shared state. It is the whole state
// machine: the store runs it under a row lock, so two copies of the app apply
// their checks one after the other and only one of them claims an alert.
func advance(s State, at time.Time, good bool, rules Rules) (State, Outcome) {
	var out Outcome
	// Another copy already recorded a newer check. A lead beyond MaxGap is a
	// clock that jumped, not a newer check.
	if lead := s.LastCheckedAt.Sub(at); !s.LastCheckedAt.IsZero() && lead > 0 && lead <= rules.MaxGap {
		return s, out
	}
	lastChecked := s.LastCheckedAt
	s.LastCheckedAt = at
	alerted := !s.AlertedSince.IsZero()

	if good {
		if !s.FailingSince.IsZero() {
			out.Ended, out.EndedSince = true, s.FailingSince
			out.Unalerted = !s.FailingSince.Equal(s.AlertedSince)
		}
		s.FailingSince = time.Time{}
		if alerted && s.RecoveredAt.IsZero() {
			s.RecoveredAt = at
		}
		if alerted {
			out.Due = &Alert{Kind: AlertRecovered, Since: s.AlertedSince, Until: s.RecoveredAt}
		}
	} else {
		overdue := !s.FailingSince.IsZero() && lastChecked.Sub(s.FailingSince) >= rules.Threshold
		if s.FailingSince.IsZero() || (!overdue && at.Sub(lastChecked) > rules.MaxGap) {
			out.Started = true
			s.FailingSince = at
		}
		// A new outage may start before the last one's recovery alert got
		// through. Its down alert then replaces that stale recovery.
		stillTheAlertedOutage := alerted && s.RecoveredAt.IsZero()
		if !stillTheAlertedOutage && at.Sub(s.FailingSince) >= rules.Threshold {
			out.Due = &Alert{Kind: AlertDown, Since: s.FailingSince}
		}
	}

	if out.Due != nil {
		if s.SendingUntil.After(at) {
			out.Due = nil // Another copy is sending it.
		} else {
			s.SendingUntil = at.Add(rules.Lease)
		}
	}
	return s, out
}

// delivered records that an alert reached at least one phone.
func delivered(s State, alert Alert) State {
	s.SendingUntil = time.Time{}
	switch alert.Kind {
	case AlertDown:
		s.AlertedSince, s.RecoveredAt = alert.Since, time.Time{}
	case AlertRecovered:
		if s.AlertedSince.Equal(alert.Since) {
			s.AlertedSince, s.RecoveredAt = time.Time{}, time.Time{}
		}
	}
	return s
}

// released gives up a claim after a push that reached nobody, so the next
// check sends it again.
func released(s State) State {
	s.SendingUntil = time.Time{}
	return s
}
