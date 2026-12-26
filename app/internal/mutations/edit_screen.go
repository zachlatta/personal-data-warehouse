package mutations

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// Editing which displays of a captured moment are deleted. The deletion is
// permanent, so each choice says what goes, and a saved one is counted again
// from the warehouse, as a proposal is.

// everyDisplay is the choice that names no display.
const everyDisplay = "all"

var screenPurgeEditSpec = editSpec{
	Preview: "screen_timelapse_purge",
	Lookup:  true,
	Fields: func(m Mutation) []editField {
		displays := screenPurgeDisplays(m)
		value := everyDisplay
		if only := int64FromAny(m.Payload["display_index"]); only > 0 {
			value = strconv.FormatInt(only, 10)
		}
		field := editField{Path: "display_index", Label: "Delete", Widget: widgetSelect, Value: value, Required: true,
			Options: []editOption{{everyDisplay, "Every display"}}, Notes: map[string]string{everyDisplay: screenPurgeNote(displays, 0)}}
		for _, display := range displays {
			option := strconv.FormatInt(display, 10)
			field.Options = append(field.Options, editOption{option, "Only display " + option})
			field.Notes[option] = screenPurgeNote(displays, display)
		}
		return []editField{field}
	},
	Fixed: []fixedField{
		{Path: "device", Reason: fixedTargetReason},
		{Path: "captured_at", Reason: fixedTargetReason},
		{Path: "reason", Reason: "it is the record of why this was asked for"},
	},
	DefaultTitle: func(payload map[string]any) string {
		target, ok := screenTimelapsePurgeTargetFromPayload(payload)
		if !ok {
			return ""
		}
		return screenTimelapsePurgeTitle(target)
	},
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		value, ok := fields["display_index"]
		if !ok {
			return m.Payload, m.Preview, nil
		}
		if value == everyDisplay {
			delete(m.Payload, "display_index")
			return m.Payload, m.Preview, nil
		}
		display, err := screenTimelapseDisplayIndex(value)
		if err != nil || display == 0 {
			return nil, nil, invalidEdit("display_index", "Choose every display or one of them.")
		}
		// The review read says which displays there are; the lookup below asks
		// the warehouse again either way.
		if known := availableDisplays(m); len(known) > 0 && !slices.Contains(known, int64(display)) {
			return nil, nil, noSuchDisplay(display)
		}
		m.Payload["display_index"] = display
		return m.Payload, m.Preview, nil
	},
}

func noSuchDisplay(display int) error {
	return invalidEdit("display_index", fmt.Sprintf("This moment has no display %d.", display))
}

// availableDisplays is every display the moment had a screenshot of when the
// review was read (hydrateScreenPurges).
func availableDisplays(m Mutation) []int64 {
	items, _ := cloneJSON(mapFromAny(m.Preview["screen_timelapse_purge"])["available_displays"]).([]any)
	displays := []int64{}
	for _, item := range items {
		displays = append(displays, int64FromAny(item))
	}
	return displays
}

func screenPurgeDisplays(m Mutation) []int64 {
	displays := availableDisplays(m)
	if len(displays) == 0 {
		for _, shot := range mapSliceFromAny(mapFromAny(m.Preview["screen_timelapse_purge"])["screenshots"]) {
			displays = append(displays, int64FromAny(shot["display_index"]))
		}
	}
	return displays
}

// namedDisplays is "display 1 and display 2", less one of them.
func namedDisplays(displays []int64, without int64) string {
	names := []string{}
	for _, display := range displays {
		if display != without {
			names = append(names, "display "+strconv.FormatInt(display, 10))
		}
	}
	return strings.Join(names, " and ")
}

// screenPurgeNote says what deleting one display (0: every one) takes with it.
func screenPurgeNote(displays []int64, only int64) string {
	text := "Deletes everything of this moment"
	if all := namedDisplays(displays, 0); only == 0 && all != "" {
		text = "Deletes the screenshots of every display of this moment: " + all
	}
	if only > 0 {
		text = fmt.Sprintf("Deletes the screenshot of display %d only", only)
		if kept := namedDisplays(displays, only); kept != "" {
			text += " and keeps " + kept
		}
	}
	text += ". The accessibility tree of the whole moment, the agent readings of what goes, and what agent runs kept of the moment go too"
	if deletesTimelineEvent(displays, only) {
		text += ", and so does its timeline event"
	}
	return text + ". This cannot be undone."
}

// The first display is the one the moment's timeline event stands for.
func deletesTimelineEvent(displays []int64, only int64) bool {
	return only <= 1 && slices.Contains(displays, 1)
}

// lookupEditedScreenPurge counts what an edited purge deletes.
func (s *PostgresStore) lookupEditedScreenPurge(ctx context.Context, m Mutation) (Mutation, error) {
	target, ok := screenTimelapsePurgeTargetFromPayload(m.Payload)
	if !ok {
		return Mutation{}, invalidEdit("", "This request does not hold a readable moment.")
	}
	moment, err := s.screenTimelapseMoment(ctx, target)
	if err != nil {
		return Mutation{}, fmt.Errorf("read the screen capture to delete: %w", err)
	}
	if err := screenTimelapsePurgeMatches(target, moment); err != nil {
		if target.DisplayIndex > 0 {
			return Mutation{}, noSuchDisplay(target.DisplayIndex)
		}
		return Mutation{}, &EditError{HTTPStatus: http.StatusConflict, Message: "PDW no longer has anything of this moment.", Precondition: true}
	}
	m.Preview = map[string]any{"screen_timelapse_purge": screenTimelapsePurgePreview(target, moment)}
	return m, nil
}

// hydrateScreenPurges adds the displays a waiting purge may choose from. Without
// them the form offers the ones the proposal matched.
func (s *PostgresStore) hydrateScreenPurges(ctx context.Context, mutations []Mutation) {
	for i, m := range mutations {
		target, ok := screenTimelapsePurgeTargetFromPayload(m.Payload)
		if m.Operation != ScreenTimelapsePurgeMomentOperation || m.Status != StatusPendingReview || !ok {
			continue
		}
		target.DisplayIndex = 0
		moment, err := s.screenTimelapseMoment(ctx, target)
		if err != nil {
			continue
		}
		displays := []any{}
		for _, shot := range moment.Screenshots {
			displays = append(displays, int64FromAny(shot["display_index"]))
		}
		preview, section := cloneMap(m.Preview), cloneMap(mapFromAny(m.Preview["screen_timelapse_purge"]))
		section["available_displays"] = displays
		preview["screen_timelapse_purge"] = section
		mutations[i].Preview = preview
	}
}
