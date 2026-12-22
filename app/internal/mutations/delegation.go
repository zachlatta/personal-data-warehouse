package mutations

// The delegation tier catalog: which mutation operations a temporary
// approval token (approval_tokens.go) may decide on Zach's behalf. It sits
// beside the type rules (policy.go, TypeRuleFor): a type rule says whether a
// policy may ever auto-approve an operation; a delegation tier says whether a
// human-granted approval token may.
//
//   - forbidden: never delegable. Refused (400) when a token is requested or
//     granted, and refused (403) when a token tries to decide one.
//   - explicit_opt_in: external communication, sharing and destructive
//     operations. Never covered by a providers or all_standard grant; only
//     by a grant that names the operation and that Zach confirmed as high
//     risk (confirmed_high_risk). Any operation not listed here falls in
//     this tier, so a type added later fails closed.
//   - standard: covered by any grant whose scope reaches it.

import (
	"reflect"
	"sort"
	"strings"
)

// DelegationTier is how far an approval token may decide an operation.
type DelegationTier string

const (
	DelegationForbidden     DelegationTier = "forbidden"
	DelegationExplicitOptIn DelegationTier = "explicit_opt_in"
	DelegationStandard      DelegationTier = "standard"
)

// delegationTiers names every operation PDW knows. A parity test holds it to
// MutationHelp() and every *Operation constant, so a new type cannot ship
// without a deliberate tier (and is explicit_opt_in until it has one).
var delegationTiers = map[string]DelegationTier{
	// Never delegable: a credential, a change to the approval rules
	// themselves.
	OnePasswordGetCredentialOperation: DelegationForbidden,
	PolicyChangeOperation:             DelegationForbidden,

	// External communication, sharing, destruction.
	GmailSendEmailOperation:              DelegationExplicitOptIn,
	SlackSendMessageOperation:            DelegationExplicitOptIn,
	AppleMessagesSendMessageOperation:    DelegationExplicitOptIn,
	AndroidMessagesSendMessageOperation:  DelegationExplicitOptIn,
	GoogleDriveAddPermissionOperation:    DelegationExplicitOptIn,
	GoogleDriveUpdatePermissionOperation: DelegationExplicitOptIn,
	GoogleDriveRemovePermissionOperation: DelegationExplicitOptIn,
	GmailDeleteFilterOperation:           DelegationExplicitOptIn,
	GmailDeleteLabelOperation:            DelegationExplicitOptIn,
	CalendarDeleteEventOperation:         DelegationExplicitOptIn,
	ScreenTimelapsePurgeMomentOperation:  DelegationExplicitOptIn,

	// Standard.
	GmailArchiveOperation:               DelegationStandard,
	GmailUnarchiveOperation:             DelegationStandard,
	GmailModifyThreadLabelsOperation:    DelegationStandard,
	GmailCreateLabelOperation:           DelegationStandard,
	GmailUpdateLabelOperation:           DelegationStandard,
	GmailCreateFilterOperation:          DelegationStandard,
	GmailReplaceFilterOperation:         DelegationStandard,
	SlackMarkConversationReadOperation:  DelegationStandard,
	AppleMessagesMarkReadOperation:      DelegationStandard,
	GooglePeopleContactsOperation:       DelegationStandard,
	ContactsBatchMutationOperation:      DelegationStandard,
	CalendarCreateEventOperation:        DelegationStandard,
	CalendarUpdateEventOperation:        DelegationStandard,
	AppleNotesCreateNoteOperation:       DelegationStandard,
	AppleNotesUpdateNoteOperation:       DelegationStandard,
	AppleContactsCreateContactOperation: DelegationStandard,
	AppleContactsUpdateContactOperation: DelegationStandard,
	AppleContactsMergeContactsOperation: DelegationStandard,
	GoogleDriveUploadFileOperation:      DelegationStandard,
	GoogleDriveCreateFolderOperation:    DelegationStandard,
	ResideoSetThermostatOperation:       DelegationStandard,
	PrinterPrintDocumentOperation:       DelegationStandard,
}

// DelegationTierFor returns the tier of an operation: forbidden for anything
// in a forbidden category (door locks, garage doors, payments) whatever it is
// called, the listed tier otherwise, and explicit_opt_in for an operation PDW
// has not classified.
func DelegationTierFor(operation string) DelegationTier {
	if _, forbidden := ForbiddenCategory(operation); forbidden {
		return DelegationForbidden
	}
	if tier, ok := delegationTiers[operation]; ok {
		return tier
	}
	return DelegationExplicitOptIn
}

// delegationProviders are the providers a providers-scoped grant may name:
// the provider column every stored mutation carries.
var delegationProviders = map[string]bool{
	"gmail":                 true,
	"google_people":         true,
	CalendarProvider:        true,
	AppleNotesProvider:      true,
	AppleContactsProvider:   true,
	AppleMessagesProvider:   true,
	AndroidMessagesProvider: true,
	SlackProvider:           true,
	GoogleDriveProvider:     true,
	ScreenTimelapseProvider: true,
	ResideoProvider:         true,
	PrinterProvider:         true,
}

// KnownDelegationProvider reports whether a providers grant may name p.
func KnownDelegationProvider(p string) bool { return delegationProviders[p] }

// DelegationCatalogEntry is one operation's tier, for the review surface
// and the agent asking for a token: Escalatable marks a standard operation
// some of whose payloads DelegationTierForMutation escalates to explicit
// opt-in, and EscalationDescription says which.
type DelegationCatalogEntry struct {
	Operation             string         `json:"operation"`
	Provider              string         `json:"provider"`
	Tier                  DelegationTier `json:"tier"`
	Escalatable           bool           `json:"escalatable"`
	EscalationDescription string         `json:"escalation_description"`
	// Targets is what a grant may limit the operation to
	// (approval_constraints.go), nil when it declares nothing.
	Targets *DelegationTargets `json:"targets,omitempty"`
}

// DelegationCatalog lists every classified operation, sorted.
func DelegationCatalog() []DelegationCatalogEntry {
	out := make([]DelegationCatalogEntry, 0, len(delegationTiers))
	for op, tier := range delegationTiers {
		entry := DelegationCatalogEntry{Operation: op, Provider: operationProvider(op), Tier: tier, Targets: delegationTargets(op)}
		if delegationEscalates(op) {
			entry.Escalatable, entry.EscalationDescription = true, delegationEscalations[op]
		}
		out = append(out, entry)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Operation < out[j].Operation })
	return out
}

// DelegationTierForMutation is the tier of one real mutation: its
// operation's tier, escalated from standard to explicit_opt_in when the
// payload reaches outside Zach's own data (DelegationReasonForMutation says
// how). A forbidden or explicit opt-in operation never moves.
func DelegationTierForMutation(operation string, payload map[string]any) DelegationTier {
	tier := DelegationTierFor(operation)
	if tier == DelegationStandard && DelegationReasonForMutation(operation, payload) != "" {
		return DelegationExplicitOptIn
	}
	return tier
}

// DelegationReasonForMutation explains why a standard operation's payload
// makes it explicit opt-in (external communication, sharing or
// destruction), or "" when it stays standard. Refusals and review badges
// show it.
func DelegationReasonForMutation(operation string, payload map[string]any) string {
	if DelegationTierFor(operation) != DelegationStandard {
		return ""
	}
	switch operation {
	case GoogleDriveCreateFolderOperation:
		if payloadListLen(payload["initial_permissions"]) > 0 {
			return operation + " with initial_permissions shares the folder and requires explicit opt-in"
		}
	case CalendarCreateEventOperation, CalendarUpdateEventOperation:
		attendees := payloadListLen(payload["attendees"]) +
			payloadListLen(mapFromAny(payload["event"])["attendees"]) +
			payloadListLen(mapFromAny(payload["patch"])["attendees"])
		// An empty send_updates is stored and executed as "all".
		if attendees > 0 && strings.TrimSpace(stringFromAny(payload["send_updates"])) != "none" {
			return operation + " with attendees and send_updates other than none emails the attendees and requires explicit opt-in"
		}
	case GmailCreateFilterOperation, GmailReplaceFilterOperation:
		action := mapFromAny(payload["action"])
		if boolFromAny(action["trash"]) {
			return operation + " with action.trash deletes matching mail and requires explicit opt-in"
		}
		for _, field := range []string{"add_labels", "add_label_ids", "create_and_add_labels"} {
			if label := destructiveGmailLabel(action[field]); label != "" {
				return operation + " adding " + label + " deletes or hides matching mail and requires explicit opt-in"
			}
		}
	case GmailModifyThreadLabelsOperation:
		for _, field := range []string{"add_labels", "create_and_add_labels"} {
			if label := destructiveGmailLabel(payload[field]); label != "" {
				return operation + " adding " + label + " deletes or hides the thread and requires explicit opt-in"
			}
		}
	case GooglePeopleContactsOperation, ContactsBatchMutationOperation:
		for _, op := range mapSliceFromAny(payload["operations"]) {
			if canonicalContactOp(strings.ToLower(strings.TrimSpace(stringFromAny(op["op"])))) == "delete_contact" {
				return operation + " with a delete operation removes a contact and requires explicit opt-in"
			}
		}
	}
	return ""
}

// destructiveGmailLabel names TRASH or SPAM in a label list, any case.
func destructiveGmailLabel(value any) string {
	for _, label := range stringSliceFromAny(value) {
		switch upper := strings.ToUpper(strings.TrimSpace(label)); upper {
		case "TRASH", "SPAM":
			return upper
		}
	}
	return ""
}

// payloadListLen is the length of a payload array of any element type (a
// decoded []any or an in-memory typed slice), 0 for anything else.
func payloadListLen(value any) int {
	if value == nil {
		return 0
	}
	v := reflect.ValueOf(value)
	if v.Kind() != reflect.Slice && v.Kind() != reflect.Array {
		return 0
	}
	return v.Len()
}

// operationProvider is the provider column an operation's mutations carry.
func operationProvider(operation string) string {
	switch {
	case operation == GooglePeopleContactsOperation, operation == ContactsBatchMutationOperation:
		return "google_people"
	case strings.HasPrefix(operation, "calendar."):
		return CalendarProvider
	}
	provider, _, _ := strings.Cut(operation, ".")
	return provider
}

// DelegationProviderOf is the provider column a standard operation's
// mutations carry, so a providers-scoped ask can be narrowed to the
// operations it reached. "" for anything else.
func DelegationProviderOf(operation string) string {
	if DelegationTierFor(operation) != DelegationStandard {
		return ""
	}
	if provider := operationProvider(operation); KnownDelegationProvider(provider) {
		return provider
	}
	return ""
}

// delegationEscalations names, for each standard operation
// DelegationReasonForMutation can escalate, which payloads do it. A parity
// test holds the two together.
var delegationEscalations = map[string]string{
	GoogleDriveCreateFolderOperation: "Sharing via initial_permissions",
	CalendarCreateEventOperation:     "Emailing attendees (send_updates != none)",
	CalendarUpdateEventOperation:     "Emailing attendees (send_updates != none)",
	GmailCreateFilterOperation:       "Auto-trashing or spamming mail",
	GmailReplaceFilterOperation:      "Auto-trashing or spamming mail",
	GmailModifyThreadLabelsOperation: "Adding TRASH or SPAM labels",
	GooglePeopleContactsOperation:    "Deleting contacts",
	ContactsBatchMutationOperation:   "Deleting contacts",
}

// delegationEscalates reports whether a standard operation has payloads
// DelegationReasonForMutation escalates to explicit opt-in.
func delegationEscalates(operation string) bool {
	_, ok := delegationEscalations[operation]
	return ok && DelegationTierFor(operation) == DelegationStandard
}

// escalatableOperationNames lists every operation delegationEscalates, sorted.
func escalatableOperationNames() []string {
	out := make([]string, 0, len(delegationEscalations))
	for op := range delegationEscalations {
		if delegationEscalates(op) {
			out = append(out, op)
		}
	}
	sort.Strings(out)
	return out
}
