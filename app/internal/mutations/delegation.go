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

import "sort"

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

// DelegationCatalogEntry is one operation's tier, for the review surface.
type DelegationCatalogEntry struct {
	Operation string         `json:"operation"`
	Tier      DelegationTier `json:"tier"`
}

// DelegationCatalog lists every classified operation, sorted.
func DelegationCatalog() []DelegationCatalogEntry {
	out := make([]DelegationCatalogEntry, 0, len(delegationTiers))
	for op, tier := range delegationTiers {
		out = append(out, DelegationCatalogEntry{Operation: op, Tier: tier})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Operation < out[j].Operation })
	return out
}
