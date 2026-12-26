package mutations

import "path"

// Editing a Google Drive change: a name, a role, whether people are emailed.
// Where a file goes and whom something is shared with were checked when it was
// proposed. An upload's bytes were staged then, and stay staged until the same
// day they would have.

const (
	driveBytesReason  = "PDW uploads exactly the file that was proposed"
	driveSharedReason = "who it is shared with was checked when this was proposed; reject the request if it is wrong"
)

var driveRoleOptions = []editOption{{"reader", "Can view"}, {"commenter", "Can comment"}, {"writer", "Can edit"}}

var driveRecipient = []fixedField{
	fixedAccount,
	{Path: "file_id", Reason: fixedTargetReason},
	{Path: "permission_id", Reason: fixedTargetReason},
	{Path: "permission_type", Reason: driveSharedReason},
	{Path: "email_address", Reason: driveSharedReason},
	{Path: "domain", Reason: driveSharedReason},
	{Path: "expected_role", Reason: "it is the access this person had when this was proposed, and nothing runs if that has changed"},
}

var driveUploadEditSpec = driveEditSpec(GoogleDriveUploadFileOperation, []fixedField{
	fixedAccount,
	{Path: "parent_id", Reason: fixedTargetReason},
	{Path: "mime_type", Reason: driveBytesReason},
	{Path: "data_base64", Reason: driveBytesReason},
	{Path: "sha256", Reason: driveBytesReason},
	{Path: "size_bytes", Reason: driveBytesReason},
	{Path: "staging_key", Reason: driveBytesReason},
}, func(m Mutation) []editField {
	field := driveNameField(m)
	if extension := path.Ext(stringFromAny(m.Payload["name"])); extension != "" {
		field.Warning = "Keep " + extension + " at the end: it says what kind of file this is."
	}
	return []editField{field}
})

var driveFolderEditSpec = driveEditSpec(GoogleDriveCreateFolderOperation, []fixedField{
	fixedAccount,
	{Path: "parent_id", Reason: fixedTargetReason},
}, func(m Mutation) []editField {
	fields := []editField{driveNameField(m)}
	if payloadListLen(m.Payload["initial_permissions"]) > 0 {
		fields = append(fields, driveFolderSharing(m))
	}
	return fields
})

var driveShareEditSpec = driveEditSpec(GoogleDriveAddPermissionOperation, driveRecipient, func(m Mutation) []editField {
	fields := []editField{driveRoleField(m)}
	switch stringFromAny(m.Payload["permission_type"]) {
	case "user", "group":
		fields = append(fields, editField{Path: "send_notification_email", Label: "Email them", Widget: widgetCheckbox, Value: m.Payload["send_notification_email"]})
	}
	return fields
})

var driveRoleEditSpec = driveEditSpec(GoogleDriveUpdatePermissionOperation, driveRecipient, func(m Mutation) []editField {
	return []editField{driveRoleField(m)}
})

func driveNameField(m Mutation) editField {
	return editField{Path: "name", Label: "Name", Widget: widgetText, Value: m.Payload["name"], MaxLength: 255, Required: true}
}

func driveRoleField(m Mutation) editField {
	return editField{Path: "role", Label: "Access", Widget: widgetSelect, Value: m.Payload["role"], Options: driveRoleOptions, Required: true}
}

func driveFolderSharing(m Mutation) editField {
	return editField{Path: "initial_permissions", Label: "Shared with", Widget: widgetRows, Value: m.Payload["initial_permissions"], Columns: []editColumn{
		{Key: "permission_type", Label: "Kind", Widget: widgetFixed},
		{Key: "email_address", Label: "Email", Widget: widgetFixed},
		{Key: "domain", Label: "Domain", Widget: widgetFixed},
		{Key: "role", Label: "Access", Widget: widgetSelect, Options: driveRoleOptions},
		{Key: "send_notification_email", Label: "Email them", Widget: widgetCheckbox},
	}}
}

func driveEditSpec(operation string, fixed []fixedField, fields func(Mutation) []editField) editSpec {
	return editSpec{
		Preview: GoogleDriveProvider, Fixed: fixed, Fields: fields,
		Apply: func(m Mutation, edited map[string]any) (map[string]any, map[string]any, error) {
			payload := m.Payload
			for field, value := range edited {
				if field != "initial_permissions" {
					payload[field] = value
					continue
				}
				rows, err := editRows(payload[field], value, driveFolderSharing(m))
				if err != nil {
					return nil, nil, err
				}
				kept := make([]any, len(rows))
				for i, row := range rows {
					kept[i] = row.Row
				}
				payload[field] = kept
			}
			if role := payload["role"]; role != nil && role == payload["expected_role"] {
				return nil, nil, invalidEdit("role", "They already have this access. Reject the request to leave it as it is.")
			}
			if err := checkDriveEdit(operation, payload); err != nil {
				return nil, nil, invalidEdit(errorPath(err, sortedPaths(edited)), sentence(err))
			}
			view := mapFromAny(m.Preview[GoogleDriveProvider])
			for field := range edited {
				view[field] = payload[field]
			}
			m.Preview[GoogleDriveProvider] = view
			return payload, m.Preview, nil
		},
	}
}

// checkDriveEdit judges an edited payload as a proposal is judged. An upload's
// holds what PDW added when it staged the bytes, so only its name is.
func checkDriveEdit(operation string, payload map[string]any) error {
	if operation == GoogleDriveUploadFileOperation {
		name, _ := payload["name"].(string)
		return validDriveName(name)
	}
	_, err := drivePayload(MutationInput{Type: operation, Raw: payload})
	return err
}
