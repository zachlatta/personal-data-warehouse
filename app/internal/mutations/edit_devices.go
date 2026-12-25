package mutations

import (
	"fmt"
	"strconv"
	"strings"
)

// Editing what the home devices are asked to do.

var printSidesOptions = []editOption{{PrintOneSided, "One-sided"}, {PrintLongEdge, "Two-sided, flip on the long edge"}, {PrintShortEdge, "Two-sided, flip on the short edge"}}

const printBytesReason = "PDW prints exactly the file that was proposed"

var printDocumentEditSpec = editSpec{
	Preview: "print_document",
	Fields: func(m Mutation) []editField {
		sides, err := PrintDocumentSides(m.Payload)
		if err != nil {
			sides = PrintOneSided
		}
		copies := m.Payload["copies"]
		if copies == nil {
			copies = 1
		}
		return []editField{
			{Path: "copies", Label: "Copies", Widget: widgetNumber, Value: copies, Min: number(1), Max: number(maxPrintCopies), Step: number(1), Required: true},
			{Path: "sides", Label: "Sides", Widget: widgetSelect, Value: sides, Options: printSidesOptions, Required: true},
			{Path: "filename", Label: "File name", Widget: widgetText, Value: m.Payload["filename"], MaxLength: 255, Required: true},
		}
	},
	Fixed: []fixedField{
		{Path: "data_base64", Reason: printBytesReason},
		{Path: "sha256", Reason: printBytesReason},
		{Path: "size_bytes", Reason: printBytesReason},
		{Path: "page_count", Reason: printBytesReason},
		{Path: "content_type", Reason: printBytesReason},
	},
	DefaultTitle: func(payload map[string]any) string { return printDocumentTitle(storedPrintDocument(payload)) },
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		payload := m.Payload
		if value, ok := fields["copies"]; ok {
			copies, err := printWholeNumber(value, "copies", 1, maxPrintCopies, 1)
			if err != nil {
				return nil, nil, invalidEdit("copies", err.Error())
			}
			payload["copies"] = copies
		}
		if _, ok := fields["sides"]; ok {
			sides, err := editChoice(fields, "sides", "Sides", printSidesOptions)
			if err != nil {
				return nil, nil, err
			}
			payload["sides"] = sides
		}
		if _, ok := fields["filename"]; ok {
			name, err := editText(fields, "filename", "The file name", 0)
			if err != nil {
				return nil, nil, err
			}
			if !validPrintFilename(name) {
				return nil, nil, invalidEdit("filename", "The file name must not be blank, longer than 255 bytes, or contain / or \\.")
			}
			payload["filename"] = name
		}
		preview := m.Preview
		preview["print_document"] = printDocumentPreview(storedPrintDocument(payload))
		return payload, preview, nil
	},
}

// storedPrintDocument reads a stored print request, without its bytes.
func storedPrintDocument(payload map[string]any) printDocument {
	sides, err := PrintDocumentSides(payload)
	if err != nil {
		sides = PrintOneSided
	}
	whole := func(key string, max, fallback int) int {
		n, err := printWholeNumber(payload[key], key, 0, max, fallback)
		if err != nil {
			return fallback
		}
		return n
	}
	return printDocument{
		Filename: stringFromAny(payload["filename"]), Size: whole("size_bytes", maxPrintDocumentBytes, 0),
		SHA256: stringFromAny(payload["sha256"]), PageCount: whole("page_count", maxPrintPages, 0),
		Copies: whole("copies", maxPrintCopies, 1), Sides: sides,
	}
}

var thermostatHoldOptions = []editOption{{thermostatHoldTemporary, "Until the next scheduled period"}, {thermostatHoldPermanent, "Until something changes it"}}

var thermostatEditSpec = editSpec{
	Preview: "thermostat",
	Lookup:  true,
	Fields: func(m Mutation) []editField {
		preview := mapFromAny(m.Preview["thermostat"])
		limits := mapFromAny(preview["limits"])
		unit := "°"
		if units := stringFromAny(mapFromAny(preview["current"])["units"]); units != "" {
			unit += strings.ToUpper(units[:1])
		}
		setpoint := func(path, label, key string) editField {
			field := editField{
				Path: path, Label: label, Widget: widgetNumber, Value: m.Payload[path], Step: number(0.5), Unit: unit,
				Min: number(minThermostatDegrees), Max: number(maxThermostatDegrees), Clearable: true, ClearLabel: "Leave as it is",
			}
			// The device's own limits, when the warehouse could be read; the
			// save checks them again either way.
			if low, ok := plainJSON(limits["min_"+key]).(float64); ok && low > minThermostatDegrees {
				field.Min = &low
			}
			if high, ok := plainJSON(limits["max_"+key]).(float64); ok && high > 0 && high < maxThermostatDegrees {
				field.Max = &high
			}
			return field
		}
		return []editField{
			setpoint("heat_setpoint", "Heat to", "heat"),
			setpoint("cool_setpoint", "Cool to", "cool"),
			{Path: "hold", Label: "Hold", Widget: widgetSelect, Value: m.Payload["hold"], Options: thermostatHoldOptions, Required: true},
		}
	},
	Fixed: []fixedField{{Path: "device_id", Reason: fixedTargetReason}},
	DefaultTitle: func(payload map[string]any) string {
		change, ok := thermostatChangeFromPayload(payload)
		if !ok {
			return ""
		}
		return thermostatChangeTitle(change)
	},
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		payload := m.Payload
		for _, path := range []string{"heat_setpoint", "cool_setpoint"} {
			value, ok := fields[path]
			if !ok {
				continue
			}
			degrees, err := thermostatDegrees(value, path)
			if err != nil {
				return nil, nil, invalidEdit(path, fmt.Sprintf("Enter %s to %s degrees, in whole or half degrees.", degreesText(minThermostatDegrees), degreesText(maxThermostatDegrees)))
			}
			if degrees == nil {
				delete(payload, path)
				continue
			}
			payload[path] = *degrees
		}
		if _, ok := fields["hold"]; ok {
			hold, err := editChoice(fields, "hold", "Hold", thermostatHoldOptions)
			if err != nil {
				return nil, nil, err
			}
			payload["hold"] = hold
		}
		change, ok := thermostatChangeFromPayload(payload)
		switch {
		case !ok:
			return nil, nil, invalidEdit("", "This request does not hold a readable thermostat change.")
		case change.Heat == nil && change.Cool == nil:
			return nil, nil, invalidEdit("heat_setpoint", "Set at least one of heat and cool.")
		case change.Heat != nil && change.Cool != nil && *change.Heat >= *change.Cool:
			field := "heat_setpoint"
			if _, edited := fields[field]; !edited {
				field = "cool_setpoint"
			}
			return nil, nil, invalidEdit(field, "Heat must be below cool.")
		}
		return payload, m.Preview, nil
	},
}

func degreesText(degrees float64) string { return strconv.FormatFloat(degrees, 'g', -1, 64) }
