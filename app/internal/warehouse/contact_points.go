package warehouse

import "strings"

// ContactPhoneKey is the phone identity key of
// marts_contacts.contact_points.normalized_value, computed the way the view
// computes it (contact_phone_key_sql in postgres.py): digits only, with a
// country code. A bare ten-digit number is North American and gains a leading
// 1; a number written with an explicit "+" already names its country, so ten
// digits after a "+" stay as written. Everything from a post-dial marker on
// (the "," and ";" pauses, "#", "*", and ext/x/p/w before more digits) is
// dialled after the call connects and is not part of whose number it is.
// tests/fixtures/contact_phone_keys.json pins both implementations to one
// answer, which is what keeps message lookups and review previews agreeing
// with the view.
func ContactPhoneKey(value string) string {
	key, _ := ContactPhoneParts(value)
	return key
}

// ContactPhoneParts splits a phone value into its ContactPhoneKey and the
// post-dial text it dropped: value from the first post-dial marker on, exactly
// as written ("" when there is none). The Apple Contacts merge rule
// (contactmerge.DialKey) keeps that text so an extension stays a value of its
// own, while every lookup keys on the number alone.
func ContactPhoneParts(value string) (key, postDial string) {
	explicitCountry := false
	seenDigit := false
	// letterFree is true while the text since the last digit holds no ASCII
	// letter: a post-dial word only counts right after the number.
	letterFree := false
	var digits strings.Builder
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch {
		case c >= '0' && c <= '9':
			digits.WriteByte(c)
			seenDigit = true
			letterFree = true
			continue
		case !seenDigit:
			if c == '+' {
				explicitCountry = true
			}
			continue
		case c == ',' || c == ';' || c == '#' || c == '*':
			return phoneKeyFromDigits(digits.String(), explicitCountry), value[i:]
		case isASCIILetter(c):
			if letterFree && postDialWordAt(value[i:]) {
				return phoneKeyFromDigits(digits.String(), explicitCountry), value[i:]
			}
			letterFree = false
		}
	}
	return phoneKeyFromDigits(digits.String(), explicitCountry), ""
}

func phoneKeyFromDigits(digits string, explicitCountry bool) string {
	if !explicitCountry && len(digits) == 10 {
		return "1" + digits
	}
	return digits
}

func isASCIILetter(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// postDialWordAt reports whether rest starts with ext, ext., x, p or w
// (any case) followed, past any punctuation or space, by a digit.
func postDialWordAt(rest string) bool {
	lower := strings.ToLower(rest)
	for _, word := range []string{"ext.", "ext", "x", "p", "w"} {
		if !strings.HasPrefix(lower, word) {
			continue
		}
		for j := len(word); j < len(rest); j++ {
			c := rest[j]
			if c >= '0' && c <= '9' {
				return true
			}
			if isASCIILetter(c) {
				break
			}
		}
	}
	return false
}
