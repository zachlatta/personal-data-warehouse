package mutations

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestDelegationTiersMatchTheSpecifiedClasses(t *testing.T) {
	t.Parallel()
	cases := map[string]DelegationTier{
		"onepassword.get_credential":     DelegationForbidden,
		"pdw.mutation_policy":            DelegationForbidden,
		"lock.unlock":                    DelegationForbidden,
		"door_lock.open":                 DelegationForbidden,
		"doorlock.open":                  DelegationForbidden,
		"garage.open":                    DelegationForbidden,
		"garage_door.open":               DelegationForbidden,
		"payment.send":                   DelegationForbidden,
		"payments.send":                  DelegationForbidden,
		"bank.transfer":                  DelegationForbidden,
		"money.move":                     DelegationForbidden,
		"gmail.send_email":               DelegationExplicitOptIn,
		"slack.send_message":             DelegationExplicitOptIn,
		"apple_messages.send_message":    DelegationExplicitOptIn,
		"android_messages.send_message":  DelegationExplicitOptIn,
		"google_drive.add_permission":    DelegationExplicitOptIn,
		"google_drive.update_permission": DelegationExplicitOptIn,
		"google_drive.remove_permission": DelegationExplicitOptIn,
		"gmail.delete_filter":            DelegationExplicitOptIn,
		"gmail.delete_label":             DelegationExplicitOptIn,
		"calendar.delete_event":          DelegationExplicitOptIn,
		"screen_timelapse.purge_moment":  DelegationExplicitOptIn,
		"some_future.unclassified_thing": DelegationExplicitOptIn,
		"gmail.archive_threads":          DelegationStandard,
		"gmail.unarchive_threads":        DelegationStandard,
		"gmail.modify_thread_labels":     DelegationStandard,
		"gmail.create_label":             DelegationStandard,
		"gmail.update_label":             DelegationStandard,
		"gmail.create_filter":            DelegationStandard,
		"gmail.replace_filter":           DelegationStandard,
		"slack.mark_conversation_read":   DelegationStandard,
		"apple_messages.mark_read":       DelegationStandard,
		"google_people.contacts":         DelegationStandard,
		"contacts.batch_mutation":        DelegationStandard,
		"calendar.create_event":          DelegationStandard,
		"calendar.update_event":          DelegationStandard,
		"apple_notes.create_note":        DelegationStandard,
		"apple_notes.update_note":        DelegationStandard,
		"apple_contacts.create_contact":  DelegationStandard,
		"apple_contacts.update_contact":  DelegationStandard,
		"apple_contacts.merge_contacts":  DelegationStandard,
		"google_drive.upload_file":       DelegationStandard,
		"google_drive.create_folder":     DelegationStandard,
		"resideo.set_thermostat":         DelegationStandard,
		"printer.print_document":         DelegationStandard,
	}
	for op, want := range cases {
		if got := DelegationTierFor(op); got != want {
			t.Errorf("DelegationTierFor(%q) = %s, want %s", op, got, want)
		}
	}
}

// operationConstants parses this package's non-test sources for every
// string constant named *Operation, so a type added in any file is held to
// the tier map.
func operationConstants(t *testing.T) map[string]string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	fset := token.NewFileSet()
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		file, err := parser.ParseFile(fset, path, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				value := spec.(*ast.ValueSpec)
				for i, name := range value.Names {
					if !strings.HasSuffix(name.Name, "Operation") || i >= len(value.Values) {
						continue
					}
					lit, ok := value.Values[i].(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						continue
					}
					op, err := strconv.Unquote(lit.Value)
					if err != nil || !strings.Contains(op, ".") {
						continue
					}
					out[name.Name] = op
				}
			}
		}
	}
	return out
}

func TestEveryKnownOperationHasAnExplicitDelegationTier(t *testing.T) {
	t.Parallel()
	constants := operationConstants(t)
	if len(constants) < 30 {
		t.Fatalf("found only %d operation constants; the parser missed some", len(constants))
	}
	for name, op := range constants {
		if _, ok := delegationTiers[op]; !ok {
			t.Errorf("%s (%s) has no explicit delegation tier in delegationTiers", name, op)
		}
	}
	for _, entry := range MutationHelp().Mutations {
		if _, ok := delegationTiers[entry.Type]; !ok {
			t.Errorf("MutationHelp type %s has no explicit delegation tier", entry.Type)
		}
	}
	known := map[string]bool{}
	for _, op := range constants {
		known[op] = true
	}
	for op := range delegationTiers {
		if !known[op] {
			t.Errorf("delegationTiers names %s, which no *Operation constant declares", op)
		}
	}
}
