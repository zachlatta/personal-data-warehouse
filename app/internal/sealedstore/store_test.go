package sealedstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

const label = "pdw/test-connections/v1"

func TestOnlyTheSecretAndTheRowThatSealedItOpenAPayload(t *testing.T) {
	sealed, err := newBoxes(label, "old-secret").seal("skills", []byte("upstream-secret"))
	if err != nil || strings.Contains(sealed, "upstream-secret") {
		t.Fatalf("seal = %q, %v", sealed, err)
	}
	for _, c := range []struct {
		name, id       string
		boxes          boxes
		opens, current bool
	}{
		{"same secret", "skills", newBoxes(label, "old-secret"), true, true},
		{"rotated, old secret still accepted", "skills", newBoxes(label, "new-secret", "old-secret"), true, false},
		{"old secret dropped", "skills", newBoxes(label, "new-secret"), false, false},
		{"another connection's row", "tasks", newBoxes(label, "old-secret"), false, false},
		{"another kind of connection", "skills", newBoxes("pdw/other/v1", "old-secret"), false, false},
	} {
		raw, current, err := c.boxes.open(c.id, sealed)
		if (err == nil) != c.opens || current != c.current || c.opens && string(raw) != "upstream-secret" {
			t.Errorf("%s: open = %q, current=%v, %v", c.name, raw, current, err)
		}
	}
	if _, _, err := newBoxes(label, "old-secret").open("skills", "AAAA"); err == nil {
		t.Error("a truncated payload opened")
	}
}

type row struct {
	Name, Setting, Status string
	Deleted               bool
	Version               int64
	UpdatedAt             time.Time
}

func (r *row) SetName(name string)            { r.Name = name }
func (r *row) Configuration() any             { return []any{r.Setting, r.Deleted} }
func (r *row) Removed() bool                  { return r.Deleted }
func (r *row) Revision() (*int64, *time.Time) { return &r.Version, &r.UpdatedAt }
func (r *row) Plain() []any                   { return []any{r.Status} }

func TestOnlyAConfigurationChangeBumpsTheVersion(t *testing.T) {
	ctx := context.Background()
	m := &Memory[row, *row]{}
	step := func(name string, version int64, fn func(*row) error) {
		t.Helper()
		if err := m.Update(ctx, "skills", fn); err != nil {
			t.Fatal(err)
		}
		rows, err := m.List(ctx)
		if err != nil || len(rows) != 1 || rows[0].Name != "skills" || rows[0].Version != version || rows[0].UpdatedAt.IsZero() {
			t.Fatalf("%s: %+v, %v; want version %d", name, rows, err, version)
		}
	}
	step("created", 1, func(*row) error { return nil })
	step("status only", 1, func(r *row) error { r.Status = "connected"; return nil })
	step("setting", 2, func(r *row) error { r.Setting = "x"; return nil })
	step("nothing", 2, func(*row) error { return nil })
	if err := m.Update(ctx, "skills", func(r *row) error { r.Setting = "lost"; return errors.New("no") }); err == nil {
		t.Fatal("a failed change reported success")
	}
	step("after a failed change", 2, func(r *row) error {
		if r.Setting != "x" {
			t.Errorf("setting = %q, want x", r.Setting)
		}
		return nil
	})
	if err := m.Update(ctx, "skills", func(r *row) error { r.Deleted = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if rows, err := m.List(ctx); err != nil || len(rows) != 0 {
		t.Fatalf("a removed connection is listed: %+v, %v", rows, err)
	}
}
