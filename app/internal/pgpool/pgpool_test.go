package pgpool

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func appRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

// TestNoDirectPGXOpenOutsidePGPool enforces that every non-test Postgres pool
// in app/ is opened through pgpool.Open so none can omit MaxOpenConns,
// ConnMaxIdleTime, or application_name.
func TestNoDirectPGXOpenOutsidePGPool(t *testing.T) {
	root := appRoot(t)
	var offenders []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if strings.HasPrefix(rel, filepath.Join("internal", "pgpool")+string(filepath.Separator)) {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.Contains(string(data), `sql.Open("pgx"`) {
			offenders = append(offenders, rel)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk app/: %v", err)
	}
	if len(offenders) > 0 {
		t.Fatalf("found %d non-test file(s) calling sql.Open(\"pgx\" directly instead of pgpool.Open:\n  %s",
			len(offenders), strings.Join(offenders, "\n  "))
	}
}

// TestAppPoolBudget ensures the sum of MaxOpenConns across all server pools
// stays within AppPoolBudget so the app cannot starve Postgres max_connections.
func TestAppPoolBudget(t *testing.T) {
	seen := make(map[string]bool, len(AllSpecs))
	totalServer := 0
	for _, spec := range AllSpecs {
		if spec.Name == "" {
			t.Fatalf("pool spec has empty name: %+v", spec)
		}
		if seen[spec.Name] {
			t.Fatalf("duplicate pool spec name %q", spec.Name)
		}
		seen[spec.Name] = true
		if spec.MaxOpen <= 0 {
			t.Fatalf("pool %q has non-positive MaxOpen=%d", spec.Name, spec.MaxOpen)
		}
		if spec.MaxIdle < 0 || spec.MaxIdle > spec.MaxOpen {
			t.Fatalf("pool %q has invalid MaxIdle=%d for MaxOpen=%d", spec.Name, spec.MaxIdle, spec.MaxOpen)
		}
		if spec.Server {
			totalServer += spec.MaxOpen
		}
	}
	if totalServer > AppPoolBudget {
		t.Fatalf("server pool MaxOpenConns sum = %d, exceeds AppPoolBudget = %d", totalServer, AppPoolBudget)
	}
}

func TestOpenSetsPoolLimitsAndApplicationName(t *testing.T) {
	db, err := Open("postgres://user@127.0.0.1:1/postgres", PoolQuery)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if got := db.Stats().MaxOpenConnections; got != PoolQuery.MaxOpen {
		t.Fatalf("MaxOpenConnections = %d, want %d", got, PoolQuery.MaxOpen)
	}
	if got := ApplicationName(PoolQuery.Name); got != "pdw-app/query" {
		t.Fatalf("ApplicationName = %q, want %q", got, "pdw-app/query")
	}
}
