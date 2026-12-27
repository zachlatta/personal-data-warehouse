package mutations

import (
	"os"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/browsertest"
)

func TestMain(m *testing.M) {
	code := m.Run()
	browsertest.Shutdown()
	os.Exit(code)
}
