package testutil

import (
	"fmt"
	"io"
	"net"
	"testing"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
)

// StartPostgres boots a throwaway Postgres for the test binary and returns its DSN.
func StartPostgres(t *testing.T) string {
	t.Helper()
	port := freePort(t)
	cfg := embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.V18).
		Port(uint32(port)).
		DataPath(t.TempDir()).
		RuntimePath(t.TempDir()).
		Logger(io.Discard)
	db := embeddedpostgres.NewDatabase(cfg)
	if err := db.Start(); err != nil {
		t.Fatalf("start embedded postgres: %v", err)
	}
	t.Cleanup(func() { _ = db.Stop() })
	return fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/postgres?sslmode=disable", port)
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}
