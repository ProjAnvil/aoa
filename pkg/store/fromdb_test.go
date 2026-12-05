package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/projanvil/aoa/pkg/aoa"
)

func TestFromDBSharesHostConnection(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "shared.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	if _, err := db.Exec(`CREATE TABLE host_notes (id TEXT PRIMARY KEY, body TEXT)`); err != nil {
		t.Fatal(err)
	}
	st, err := FromDB(db)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.AddTimer(ctx, Timer{
		ID: "t", SessionID: "s", Kind: aoa.TimerFollowUp,
		DueAt: time.Now(), Payload: "check",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO host_notes (id, body) VALUES ('n', 'kept')`); err != nil {
		t.Fatal(err)
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	var body string
	if err := db.QueryRowContext(ctx, `SELECT body FROM host_notes WHERE id='n'`).Scan(&body); err != nil {
		t.Fatalf("host connection closed by Store.Close: %v", err)
	}
	if body != "kept" {
		t.Fatalf("host row = %q", body)
	}
	got, err := st.GetTimer(ctx, "t")
	if err != nil {
		t.Fatalf("Store unusable after Close on shared DB: %v", err)
	}
	if got.ID != "t" {
		t.Fatalf("timer = %+v", got)
	}
}

func TestFromDBRejectsNilConnection(t *testing.T) {
	if _, err := FromDB(nil); err == nil {
		t.Fatal("FromDB(nil) must fail")
	}
}
