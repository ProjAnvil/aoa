package store

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/projanvil/aoa/pkg/aoa"
)

func TestManagementMethodsFailOnClosedDB(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0)
	s := newClosedStore(t)
	timer := Timer{ID: "t", SessionID: "s", Kind: aoa.TimerFollowUp, DueAt: now}

	if _, err := s.ListTimers(ctx, "s"); err == nil {
		t.Error("ListTimers must fail on a closed DB")
	}
	if _, err := s.GetTimer(ctx, "t"); err == nil {
		t.Error("GetTimer must fail on a closed DB")
	}
	mustErr(t, "CancelTimer", s.CancelTimer(ctx, "t"))
	mustErr(t, "UpdateTimer", s.UpdateTimer(ctx, timer))
}

func TestManagementMethodsFailOnIncompatibleSchema(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	mustExec(t, s, `DROP TABLE timers`)
	mustExec(t, s, `CREATE TABLE timers (
		id TEXT, session_id TEXT, kind TEXT, name TEXT, due_at INTEGER,
		interval_sec INTEGER, payload TEXT, status TEXT,
		created_at INTEGER, last_fired_at INTEGER)`)
	mustExec(t, s, `INSERT INTO timers (id, due_at) VALUES ('t', 1)`)

	if _, err := s.ListTimers(ctx, ""); err == nil {
		t.Error("ListTimers must fail when a column is NULL")
	}
	if _, err := s.GetTimer(ctx, "t"); err == nil {
		t.Error("GetTimer must fail when a column is NULL")
	}

	mustExec(t, s, `DROP TABLE timers`)
	if _, err := s.ListTimers(ctx, ""); err == nil {
		t.Error("ListTimers must fail without the timers table")
	}
	if _, err := s.GetTimer(ctx, "t"); err == nil {
		t.Error("GetTimer must fail without the timers table")
	}
	mustErr(t, "CancelTimer", s.CancelTimer(ctx, "t"))
	mustErr(t, "UpdateTimer", s.UpdateTimer(ctx, Timer{ID: "t", DueAt: time.Now()}))
}

func TestEnsureTimerColumnsErrors(t *testing.T) {
	s := newClosedStore(t)
	mustErr(t, "ensureTimerColumns", ensureTimerColumns(s.db))

	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE VIEW timers AS SELECT 1 AS id`); err != nil {
		t.Fatal(err)
	}
	mustErr(t, "ensureTimerColumns on view", ensureTimerColumns(db))
}

func TestFromDBPropagatesSchemaErrors(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := FromDB(db); err == nil {
		t.Fatal("FromDB must fail when the schema cannot be applied")
	}
}

func TestUpdateTimerRejectsLongName(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	timer := Timer{ID: "t", SessionID: "s", Kind: aoa.TimerFollowUp,
		DueAt: time.Now(), Name: strings.Repeat("x", 257)}
	if err := s.UpdateTimer(ctx, timer); err == nil {
		t.Fatal("UpdateTimer must reject a name over 256 bytes")
	}
}
