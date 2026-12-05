package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/projanvil/aoa/pkg/aoa"
)

func TestListCancelAndUpdateTimers(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	now := time.Unix(1_700_000_000, 0).UTC()

	first := Timer{
		ID: "t1", SessionID: "s1", Kind: aoa.TimerPeriodic, Name: "daily digest",
		DueAt: now, IntervalSec: 3600, Payload: "check queue", CreatedAt: now,
	}
	second := Timer{ID: "t2", SessionID: "s2", Kind: aoa.TimerFollowUp, DueAt: now, Payload: "once"}
	for _, timer := range []Timer{first, second} {
		if err := s.AddTimer(ctx, timer); err != nil {
			t.Fatal(err)
		}
	}

	all, err := s.ListTimers(ctx, "")
	if err != nil || len(all) != 2 {
		t.Fatalf("ListTimers(all) = %v, %v; want 2", all, err)
	}
	one, err := s.ListTimers(ctx, "s1")
	if err != nil || len(one) != 1 || one[0].ID != "t1" {
		t.Fatalf("ListTimers(s1) = %v, %v; want only t1", one, err)
	}
	if one[0].Name != "daily digest" || one[0].Status != "pending" {
		t.Fatalf("management fields not loaded: %+v", one[0])
	}
	if !one[0].CreatedAt.Equal(now) || !one[0].LastFiredAt.IsZero() {
		t.Fatalf("timestamps not loaded: %+v", one[0])
	}

	got, err := s.GetTimer(ctx, "t1")
	if err != nil || got.ID != "t1" {
		t.Fatalf("GetTimer = %+v, %v", got, err)
	}
	if _, err := s.GetTimer(ctx, "missing"); !errors.Is(err, ErrTimerNotFound) {
		t.Fatalf("GetTimer(missing) error = %v", err)
	}

	updated := got
	updated.Name = "hourly digest"
	updated.DueAt = now.Add(2 * time.Hour)
	updated.IntervalSec = 7200
	updated.Payload = "check latency"
	updated.Status = "fired"
	if err := s.UpdateTimer(ctx, updated); err != nil {
		t.Fatal(err)
	}
	got, err = s.GetTimer(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "hourly digest" || got.Payload != "check latency" ||
		got.IntervalSec != 7200 || !got.DueAt.Equal(updated.DueAt) {
		t.Fatalf("UpdateTimer did not apply: %+v", got)
	}
	if got.Status != "pending" || !got.CreatedAt.Equal(now) {
		t.Fatalf("UpdateTimer changed preserved fields: %+v", got)
	}

	if err := s.CancelTimer(ctx, "t1"); err != nil {
		t.Fatal(err)
	}
	if err := s.CancelTimer(ctx, "t1"); err != nil {
		t.Fatalf("repeat cancel must be a no-op: %v", err)
	}
	if err := s.CancelTimer(ctx, "missing"); !errors.Is(err, ErrTimerNotFound) {
		t.Fatalf("CancelTimer(missing) error = %v", err)
	}
	due, err := s.DueTimers(ctx, now.Add(3*time.Hour), 10)
	if err != nil || len(due) != 1 || due[0].ID != "t2" {
		t.Fatalf("DueTimers after cancel = %v, %v; want only t2", due, err)
	}
	all, err = s.ListTimers(ctx, "s1")
	if err != nil || len(all) != 1 || all[0].Status != "cancelled" {
		t.Fatalf("cancelled timer not listed: %v, %v", all, err)
	}

	invalid := got
	invalid.Payload = "x"
	invalid.DueAt = time.Time{}
	if err := s.UpdateTimer(ctx, invalid); err == nil {
		t.Fatal("UpdateTimer must reject an empty due time")
	}
	invalid = got
	invalid.ID = "missing"
	if err := s.UpdateTimer(ctx, invalid); !errors.Is(err, ErrTimerNotFound) {
		t.Fatalf("UpdateTimer(missing) error = %v", err)
	}
	if err := s.UpdateTimer(ctx, Timer{}); err == nil {
		t.Fatal("UpdateTimer must reject an empty id")
	}
}

func TestMarkTimerFiredSetsLastFiredAt(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	now := time.Now()
	timer := Timer{ID: "t", SessionID: "s", Kind: aoa.TimerFollowUp, DueAt: now}
	if err := s.AddTimer(ctx, timer); err != nil {
		t.Fatal(err)
	}
	due, err := s.DueTimers(ctx, now, 1)
	if err != nil || len(due) != 1 {
		t.Fatalf("DueTimers = %v, %v", due, err)
	}
	if err := s.MarkTimerFired(ctx, due[0]); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetTimer(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "fired" || got.LastFiredAt.IsZero() {
		t.Fatalf("fired timer state = %+v", got)
	}
}

func TestTimerColumnsMigrate(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy.db")
	legacy, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.db.Exec(`DROP TABLE timers`); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.db.Exec(`
CREATE TABLE timers (
    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, kind TEXT NOT NULL,
    due_at INTEGER NOT NULL, interval_sec INTEGER NOT NULL DEFAULT 0,
    payload TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'pending')`); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.db.Exec(`
INSERT INTO timers (id, session_id, kind, due_at, payload, status)
VALUES ('old', 's', 'follow-up', 1, 'legacy', 'pending')`); err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	got, err := s.GetTimer(ctx, "old")
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "" || !got.CreatedAt.IsZero() || !got.LastFiredAt.IsZero() {
		t.Fatalf("legacy defaults = %+v", got)
	}
	got.Name = "migrated"
	if err := s.UpdateTimer(ctx, got); err != nil {
		t.Fatal(err)
	}
}
