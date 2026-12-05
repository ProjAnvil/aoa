package runtime

import (
	"context"
	"errors"
	"testing"

	"github.com/projanvil/aoa/pkg/aoa"
	"github.com/projanvil/aoa/pkg/store"
)

func TestDispatcherDeliversToHostSink(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.EnqueueOutbox(ctx, "s1", aoa.OutboxMessage, "host message"); err != nil {
		t.Fatal(err)
	}

	var got []store.OutboxMessage
	d := NewDispatcher(DispatcherConfig{
		Store: st,
		Deliver: func(_ context.Context, msg store.OutboxMessage) error {
			got = append(got, msg)
			return nil
		},
	})
	n, err := d.Tick(ctx)
	if err != nil || n != 1 {
		t.Fatalf("Tick = %d, %v; want 1, nil", n, err)
	}
	if len(got) != 1 || got[0].Payload != "host message" || got[0].SessionID != "s1" {
		t.Fatalf("host sink got %v", got)
	}
	pending, err := st.PendingOutbox(ctx, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending outbox = %v, %v", pending, err)
	}
}

func TestDispatcherHostSinkFailureKeepsMessagePending(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.EnqueueOutbox(ctx, "s1", aoa.OutboxApproval, "approval card"); err != nil {
		t.Fatal(err)
	}

	d := NewDispatcher(DispatcherConfig{
		Store: st,
		Deliver: func(_ context.Context, _ store.OutboxMessage) error {
			return errors.New("sink offline")
		},
	})
	n, err := d.Tick(ctx)
	if err != nil || n != 0 {
		t.Fatalf("Tick = %d, %v; want 0, nil", n, err)
	}
	pending, err := st.PendingOutbox(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].Attempts != 1 {
		t.Fatalf("pending outbox after failure = %v, %v", pending, err)
	}
}
