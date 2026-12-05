package rpc

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/projanvil/aoa/internal/aoa"
	"github.com/projanvil/aoa/internal/ingress"
	"github.com/projanvil/aoa/internal/rpc/aoav1"
	"github.com/projanvil/aoa/internal/rpc/aoav1/aoav1connect"
	"github.com/projanvil/aoa/internal/store"
	"github.com/projanvil/aoa/internal/telemetry"
)

func testStoreRPC(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

type sinkFunc func(context.Context, ingress.CanonicalEvent) (bool, error)

func (f sinkFunc) Accept(ctx context.Context, ev ingress.CanonicalEvent) (bool, error) {
	return f(ctx, ev)
}

func testClient(t *testing.T, svc *Service, token string) aoav1connect.ControlClient {
	t.Helper()
	path, handler := aoav1connect.NewControlHandler(svc,
		connect.WithInterceptors(TokenInterceptor(token), TraceInterceptor()))
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return aoav1connect.NewControlClient(server.Client(), server.URL)
}

func codeOf(t *testing.T, err error) connect.Code {
	t.Helper()
	var connectErr *connect.Error
	if !errors.As(err, &connectErr) {
		t.Fatalf("error %v is not connect.Error", err)
	}
	return connectErr.Code()
}

func TestEnqueuePersistsEvent(t *testing.T) {
	st := testStoreRPC(t)
	metrics := &telemetry.Metrics{}
	svc := NewService(Config{Store: st, Metrics: metrics, Logger: slog.Default()})
	client := testClient(t, svc, "")
	req := connect.NewRequest(&aoav1.EnqueueRequest{
		SourceId: "rpc-1", Kind: string(aoa.KindUserMessage),
		SessionId: "s1", Payload: "hello",
	})
	resp, err := client.Enqueue(context.Background(), req)
	if err != nil || !resp.Msg.Inserted {
		t.Fatalf("Enqueue = %+v, %v", resp, err)
	}
	resp2, err := client.Enqueue(context.Background(), req)
	if err != nil || resp2.Msg.Inserted {
		t.Fatalf("duplicate Enqueue = %+v, %v", resp2, err)
	}
	events, err := st.Claim(context.Background(), time.Now(), time.Minute, 10)
	if err != nil || len(events) != 1 || events[0].SourceID != "rpc-1" {
		t.Fatalf("Claim = %+v, %v", events, err)
	}
}

func TestEnqueueValidation(t *testing.T) {
	st := testStoreRPC(t)
	svc := NewService(Config{Store: st})
	client := testClient(t, svc, "")
	cases := []*aoav1.EnqueueRequest{
		{Kind: string(aoa.KindUserMessage)},
		{SourceId: "x"},
		{SourceId: "x", Kind: string(aoa.KindApproval)},
		{SourceId: "x", Kind: "unknown"},
	}
	for _, m := range cases {
		_, err := client.Enqueue(context.Background(), connect.NewRequest(m))
		if codeOf(t, err) != connect.CodeInvalidArgument {
			t.Fatalf("Enqueue(%+v) code = %v", m, codeOf(t, err))
		}
	}
	_, err := client.Enqueue(context.Background(), connect.NewRequest(&aoav1.EnqueueRequest{
		SourceId: "x", Kind: string(aoa.KindWebhook),
	}))
	if err != nil {
		t.Fatalf("Enqueue webhook: %v", err)
	}
}

func TestEnqueueSinkFailure(t *testing.T) {
	svc := NewService(Config{Sink: sinkFunc(func(context.Context, ingress.CanonicalEvent) (bool, error) {
		return false, errors.New("sink down")
	}), Logger: slog.Default()})
	_, err := svc.Enqueue(context.Background(), connect.NewRequest(&aoav1.EnqueueRequest{
		SourceId: "x", Kind: string(aoa.KindWebhook),
	}))
	if codeOf(t, err) != connect.CodeInternal {
		t.Fatalf("Enqueue code = %v", codeOf(t, err))
	}
	missing := NewService(Config{Logger: slog.Default()})
	_, err = missing.Enqueue(context.Background(), connect.NewRequest(&aoav1.EnqueueRequest{
		SourceId: "x", Kind: string(aoa.KindWebhook),
	}))
	if codeOf(t, err) != connect.CodeFailedPrecondition {
		t.Fatalf("missing sink code = %v", codeOf(t, err))
	}
}

func TestTokenInterceptor(t *testing.T) {
	st := testStoreRPC(t)
	svc := NewService(Config{Store: st})
	client := testClient(t, svc, "secret")
	_, err := client.Enqueue(context.Background(), connect.NewRequest(&aoav1.EnqueueRequest{
		SourceId: "x", Kind: string(aoa.KindWebhook),
	}))
	if codeOf(t, err) != connect.CodeUnauthenticated {
		t.Fatalf("missing token code = %v", codeOf(t, err))
	}
	req := connect.NewRequest(&aoav1.EnqueueRequest{SourceId: "x", Kind: string(aoa.KindWebhook)})
	req.Header().Set("Authorization", "Bearer secret")
	if _, err := client.Enqueue(context.Background(), req); err != nil {
		t.Fatalf("with token: %v", err)
	}
}

func TestApprove(t *testing.T) {
	st := testStoreRPC(t)
	if err := st.UpsertApproval(context.Background(), store.Approval{
		ID: "apr-1", SessionID: "s1", InterruptID: "i1", Request: "rollback?",
	}); err != nil {
		t.Fatal(err)
	}
	svc := NewService(Config{Store: st, Metrics: &telemetry.Metrics{}, Logger: slog.Default()})
	client := testClient(t, svc, "")
	resp, err := client.Approve(context.Background(), connect.NewRequest(&aoav1.ApproveRequest{
		ApprovalId: "apr-1", Decision: " APPROVE ",
	}))
	if err != nil || !resp.Msg.Inserted {
		t.Fatalf("Approve = %+v, %v", resp, err)
	}
	events, err := st.Claim(context.Background(), time.Now(), time.Minute, 10)
	if err != nil || len(events) != 1 || events[0].Kind != aoa.KindApproval {
		t.Fatalf("Claim = %+v, %v", events, err)
	}
	resp2, err := client.Approve(context.Background(), connect.NewRequest(&aoav1.ApproveRequest{
		ApprovalId: "apr-1", Decision: "approve",
	}))
	if err != nil || resp2.Msg.Inserted {
		t.Fatalf("duplicate Approve = %+v, %v", resp2, err)
	}
}

func TestApproveValidation(t *testing.T) {
	st := testStoreRPC(t)
	svc := NewService(Config{Store: st})
	client := testClient(t, svc, "")
	cases := []*aoav1.ApproveRequest{
		{Decision: "approve"},
		{ApprovalId: "a", Decision: "maybe"},
	}
	for _, m := range cases {
		_, err := client.Approve(context.Background(), connect.NewRequest(m))
		if codeOf(t, err) != connect.CodeInvalidArgument {
			t.Fatalf("Approve(%+v) code = %v", m, codeOf(t, err))
		}
	}
	_, err := client.Approve(context.Background(), connect.NewRequest(&aoav1.ApproveRequest{
		ApprovalId: "missing", Decision: "approve",
	}))
	if codeOf(t, err) != connect.CodeNotFound {
		t.Fatalf("missing approval code = %v", codeOf(t, err))
	}
	missing := NewService(Config{Logger: slog.Default()})
	_, err = missing.Approve(context.Background(), connect.NewRequest(&aoav1.ApproveRequest{
		ApprovalId: "a", Decision: "approve",
	}))
	if codeOf(t, err) != connect.CodeFailedPrecondition {
		t.Fatalf("missing store code = %v", codeOf(t, err))
	}
}
