// Package rpc exposes the AOA inbox and approval path over ConnectRPC.
// Protocol code stays generated; this file only translates requests into
// canonical events and durable store calls.
package rpc

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"connectrpc.com/connect"

	"github.com/projanvil/aoa/internal/aoa"
	"github.com/projanvil/aoa/internal/ingress"
	"github.com/projanvil/aoa/internal/rpc/aoav1"
	"github.com/projanvil/aoa/internal/store"
	"github.com/projanvil/aoa/internal/telemetry"
)

// Config wires the ControlRPC service.
type Config struct {
	Sink    ingress.Sink
	Store   *store.Store
	Token   string
	Logger  *slog.Logger
	Metrics *telemetry.Metrics
}

// Service implements aoav1connect.ControlHandler.
type Service struct {
	cfg Config
}

// NewService applies defaults. A nil Sink falls back to StoreSink.
func NewService(cfg Config) *Service {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Metrics == nil {
		cfg.Metrics = &telemetry.Metrics{}
	}
	if cfg.Sink == nil && cfg.Store != nil {
		cfg.Sink = ingress.NewStoreSink(cfg.Store, cfg.Metrics, cfg.Logger)
	}
	return &Service{cfg: cfg}
}

// TokenInterceptor enforces a bearer token when AOA_RPC_TOKEN is set.
// An empty token leaves the endpoint open, matching AOA_SIGNATURE_KEY.
func TokenInterceptor(token string) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			if token != "" {
				auth := req.Header().Get("Authorization")
				want := "Bearer " + token
				if subtle.ConstantTimeCompare([]byte(auth), []byte(want)) != 1 {
					return nil, connect.NewError(connect.CodeUnauthenticated,
						errors.New("missing or invalid bearer token"))
				}
			}
			return next(ctx, req)
		}
	}
}

// TraceInterceptor copies traceparent into the AOA trace context.
func TraceInterceptor() connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			return next(telemetry.WithTrace(ctx, telemetry.TraceFromHeader(req.Header().Get("traceparent"))), req)
		}
	}
}

// Enqueue persists one canonical event. Approval decisions stay on Approve.
func (s *Service) Enqueue(ctx context.Context,
	req *connect.Request[aoav1.EnqueueRequest]) (*connect.Response[aoav1.EnqueueResponse], error) {
	m := req.Msg
	if m == nil || m.GetSourceId() == "" || m.GetKind() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("source_id and kind are required"))
	}
	kind := aoa.Kind(m.GetKind())
	switch kind {
	case aoa.KindUserMessage, aoa.KindWebhook, aoa.KindBackground, aoa.KindTimer:
	case aoa.KindApproval:
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("approval decisions must use Approve"))
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("unsupported kind %q", m.GetKind()))
	}
	if s.cfg.Sink == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("sink is required"))
	}
	traceID := telemetry.TraceFromContext(ctx)
	ev := ingress.CanonicalEvent{
		SourceID:  m.GetSourceId(),
		Kind:      kind,
		SessionID: m.GetSessionId(),
		Payload:   m.GetPayload(),
		TraceID:   traceID,
	}
	inserted, err := s.cfg.Sink.Accept(ctx, ev)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	s.cfg.Logger.Info("RPC event accepted", "source_id", ev.SourceID,
		"kind", ev.Kind, "inserted", inserted, "trace_id", traceID)
	return connect.NewResponse(&aoav1.EnqueueResponse{Inserted: inserted}), nil
}

// Approve resolves one approval and enqueues the resume atomically.
func (s *Service) Approve(ctx context.Context,
	req *connect.Request[aoav1.ApproveRequest]) (*connect.Response[aoav1.ApproveResponse], error) {
	m := req.Msg
	if m == nil || m.GetApprovalId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("approval_id is required"))
	}
	decision := strings.ToLower(strings.TrimSpace(m.GetDecision()))
	if decision != "approve" && decision != "reject" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("decision must be approve or reject"))
	}
	if s.cfg.Store == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("store is required"))
	}
	resume, err := json.Marshal([]any{map[string]any{"type": decision}})
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	inserted, err := s.cfg.Store.ResolveApprovalAndEnqueue(ctx, m.GetApprovalId(), decision, string(resume))
	if errors.Is(err, store.ErrApprovalNotFound) {
		return nil, connect.NewError(connect.CodeNotFound, err)
	}
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	if inserted {
		s.cfg.Metrics.EventsInbound.Add(1)
	} else {
		s.cfg.Metrics.EventsDuplicate.Add(1)
	}
	s.cfg.Logger.Info("RPC approval recorded", "approval_id", m.GetApprovalId(),
		"decision", decision, "inserted", inserted)
	return connect.NewResponse(&aoav1.ApproveResponse{Inserted: inserted}), nil
}
