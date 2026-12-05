package aoav1connect

import (
	"context"
	"net/http"
	"testing"

	"connectrpc.com/connect"

	"github.com/projanvil/aoa/internal/rpc/aoav1"
)

type stubService struct{}

func (stubService) Enqueue(context.Context,
	*connect.Request[aoav1.EnqueueRequest]) (*connect.Response[aoav1.EnqueueResponse], error) {
	return connect.NewResponse(&aoav1.EnqueueResponse{Inserted: true}), nil
}

func (stubService) Approve(context.Context,
	*connect.Request[aoav1.ApproveRequest]) (*connect.Response[aoav1.ApproveResponse], error) {
	return connect.NewResponse(&aoav1.ApproveResponse{Inserted: true}), nil
}

func TestGeneratedConnectSurface(t *testing.T) {
	if ControlName != "aoa.v1.Control" {
		t.Fatalf("ControlName = %q", ControlName)
	}
	if ControlEnqueueProcedure != "/aoa.v1.Control/Enqueue" ||
		ControlApproveProcedure != "/aoa.v1.Control/Approve" {
		t.Fatal("procedure constants mismatch")
	}
	path, handler := NewControlHandler(stubService{})
	if path != "/aoa.v1.Control/" || handler == nil {
		t.Fatalf("NewControlHandler = %q, %v", path, handler)
	}
	client := NewControlClient(http.DefaultClient, "http://127.0.0.1:1")
	if client == nil {
		t.Fatal("NewControlClient returned nil")
	}
	if _, err := client.Enqueue(context.Background(), connect.NewRequest(&aoav1.EnqueueRequest{})); err == nil {
		t.Fatal("Enqueue to closed endpoint succeeded")
	}
	if _, err := client.Approve(context.Background(), connect.NewRequest(&aoav1.ApproveRequest{})); err == nil {
		t.Fatal("Approve to closed endpoint succeeded")
	}
}
