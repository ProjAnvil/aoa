package aoav1

import "testing"

func TestGeneratedMessages(t *testing.T) {
	in := &EnqueueRequest{SourceId: "s", Kind: "k", SessionId: "sess", Payload: "p"}
	if in.GetSourceId() != "s" || in.GetKind() != "k" || in.GetSessionId() != "sess" ||
		in.GetPayload() != "p" {
		t.Fatalf("EnqueueRequest getters mismatch: %+v", in)
	}
	if in.ProtoReflect().Descriptor().FullName() != "aoa.v1.EnqueueRequest" {
		t.Fatal("EnqueueRequest descriptor mismatch")
	}
	in.Reset()
	if in.GetSourceId() != "" {
		t.Fatal("Reset did not clear EnqueueRequest")
	}
	if got := (&EnqueueResponse{Inserted: true}).GetInserted(); !got {
		t.Fatal("EnqueueResponse getter mismatch")
	}
	if got := (&EnqueueResponse{Inserted: true}).String(); got == "" {
		t.Fatal("EnqueueResponse String is empty")
	}

	ap := &ApproveRequest{ApprovalId: "a", Decision: "approve"}
	if ap.GetApprovalId() != "a" || ap.GetDecision() != "approve" {
		t.Fatalf("ApproveRequest getters mismatch: %+v", ap)
	}
	if ap.ProtoReflect().Descriptor().FullName() != "aoa.v1.ApproveRequest" {
		t.Fatal("ApproveRequest descriptor mismatch")
	}
	ap.Reset()
	if ap.GetApprovalId() != "" {
		t.Fatal("Reset did not clear ApproveRequest")
	}
	if got := (&ApproveResponse{Inserted: true}).GetInserted(); !got {
		t.Fatal("ApproveResponse getter mismatch")
	}
	if got := (&ApproveResponse{Inserted: true}).String(); got == "" {
		t.Fatal("ApproveResponse String is empty")
	}
}
