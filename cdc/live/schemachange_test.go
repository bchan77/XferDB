package live

import (
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/cdc"
	"gitea.homelab.local/nextdevops/XferDB/cdc/worker"
)

// A schema change apply still reports Blocked after Resume accepted it is
// not new: supervision must not pause the migration at it again (#294).
func TestUnacceptedBlock(t *testing.T) {
	dir := t.TempDir()
	blocked := func(seq uint64) *cdc.ApplyStatus {
		return &cdc.ApplyStatus{Blocked: &cdc.SchemaChange{Table: "t", Seq: seq}}
	}
	if unacceptedBlock(nil, dir) != nil || unacceptedBlock(&cdc.ApplyStatus{}, dir) != nil {
		t.Error("nothing blocked, but a change reported")
	}
	if sc := unacceptedBlock(blocked(7), dir); sc == nil || sc.Seq != 7 {
		t.Errorf("nothing accepted yet: got %v, want seq 7", sc)
	}
	if err := worker.AcceptSchemaChange(dir, 7); err != nil {
		t.Fatal(err)
	}
	if sc := unacceptedBlock(blocked(7), dir); sc != nil {
		t.Errorf("seq 7 accepted, but reported again: %v", sc)
	}
	if sc := unacceptedBlock(blocked(9), dir); sc == nil || sc.Seq != 9 {
		t.Errorf("a later change (seq 9): got %v", sc)
	}
}
