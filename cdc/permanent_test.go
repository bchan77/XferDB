package cdc

import (
	"errors"
	"fmt"
	"testing"
)

func TestPermanent(t *testing.T) {
	base := errors.New("can't decode")
	perm := Permanent(base)
	wrapped := fmt.Errorf("table t: %w; leave it out", perm)
	if !IsPermanent(perm) || !IsPermanent(wrapped) {
		t.Fatal("a Permanent error, wrapped or not, should be permanent")
	}
	if !errors.Is(wrapped, base) || !errors.Is(wrapped, perm) {
		t.Fatal("errors.Is should still find the marked error")
	}
	if perm.Error() != base.Error() {
		t.Fatalf("Permanent changed the message: %q", perm.Error())
	}
	if IsPermanent(base) || IsPermanent(fmt.Errorf("x: %w", base)) || IsPermanent(nil) {
		t.Fatal("an unmarked error isn't permanent")
	}
	if Permanent(nil) != nil {
		t.Fatal("Permanent(nil) should be nil")
	}
}
