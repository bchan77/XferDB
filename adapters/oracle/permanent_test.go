package oracle

import (
	"fmt"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/cdc"
)

// LogMiner's decode failures can't be got past by restarting capture (#228).
func TestDecodeErrorsArePermanent(t *testing.T) {
	for _, err := range []error{
		unsupportedError("T", "Object or Data type Unsupported"),
		fmt.Errorf("%s: %w; the stream fell behind across a schema change (ALTER TABLE) and must start over", "T", errUndecodable),
	} {
		if !cdc.IsPermanent(err) {
			t.Errorf("%v: not permanent", err)
		}
	}
}
