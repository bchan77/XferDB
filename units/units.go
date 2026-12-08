// Package units formats sizes for logs, messages and the CLI (#276). It
// replaces copies of the same formatter that each adapter, the CLI and the
// live manager kept.
package units

import "fmt"

// Bytes formats n in multiples of 1024 with short names: "512 B", "1.5 KB",
// "2.0 MB", up to "EB". Adapters' log lines and messages use it.
func Bytes(n int64) string { return format(n, "B") }

// IEC formats n like Bytes with IEC names: "1.5 KiB", "2.0 MiB". The CLI and
// the live migration status use it.
func IEC(n int64) string { return format(n, "iB") }

func format(n int64, suffix string) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %c%s", float64(n)/float64(div), "KMGTPE"[exp], suffix)
}
