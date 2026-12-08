package units

import "testing"

func TestBytesAndIEC(t *testing.T) {
	for _, tc := range []struct {
		n          int64
		bytes, iec string
	}{
		{-5, "-5 B", "-5 B"},
		{0, "0 B", "0 B"},
		{1023, "1023 B", "1023 B"},
		{1024, "1.0 KB", "1.0 KiB"},
		{1536, "1.5 KB", "1.5 KiB"},
		{1<<20 - 1, "1024.0 KB", "1024.0 KiB"}, // as the old switch-based copies printed it
		{1 << 20, "1.0 MB", "1.0 MiB"},
		{5 << 30, "5.0 GB", "5.0 GiB"},
		{3 << 40, "3.0 TB", "3.0 TiB"},
		{2 << 50, "2.0 PB", "2.0 PiB"},
		{1 << 62, "4.0 EB", "4.0 EiB"},
	} {
		if got := Bytes(tc.n); got != tc.bytes {
			t.Errorf("Bytes(%d) = %q, want %q", tc.n, got, tc.bytes)
		}
		if got := IEC(tc.n); got != tc.iec {
			t.Errorf("IEC(%d) = %q, want %q", tc.n, got, tc.iec)
		}
	}
}
