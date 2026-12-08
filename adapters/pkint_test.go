package adapters

import "testing"

func TestPKInt64(t *testing.T) {
	for _, tc := range []struct {
		in   interface{}
		want int64
	}{
		{int64(-7), -7}, {int32(7), 7}, {int(7), 7}, {int16(7), 7}, {int8(7), 7},
		{uint64(7), 7}, {uint32(7), 7}, {uint16(7), 7}, {uint8(7), 7},
		{float64(42), 42}, {[]byte("123"), 123}, {"456", 456},
		{"abc", 0}, {nil, 0}, {true, 0}, {3.9, 3},
	} {
		if got := PKInt64(tc.in); got != tc.want {
			t.Errorf("PKInt64(%#v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
