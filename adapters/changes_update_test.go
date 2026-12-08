package adapters

import (
	"reflect"
	"testing"
)

// An update leaves out key columns it would set to their current value
// (#306), but keeps a key that changes, and keeps everything when only
// key columns are left.
func TestChangedColumns(t *testing.T) {
	for _, c := range []struct {
		u    RowUpdate
		want []string
	}{
		{RowUpdate{Key: map[string]interface{}{"id": int64(5)}, Set: map[string]interface{}{"id": int64(5), "v": "y", "a": 1}}, []string{"a", "v"}},
		{RowUpdate{Key: map[string]interface{}{"id": int64(5)}, Set: map[string]interface{}{"id": int64(6), "v": "y"}}, []string{"id", "v"}},
		{RowUpdate{Key: map[string]interface{}{"id": int64(5)}, Set: map[string]interface{}{"id": int64(5)}}, []string{"id"}},
		{RowUpdate{Key: map[string]interface{}{"t": "a", "id": int64(1)}, Set: map[string]interface{}{"t": "a", "id": int64(1), "v": nil}}, []string{"v"}},
	} {
		if got := changedColumns(c.u); !reflect.DeepEqual(got, c.want) {
			t.Errorf("changedColumns(%v) = %v, want %v", c.u, got, c.want)
		}
	}
}
