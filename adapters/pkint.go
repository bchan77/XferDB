package adapters

import "strconv"

// PKInt64 converts a primary key value, as a driver scanned it, to int64 for
// segment ranges and checkpoints: the integer types, unsigned ones included,
// a float64 (Oracle's NUMBER), and a decimal string or []byte. Anything else,
// or a string that isn't an integer, is 0. Shared by the SQL sources (#276).
func PKInt64(v interface{}) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int32:
		return int64(x)
	case int:
		return int64(x)
	case int16:
		return int64(x)
	case int8:
		return int64(x)
	case uint64:
		return int64(x)
	case uint32:
		return int64(x)
	case uint16:
		return int64(x)
	case uint8:
		return int64(x)
	case float64:
		return int64(x)
	case []byte:
		n, _ := strconv.ParseInt(string(x), 10, 64)
		return n
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	}
	return 0
}
