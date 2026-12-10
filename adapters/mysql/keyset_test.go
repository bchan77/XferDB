package mysql

import (
	"fmt"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

var _ adapters.KeysetSource = (*Source)(nil)

func TestPageableKey(t *testing.T) {
	for _, tc := range []struct {
		dataType, colType string
		ok, integer       bool
		unsigned          bool
	}{
		{"int", "int", true, true, false},
		{"bigint", "bigint(20) unsigned", true, true, true},
		{"tinyint", "tinyint(3) unsigned zerofill", true, true, true},
		{"varchar", "varchar(40)", true, false, false},
		{"char", "char(3)", true, false, false},
		{"decimal", "decimal(10,2)", false, false, false},
		{"datetime", "datetime(6)", false, false, false},
		{"varbinary", "varbinary(16)", false, false, false},
		{"binary", "binary(16)", false, false, false},
	} {
		c, ok := pageableKey("k", tc.dataType, tc.colType)
		if ok != tc.ok || c.integer != tc.integer || c.unsigned != tc.unsigned {
			t.Errorf("%s: pageable %v integer %v unsigned %v, want %v %v %v", tc.colType, ok, c.integer, c.unsigned, tc.ok, tc.integer, tc.unsigned)
		}
	}
}

func TestKeyCompare(t *testing.T) {
	one := []keyCol{{name: "id", integer: true, unsigned: true}}
	two := []keyCol{{name: "code"}, {name: "n", integer: true}}
	for _, tc := range []struct {
		cols  []keyCol
		op    string
		bound []string
		where string
		args  string
	}{
		{one, ">", []string{"18446744073709551615"}, "((`id` > ?))", "[18446744073709551615]"},
		{one, "<=", []string{"9007199254740993"}, "((`id` <= ?))", "[9007199254740993]"},
		{two, ">", []string{"b", "-7"}, "((`code` > ?) OR (`code` = ? AND `n` > ?))", "[b b -7]"},
		{two, "<=", []string{"b", "7"}, "((`code` < ?) OR (`code` = ? AND `n` <= ?))", "[b b 7]"},
	} {
		where, args, err := keyCompare(tc.cols, tc.op, tc.bound)
		if err != nil {
			t.Fatal(err)
		}
		if where != tc.where || fmt.Sprint(args) != tc.args {
			t.Errorf("keyCompare(%s %v) = %s %v, want %s %s", tc.op, tc.bound, where, args, tc.where, tc.args)
		}
	}
	if _, _, err := keyCompare(one, ">", []string{"-1"}); err == nil {
		t.Error("a negative key for an unsigned column should fail")
	}
}
