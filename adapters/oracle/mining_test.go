package oracle

import (
	"errors"
	"strings"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

func TestMiningConfig(t *testing.T) {
	src := adapters.ConnectionConfig{Type: "oracle", DSN: "oracle://app:pw@db.example:1600/ORCLPDB1?schema=HR",
		MiningDSN: "oracle://c%23%23miner:m%40pw@/ORCLCDB"}
	got := miningConfig(src)
	if got.Host != "db.example" || got.Port != 1600 || got.Database != "ORCLCDB" ||
		got.Username != "c##miner" || got.Password != "m@pw" || got.Schema != "" || got.MiningDSN != "" {
		t.Errorf("host and port from the source, the rest from mining_dsn: %+v", got)
	}
	src.MiningDSN = "oracle://c%23%23miner:x@root.example:1521/CDB1"
	if got := miningConfig(src); got.Host != "root.example" || got.Port != 1521 {
		t.Errorf("mining_dsn's own host and port: %+v", got)
	}
	if u := miningUser(src); u != "C##MINER" {
		t.Errorf("miningUser = %q", u)
	}
}

func TestContentsQueryContainer(t *testing.T) {
	info := &liveInfo{name: "items", otable: "ITEMS", key: []column{{name: "id", oracleName: "ID", dataType: "NUMBER"}}}
	cs := &ChangeSource{src: &Source{owner: "SHOP"}, tables: map[string]*liveInfo{"ITEMS": info}}
	q, _ := cs.contentsQuery(100)
	if strings.Contains(q, "SRC_CON_NAME") {
		t.Errorf("per-PDB mining filters by container:\n%s", q)
	}
	cs.mining = miningPlan{addLogs: true, container: "PDB'1"}
	q, _ = cs.contentsQuery(100)
	// Every row, COMMIT and ROLLBACK included: transaction ids repeat
	// across containers.
	if !strings.Contains(q, "WHERE SCN <= 100 AND SRC_CON_NAME = 'PDB''1' AND ((") {
		t.Errorf("root mining keeps the PDB's rows only:\n%s", q)
	}
}

func TestLogSwitched(t *testing.T) {
	for _, msg := range []string{"ORA-00310: archived log contains sequence 12; sequence 14 required", "ORA-01291: missing log file", "ORA-00368: checksum error in redo log block"} {
		if !logSwitched(errors.New(msg)) {
			t.Errorf("%s: not retried", msg)
		}
	}
	if logSwitched(errors.New("ORA-01031: insufficient privileges")) || logSwitched(nil) {
		t.Error("other errors are retried")
	}
	e := errRedoGone{scn: 5, oldest: 9}
	if !strings.Contains(e.Error(), "SCN 5") || !strings.Contains(e.Error(), "SCN 9") {
		t.Error(e.Error())
	}
}
