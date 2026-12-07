package oracle

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Mining from the root container (#196).
//
// Inside a pluggable database, LogMiner finds the redo itself and refuses
// ADD_LOGFILE; that is how 21c and later mine per PDB. On 19c (and earlier)
// a PDB can't run LogMiner: it runs in CDB$ROOT, as a common user, which
// adds the redo logs itself and sees every container's changes, so the
// stream keeps its own by SRC_CON_NAME. A non-CDB database mines the same
// way from the source's own connection. The copy and the stream's row
// read-backs (AS OF SCN) still go through the source connection.
//
// ConnectionConfig.MiningDSN names the root connection. Without one, a
// non-CDB database adds logs on the source connection, and a PDB mines per
// PDB as before.

// miningPlan is where and how a stream mines.
type miningPlan struct {
	// root is the connection to CDB$ROOT, nil to mine on the source's.
	root *Source
	// addLogs: the session picks the redo logs (ADD_LOGFILE) rather than
	// LogMiner finding them.
	addLogs bool
	// container is the PDB whose changes are kept (SRC_CON_NAME), "" for
	// all of them (a non-CDB database).
	container string
}

// containerInfo is what V$DATABASE and the session say about where a
// connection is.
type containerInfo struct {
	cdb  bool   // the database is a CDB
	name string // the session's container: a PDB's name, CDB$ROOT, or the database's name on a non-CDB
	dbid string
}

func readContainer(ctx context.Context, db *sql.DB) (containerInfo, error) {
	var cdb, name, dbid string
	err := db.QueryRowContext(ctx, `SELECT cdb, SYS_CONTEXT('USERENV', 'CON_NAME'), TO_CHAR(dbid) FROM v$database`).Scan(&cdb, &name, &dbid)
	if err != nil {
		return containerInfo{}, fmt.Errorf("oracle container (needs SELECT on V_$DATABASE): %w", err)
	}
	return containerInfo{cdb: cdb == "YES", name: name, dbid: dbid}, nil
}

// miningConfig is the root connection's config: MiningDSN, with the host
// and port the source's when it leaves them out.
func miningConfig(src adapters.ConnectionConfig) adapters.ConnectionConfig {
	src = withDSN(src)
	cfg := withDSN(adapters.ConnectionConfig{Type: "oracle", DSN: src.MiningDSN})
	if cfg.Host == "" {
		cfg.Host = src.Host
	}
	if cfg.Port == 0 {
		cfg.Port = src.Port
	}
	if cfg.SSLMode == "" {
		cfg.SSLMode = src.SSLMode
	}
	cfg.Schema = "" // the common user reads no tables
	return cfg
}

// planMining works out where src's stream mines, connecting to the root
// container when the config has a MiningDSN. Close the plan's root when
// done.
func planMining(ctx context.Context, src *Source) (miningPlan, error) {
	here, err := readContainer(ctx, src.db)
	if err != nil {
		return miningPlan{}, err
	}
	if src.config.MiningDSN == "" {
		// A non-CDB database mines from its own connection, adding logs;
		// a PDB mines per PDB.
		return miningPlan{addLogs: !here.cdb}, nil
	}
	if !here.cdb {
		return miningPlan{}, fmt.Errorf("mining_dsn is for a container database (CDB), and this one isn't: leave it out, the source connection mines itself")
	}
	if here.name == "CDB$ROOT" {
		return miningPlan{}, fmt.Errorf("the source connection is to CDB$ROOT: connect it to the pluggable database that holds the tables, and mining_dsn to the root")
	}
	root := &Source{}
	if err := root.Connect(ctx, miningConfig(src.config)); err != nil {
		return miningPlan{}, fmt.Errorf("mining connection: %w", err)
	}
	there, err := readContainer(ctx, root.db)
	if err != nil {
		root.Close()
		return miningPlan{}, fmt.Errorf("mining connection: %w", err)
	}
	switch {
	case there.name != "CDB$ROOT":
		root.Close()
		return miningPlan{}, fmt.Errorf("the mining connection is to %s, not the root container CDB$ROOT: connect it to the CDB's own service (e.g. ORCLCDB or FREE) as a common user (C##...)", there.name)
	case there.dbid != here.dbid:
		root.Close()
		return miningPlan{}, fmt.Errorf("the mining connection is to another database (DBID %s, the source's is %s)", there.dbid, here.dbid)
	}
	return miningPlan{root: root, addLogs: true, container: here.name}, nil
}

// close closes the root connection, if any.
func (p miningPlan) close() {
	if p.root != nil {
		p.root.Close()
	}
}

// session opens the connection LogMiner runs on: the root's, or src's.
func (p miningPlan) session(ctx context.Context, src *Source) (*sql.Conn, error) {
	if p.root != nil {
		conn, err := p.root.session(ctx)
		if err != nil {
			return nil, fmt.Errorf("mining connection: %w", err)
		}
		return conn, nil
	}
	return src.session(ctx)
}

// errRedoGone is the redo a window starts in having been deleted.
type errRedoGone struct{ scn, oldest uint64 }

func (e errRedoGone) Error() string {
	if e.oldest == 0 {
		return fmt.Sprintf("no redo log left on the source holds SCN %d", e.scn)
	}
	return fmt.Sprintf("the redo from SCN %d is gone: the oldest log left starts at SCN %d", e.scn, e.oldest)
}

// redoLogs returns the redo log files that hold SCNs from..to, oldest
// first: archived logs, and online logs not archived yet (an online log is
// reused once archived, so its archived copy is the one to read).
func redoLogs(ctx context.Context, conn *sql.Conn, from, to uint64) ([]string, error) {
	rows, err := conn.QueryContext(ctx, `
SELECT name, TO_CHAR(first_change#) FROM (
  SELECT MIN(name) name, thread#, sequence#, MIN(first_change#) first_change#
  FROM v$archived_log
  WHERE status = 'A' AND deleted = 'NO' AND name IS NOT NULL
    AND first_change# <= :1 AND next_change# > :2
  GROUP BY thread#, sequence#
  UNION ALL
  SELECT MIN(f.member), l.thread#, l.sequence#, MIN(l.first_change#)
  FROM v$log l JOIN v$logfile f ON f.group# = l.group#
  WHERE l.status IN ('CURRENT', 'ACTIVE', 'INACTIVE')
    AND NVL(f.status, 'OK') NOT IN ('INVALID', 'DELETED')
    AND l.first_change# <= :3 AND l.next_change# > :4
    AND NOT EXISTS (SELECT 1 FROM v$archived_log a
                    WHERE a.thread# = l.thread# AND a.sequence# = l.sequence#
                      AND a.status = 'A' AND a.deleted = 'NO' AND a.name IS NOT NULL)
  GROUP BY l.thread#, l.sequence#
) ORDER BY first_change#, thread#, sequence#`, int64(to), int64(from), int64(to), int64(from))
	if err != nil {
		return nil, fmt.Errorf("redo logs (needs SELECT on V_$LOG, V_$LOGFILE and V_$ARCHIVED_LOG): %w", err)
	}
	defer rows.Close()
	var names []string
	oldest := uint64(0)
	for rows.Next() {
		var name, first string
		if err := rows.Scan(&name, &first); err != nil {
			return nil, err
		}
		n, _ := strconv.ParseUint(first, 10, 64)
		if len(names) == 0 {
			oldest = n
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(names) == 0 || oldest > from {
		return nil, errRedoGone{scn: from, oldest: oldest}
	}
	return names, nil
}

// startMining starts LogMiner on conn over SCNs from..to: with the logs that
// hold them added first when plan.addLogs, else letting LogMiner find them.
// End it with DBMS_LOGMNR.END_LOGMNR.
func startMining(ctx context.Context, conn *sql.Conn, addLogs bool, from, to uint64) error {
	if addLogs {
		logs, err := redoLogs(ctx, conn, from, to)
		if err != nil {
			return err
		}
		for i, name := range logs {
			opt := "DBMS_LOGMNR.ADDFILE"
			if i == 0 {
				opt = "DBMS_LOGMNR.NEW"
			}
			if _, err := conn.ExecContext(ctx, `BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :1, OPTIONS => `+opt+`); END;`, name); err != nil {
				return fmt.Errorf("add redo log %s: %w", name, err)
			}
		}
	}
	if _, err := conn.ExecContext(ctx, `BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => :1, ENDSCN => :2, OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG); END;`,
		int64(from), int64(to)); err != nil {
		return fmt.Errorf("start LogMiner at SCN %d: %w", from, err)
	}
	return nil
}

// logSwitched is an error from mining a log that was switched, archived or
// reused while its window was set up: the next try picks the logs again.
func logSwitched(err error) bool {
	for _, code := range []int{308, 310, 312, 313, 314, 334, 368, 1284, 1291} {
		if isOracleError(err, code) {
			return true
		}
	}
	return false
}

// rootPrivilegesFix is what a DBA runs for the common user of a mining
// connection.
func rootPrivilegesFix(user string) string {
	if user == "" {
		user = "C##XFERDB"
	}
	return fmt.Sprintf("as SYSDBA in CDB$ROOT: CREATE USER %[1]s IDENTIFIED BY <password> CONTAINER=ALL; "+
		"GRANT CREATE SESSION, SET CONTAINER, LOGMINING, SELECT ANY TRANSACTION, SELECT ANY DICTIONARY TO %[1]s CONTAINER=ALL; "+
		"GRANT EXECUTE ON DBMS_LOGMNR TO %[1]s CONTAINER=ALL;", user)
}

// miningUser is the mining connection's login, for messages.
func miningUser(src adapters.ConnectionConfig) string {
	return strings.ToUpper(miningConfig(src).Username)
}
