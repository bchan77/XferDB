package adapters

import (
	"context"
	"regexp"
	"sort"
	"strings"
)

// Standalone sequences (#301). A PostgreSQL column can default to
// nextval() on a sequence it doesn't own (not serial, not identity): the
// default is kept as written on a PostgreSQL-family target, so the target
// needs the sequence too, made before the table, and, once the rows are
// copied, set to the source's value, or the target's next insert reuses a
// number the source already handed out.

// SequenceDef is a sequence a column default uses, as the source has it.
type SequenceDef struct {
	// Name as the source names tables: bare in its own schema, else
	// "schema.name".
	Name             string
	Type             string // smallint, integer or bigint
	Start, Increment int64
	Min, Max, Cache  int64
	Cycle            bool
	// Last is the last value handed out; nil when none has been yet, or
	// the source login can't read it.
	Last *int64
}

// SequenceDescriber is implemented by sources that can describe the
// sequences named in their column defaults.
type SequenceDescriber interface {
	// DescribeSequences returns the sequences refs name (as the defaults
	// write them, e.g. audit.change_log_seq), skipping ones that don't
	// exist.
	DescribeSequences(ctx context.Context, refs []string) ([]SequenceDef, error)
}

// SequenceCreator is implemented by targets that can create sequences.
type SequenceCreator interface {
	// CreateSequences creates each sequence the target doesn't have yet.
	CreateSequences(ctx context.Context, defs []SequenceDef) error
}

var nextvalRe = regexp.MustCompile(`(?i)\bnextval\(\s*'((?:[^']|'')+)'(?:::regclass)?\s*\)`)

// DefaultSequences returns the sequences the PostgreSQL defaults of
// tables' columns call nextval() on, each once, sorted.
func DefaultSequences(tables []TableSchema) []string {
	seen := map[string]bool{}
	for _, t := range tables {
		for _, c := range t.Columns {
			if c.DefaultValue == nil || c.DefaultDialect != DialectPostgres || c.Identity {
				continue
			}
			for _, m := range nextvalRe.FindAllStringSubmatch(*c.DefaultValue, -1) {
				seen[strings.ReplaceAll(m[1], "''", "'")] = true
			}
		}
	}
	out := make([]string, 0, len(seen))
	for s := range seen {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}
