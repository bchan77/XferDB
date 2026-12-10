package engine

import "testing"

// A partitioned table's post-data, as pg_dump 18 writes it (#320).
const attachDump = `--
-- Name: moves moves_pkey; Type: CONSTRAINT; Schema: inv; Owner: -
--

ALTER TABLE ONLY inv.moves
    ADD CONSTRAINT moves_pkey PRIMARY KEY (id, at);

--
-- Name: moves_p1 moves_p1_pkey; Type: CONSTRAINT; Schema: inv; Owner: -
--

ALTER TABLE ONLY inv.moves_p1
    ADD CONSTRAINT moves_p1_pkey PRIMARY KEY (id, at);

--
-- Name: Moves By Ref; Type: INDEX; Schema: My Inv; Owner: -
--

CREATE UNIQUE INDEX "Moves By Ref" ON ONLY "My Inv".moves USING btree (ref, at);

--
-- Name: moves_p1_ref_at_idx; Type: INDEX; Schema: My Inv; Owner: -
--

CREATE UNIQUE INDEX moves_p1_ref_at_idx ON "My Inv".moves_p1 USING btree (ref, at);

--
-- Name: moves_p1_pkey; Type: INDEX ATTACH; Schema: inv; Owner: -
--

ALTER INDEX inv.moves_pkey ATTACH PARTITION inv.moves_p1_pkey;

--
-- Name: moves_p1_ref_at_idx; Type: INDEX ATTACH; Schema: My Inv; Owner: -
--

ALTER INDEX "My Inv"."Moves By Ref" ATTACH PARTITION "My Inv".moves_p1_ref_at_idx;

--
-- Name: move_notes move_notes_move_id_move_at_fkey; Type: FK CONSTRAINT; Schema: inv; Owner: -
--

ALTER TABLE ONLY inv.move_notes
    ADD CONSTRAINT move_notes_move_id_move_at_fkey FOREIGN KEY (move_id, move_at) REFERENCES inv.moves(id, at);
`

func TestParsePgDumpBlocksKeepsIndexAttach(t *testing.T) {
	var types []string
	for _, b := range parsePgDumpBlocks([]byte(attachDump)) {
		types = append(types, b.Type)
	}
	want := []string{"CONSTRAINT", "CONSTRAINT", "INDEX", "INDEX", "INDEX ATTACH", "INDEX ATTACH", "FK CONSTRAINT"}
	if len(types) != len(want) {
		t.Fatalf("blocks %q, want %q", types, want)
	}
	for i := range want {
		if types[i] != want[i] {
			t.Fatalf("blocks %q, want %q", types, want)
		}
	}
}

func TestAttachParent(t *testing.T) {
	for sql, want := range map[string]string{
		"ALTER INDEX inv.moves_pkey ATTACH PARTITION inv.moves_p1_pkey;":             "inv.moves_pkey",
		`ALTER INDEX "My Inv"."Moves By Ref" ATTACH PARTITION "My Inv".p;`:           "My Inv.Moves By Ref",
		`ALTER INDEX "a""b".x ATTACH PARTITION "a""b".y;`:                            `a"b.x`,
		"ALTER TABLE ONLY inv.moves ADD CONSTRAINT moves_pkey PRIMARY KEY (id, at);": "",
		"ALTER INDEX moves_pkey ATTACH PARTITION moves_p1_pkey;":                     "",
	} {
		if got := attachParent(sql); got != want {
			t.Errorf("attachParent(%q) = %q, want %q", sql, got, want)
		}
	}
}

// An attach runs in the stage, or with the filter, of the block creating
// its parent index.
func TestAttachFollowsItsParent(t *testing.T) {
	blocks := parsePgDumpBlocks([]byte(attachDump))
	stage := map[string]SchemaStage{}
	pk := map[string]bool{}
	byStage := withAttachParents(blocks, func(b ddlBlock) bool { return stageOfBlock(b) == StageSnapshot })
	keys := withAttachParents(blocks, isPrimaryKey)
	for _, b := range blocks {
		if b.Type != "INDEX ATTACH" {
			continue
		}
		pk[b.Name] = keys(b)
		if byStage(b) {
			stage[b.Name] = StageSnapshot
		}
	}
	if !pk["moves_p1_pkey"] || stage["moves_p1_pkey"] != StageSnapshot {
		t.Errorf("the key's attach: with primary keys %v, at snapshot %v; want both", pk["moves_p1_pkey"], stage["moves_p1_pkey"] == StageSnapshot)
	}
	if pk["moves_p1_ref_at_idx"] || stage["moves_p1_ref_at_idx"] == StageSnapshot {
		t.Errorf("the unique index's attach runs with the keys or at snapshot; want at catch-up, with its index")
	}
	if withAttachParents(blocks, nil) != nil {
		t.Error("no filter should stay no filter")
	}
}
