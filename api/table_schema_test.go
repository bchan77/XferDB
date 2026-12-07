package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"
)

// The table page's schema (#106): a table the project reshapes is read on
// the target under its new name, renamed columns pair up with the source's,
// and the analysis compares the target with the source as reshaped, so the
// intended changes aren't reported as differences.
func TestTableSchemaFollowsReshaping(t *testing.T) {
	srv, id := newSQLiteProject(t)
	var p map[string]any
	get(t, srv.URL+"/api/v1/projects/"+id, &p)
	p["transfer_config"] = map[string]any{
		"exclude_columns": map[string]any{"items": []string{"active"}},
		"rename_tables":   map[string]any{"items": "goods"},
		"rename_columns":  map[string]any{"items": map[string]string{"name": "label"}},
	}
	b, _ := json.Marshal(p)
	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/api/v1/projects/"+id, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("update: %s", resp.Status)
	}
	startMigration(t, srv, id, map[string]any{"validation": "off"})

	var got struct {
		Target *struct {
			Name    string `json:"name"`
			Columns []struct {
				Name string `json:"name"`
			} `json:"columns"`
		} `json:"target"`
		Analysis *struct {
			Status string
			Issues []any
		} `json:"analysis"`
	}
	get(t, srv.URL+"/api/v1/projects/"+id+"/tables/items", &got)
	if got.Target == nil || got.Target.Name != "goods" {
		t.Fatalf("target %+v, want the table goods", got.Target)
	}
	var cols []string
	for _, c := range got.Target.Columns {
		cols = append(cols, c.Name)
	}
	if len(cols) != 2 || cols[0] != "id" || cols[1] != "name" {
		t.Errorf("target columns %v, want [id name] (label reported as name)", cols)
	}
	if got.Analysis == nil || got.Analysis.Status != "compatible" || len(got.Analysis.Issues) != 0 {
		t.Errorf("analysis %+v, want compatible with no issues", got.Analysis)
	}
}
