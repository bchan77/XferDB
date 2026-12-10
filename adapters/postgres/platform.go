package postgres

import (
	"strings"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// notPlatform is the SQL condition that the schema named by col isn't one
// of adapters.PostgresPlatformSchemas (#317), unless it is the connection's
// own.
func notPlatform(col string) string {
	quoted := make([]string, len(adapters.PostgresPlatformSchemas))
	for i, s := range adapters.PostgresPlatformSchemas {
		quoted[i] = "'" + s + "'"
	}
	return "(" + col + " = current_schema() OR " + col + " NOT IN (" + strings.Join(quoted, ", ") + "))"
}
