package commands

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"gitea.homelab.local/nextdevops/XferDB/api"
	"gitea.homelab.local/nextdevops/XferDB/cdc/live"
	"gitea.homelab.local/nextdevops/XferDB/config"
	"gitea.homelab.local/nextdevops/XferDB/logring"
	"gitea.homelab.local/nextdevops/XferDB/registry"
	"gitea.homelab.local/nextdevops/XferDB/state"
	"gitea.homelab.local/nextdevops/XferDB/version"
	"github.com/spf13/cobra"
)

// ServerAddr is the base URL of the XferDB API server, set via --server flag.
var ServerAddr string

// ConfigPath is the path to the XferDB config file, set via --config flag or
// $XFERDB_CONFIG. When empty, the loader searches ./xferdb.{yaml,toml,json}
// and ~/.xferdb/config.{yaml,toml,json} in that order.
var ConfigPath string

// loadSettings loads the config file a command takes its defaults from. No
// file is fine (an empty loader); a file that exists but can't be loaded is an
// error, since going on without it would quietly drop its settings, such as
// defaults.tables, and copy every table (#260).
func loadSettings() (*config.Loader, error) {
	loader, err := config.Load(ConfigPath)
	if err != nil {
		return nil, fmt.Errorf("%w (xferdb config validate checks the file)", err)
	}
	return loader, nil
}

var RootCmd = &cobra.Command{
	Use:   "xferdb",
	Short: "Universal database transfer tool",
	Long: `XferDB migrates data between any supported databases.

Start the API server first:
  xferdb server

Then use projects and migrations:
  xferdb project create --name myproject --source sqlite:///src.db --target sqlite:///dst.db
  xferdb project use myproject
  xferdb migrate

Or define projects in xferdb.yaml and skip the create/use dance. See
'xferdb config init' to start a config file.`,
	Version:      version.Version,
	SilenceUsage: true,
	// main prints the error Execute returns; cobra printing it too showed
	// every error twice (#247).
	SilenceErrors: true,
}

func Execute() error {
	return RootCmd.Execute()
}

func init() {
	RootCmd.PersistentFlags().StringVar(&ServerAddr, "server", "http://localhost:8080",
		"XferDB API server address")
	RootCmd.PersistentFlags().StringVar(&ConfigPath, "config", "",
		"Path to xferdb.{yaml,yml,json} (default: $XFERDB_CONFIG, then ./xferdb.yaml, then ~/.xferdb/config.yaml)")

	RootCmd.AddCommand(serverCmd)
	RootCmd.AddCommand(projectCmd)
	RootCmd.AddCommand(migrateCmd)
	RootCmd.AddCommand(versionCmd)
	RootCmd.AddCommand(listCmd)
	RootCmd.AddCommand(supportBundleCmd)
	// configCmd adds itself (config.go).
}

var versionCmd = &cobra.Command{
	Use:   "version",
	Short: "Print XferDB version",
	Run: func(cmd *cobra.Command, args []string) {
		fmt.Printf("XferDB v%s\n", version.Version)
	},
}

var listCmd = &cobra.Command{
	Use:   "list",
	Short: "List supported database adapters",
	Run: func(cmd *cobra.Command, args []string) {
		// From the registry, so the list can't fall behind the adapters.
		fmt.Println("Supported adapters:")
		fmt.Printf("  %-10s %s\n", "TYPE", "USE")
		types := registry.SupportedAdapters()
		sort.Strings(types)
		for _, t := range types {
			uses := []string{"source"}
			if _, err := registry.NewTarget(t); err == nil {
				uses = append(uses, "target")
			}
			if registry.SupportsLive(t) {
				uses = append(uses, "live source (beta)")
			}
			fmt.Printf("  %-10s %s\n", t, strings.Join(uses, ", "))
		}
	},
}

var serverCmd = &cobra.Command{
	Use:   "server",
	Short: "Start the XferDB API server",
	RunE: func(cmd *cobra.Command, args []string) error {
		addr, _ := cmd.Flags().GetString("addr")
		logFile, _ := cmd.Flags().GetString("log-file")
		logLevel, _ := cmd.Flags().GetString("log-level")

		ring := logring.New(logRingLines)
		log := newLogger(logLevel, logFile, ring)
		// The engine and adapters log through slog's default logger.
		slog.SetDefault(log)

		dbPath := xferdbStatePath()
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
			return err
		}
		db, err := state.Open(dbPath)
		if err != nil {
			return err
		}
		defer db.Close()

		log.Info("server.init", "state", dbPath, "log_file", logFile, "log_level", logLevel)
		srv := api.NewServer(db, log)
		srv.SetLogRing(ring, logFile)
		// Live migrations keep their worker directories (spec, queue,
		// status) next to the state database.
		srv.EnableLive(filepath.Join(filepath.Dir(dbPath), "cdc"), live.ExecLauncher{})
		return srv.ListenAndServe(addr)
	},
}

func init() {
	serverCmd.Flags().String("addr", ":8080", "Address to listen on")
	serverCmd.Flags().String("log-file", "", "Path to JSON log file (in addition to stderr text output)")
	serverCmd.Flags().String("log-level", "info", "Log level: debug, info, warn, error")
}

// logRingLines is how many recent log lines the server keeps in memory for
// support bundles.
const logRingLines = 20000

// newLogger builds a slog.Logger that always writes text to stderr.
// When logFile is set, it additionally writes JSON to that file. With ring,
// every record at info or above (or the chosen level, if lower) is also kept
// there for support bundles.
func newLogger(level, logFile string, ring *logring.Ring) *slog.Logger {
	l := newBaseLogger(level, logFile)
	if ring == nil {
		return l
	}
	ringLevel := slog.LevelInfo
	if lvl := parseLevel(level); lvl < ringLevel {
		ringLevel = lvl
	}
	return slog.New(logring.NewHandler(l.Handler(), ring, ringLevel, logring.SkipOKRequests))
}

func parseLevel(level string) slog.Level {
	switch strings.ToLower(level) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	}
	return slog.LevelInfo
}

func newBaseLogger(level, logFile string) *slog.Logger {
	lvl := parseLevel(level)
	opts := &slog.HandlerOptions{Level: lvl}
	textHandler := slog.NewTextHandler(os.Stderr, opts)

	if logFile == "" {
		return slog.New(textHandler)
	}

	f, err := os.OpenFile(logFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		slog.New(textHandler).Warn("could not open log file, logging to stderr only",
			"path", logFile, "error", err)
		return slog.New(textHandler)
	}

	jsonHandler := slog.NewJSONHandler(f, opts)
	return slog.New(&multiHandler{handlers: []slog.Handler{textHandler, jsonHandler}})
}

// multiHandler fans out log records to multiple slog.Handler implementations.
type multiHandler struct {
	handlers []slog.Handler
}

func (m *multiHandler) Enabled(ctx context.Context, level slog.Level) bool {
	for _, h := range m.handlers {
		if h.Enabled(ctx, level) {
			return true
		}
	}
	return false
}

func (m *multiHandler) Handle(ctx context.Context, r slog.Record) error {
	for _, h := range m.handlers {
		if h.Enabled(ctx, r.Level) {
			_ = h.Handle(ctx, r.Clone())
		}
	}
	return nil
}

func (m *multiHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	handlers := make([]slog.Handler, len(m.handlers))
	for i, h := range m.handlers {
		handlers[i] = h.WithAttrs(attrs)
	}
	return &multiHandler{handlers: handlers}
}

func (m *multiHandler) WithGroup(name string) slog.Handler {
	handlers := make([]slog.Handler, len(m.handlers))
	for i, h := range m.handlers {
		handlers[i] = h.WithGroup(name)
	}
	return &multiHandler{handlers: handlers}
}

// xferdbStatePath returns the default state DB path (~/.xferdb/state.db).
func xferdbStatePath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".xferdb", "state.db")
}

// xferdbContextPath returns the path to the current project context file.
func xferdbContextPath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".xferdb", "current_project")
}
