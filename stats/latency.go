package stats

import (
	"context"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/registry"
)

// NewLatencyProbe creates a LatencyProbe function that pings the source and target
// databases using the provided connection configs. Each probe creates temporary
// connections to avoid holding open connections during the migration.
func NewLatencyProbe(source, target adapters.ConnectionConfig) LatencyProbe {
	return func(ctx context.Context) (sourceMs, targetMs *float64) {
		// Use a short timeout for latency probes
		probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		// Probe source
		if src, err := registry.NewSource(source.Type); err == nil {
			start := time.Now()
			if err := src.Connect(probeCtx, source); err == nil {
				ms := float64(time.Since(start).Microseconds()) / 1000
				sourceMs = &ms
				src.Close()
			}
		}

		// Probe target
		if tgt, err := registry.NewTarget(target.Type); err == nil {
			start := time.Now()
			if err := tgt.Connect(probeCtx, target); err == nil {
				ms := float64(time.Since(start).Microseconds()) / 1000
				targetMs = &ms
				tgt.Close()
			}
		}

		return
	}
}
