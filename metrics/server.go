package metrics

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Mount adds /metrics and /debug/level to mux; web mounts them on its own
// server.
func Mount(mux *http.ServeMux) {
	// OpenMetrics when Prometheus asks for it; promhttp serves only the
	// older Prometheus text unless told.
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{EnableOpenMetrics: true}))
	mux.HandleFunc("GET /debug/level", getLevel)
	mux.HandleFunc("PUT /debug/level", putLevel)
}

// Serve serves Mount's handlers on addr until ctx is done. It returns once
// it listens, or with the listen error; a server failing later is logged.
func Serve(ctx context.Context, addr string) error {
	mux := http.NewServeMux()
	Mount(mux)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	hs := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := hs.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			elog.Error(elog.MsgMetricsFailed, elog.Err, err.Error())
		}
	}()
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		hs.Shutdown(sctx)
	}()
	elog.Info(elog.MsgMetricsServing, "addr", ln.Addr().String())
	return nil
}

// getLevel writes the current log level.
func getLevel(w http.ResponseWriter, _ *http.Request) {
	fmt.Fprintln(w, elog.LevelName(elog.CurrentLevel()))
}

// putLevel sets the log level from the body: trace|debug|info|warn|error.
func putLevel(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, 64))
	lvl, ok := elog.ParseLevel(strings.TrimSpace(string(body)))
	if !ok {
		http.Error(w, "want trace|debug|info|warn|error", http.StatusBadRequest)
		return
	}
	elog.SetLevel(lvl)
	elog.Info(elog.MsgLevelChanged, elog.LevelKey, elog.LevelName(lvl), elog.Reason, "debug/level")
	fmt.Fprintln(w, elog.LevelName(lvl))
}
