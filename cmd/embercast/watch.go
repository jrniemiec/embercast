package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/internal/watch"
)

const watchUsage = `usage: embercast watch [flags]

Follows every log in the -logs directories (one per chain: prod's and the
shadow's log_dir) and shows a macOS notification when something needs a
look, until Ctrl-C. A notification names the process and its env ("work
cluster (shadow)"):
  - any ERROR line
  - "source resumed" at WARN: a reader lost part of its stream
  - "llm budget reached": no titles until midnight UTC
  - "embedding budget reached": embed pauses, match uses words only, until
    midnight UTC
  - "cluster title failed"
  - %d or more "source reconnecting" within %s: a source may be stalled
  - a worker that wrote stats lines and then nothing for %s: crashed, hung,
    or the Mac slept (a pause of the watcher itself is not counted)
The same alert is not repeated within %s (watch.repeat_after). Logs start
at their current end: old lines raise nothing. Each alert is also printed
and logged as "alert sent". One copy runs at a time.

flags (defaults from the config):
`

// rotated matches lumberjack's backup names (work-cluster-2026-11-16T10-00-00.000.jsonl).
var rotated = regexp.MustCompile(`-\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}`)

// runWatch runs embercast watch.
func runWatch(args []string, cfg config.Config) error {
	wc := cfg.Watch.Config()
	registerWatchMetrics()
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	notify := fs.Bool("notify", cfg.Watch.Notify, "show macOS notifications; false only prints (watch.notify)")
	logs := fs.String("logs", "", "comma-separated directories whose *.jsonl logs are followed, e.g. ~/.embercast/logs,~/.embercast/logs/nomic")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, watchUsage, wc.ReconnectBurst, wc.RepeatAfter, wc.SilentAfter, wc.RepeatAfter)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := required("watch", fs, "logs"); err != nil {
		return err
	}
	if err := begin(); err != nil {
		return err
	}
	dirs := strings.Split(*logs, ",")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	own := filepath.Join(cfg.Paths.LogDir, "watch.jsonl")
	w := watch.New(wc)
	files := map[string]*tailed{}
	poll := cfg.Watch.Poll.D()
	first, last := true, time.Now()
	for ctx.Err() == nil {
		now := time.Now()
		if now.Sub(last) > poll+30*time.Second {
			w.Resync(now) // the watcher was paused: the Mac slept
		}
		last = now
		var paths []string
		for _, d := range dirs {
			ps, _ := filepath.Glob(filepath.Join(d, "*.jsonl"))
			paths = append(paths, ps...)
		}
		for _, p := range paths {
			if p == own || rotated.MatchString(filepath.Base(p)) {
				continue
			}
			t := files[p]
			if t == nil {
				t = &tailed{}
				if first { // start at the end: old lines raise nothing
					if st, err := os.Stat(p); err == nil {
						t.off = st.Size()
					}
				}
				files[p] = t
			}
			for _, l := range t.read(p) {
				for _, a := range w.Line(p, l, now) { // the path: both chains have a work-cluster.jsonl
					send(a, *notify)
				}
			}
		}
		for _, a := range w.Check(now) {
			send(a, *notify)
		}
		first = false
		select {
		case <-ctx.Done():
		case <-time.After(poll):
		}
	}
	return nil
}

// tailed is how far one log file has been read.
type tailed struct {
	off  int64
	rest []byte // a last line not yet ended by a newline
}

// read returns the complete lines added to path since the last read. A file
// that shrank was rotated or truncated, and is read from the start.
func (t *tailed) read(path string) [][]byte {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil
	}
	if st.Size() < t.off {
		t.off, t.rest = 0, nil
	}
	if st.Size() == t.off {
		return nil
	}
	b, err := io.ReadAll(io.NewSectionReader(f, t.off, st.Size()-t.off))
	if err != nil {
		return nil
	}
	t.off += int64(len(b))
	b = append(t.rest, b...)
	lines := bytes.Split(b, []byte("\n"))
	t.rest = append([]byte(nil), lines[len(lines)-1]...)
	return lines[:len(lines)-1]
}

// send prints, logs and, with notify, shows a.
func send(a watch.Alert, notify bool) {
	fmt.Printf("%s  %s: %s\n", time.Now().Format("15:04:05"), a.Title, a.Text)
	elog.Info(elog.MsgAlertSent, elog.Component+"_alerted", a.Title, "text", a.Text)
	watchAlerts.Inc()
	if !notify {
		return
	}
	script := fmt.Sprintf("display notification %s with title %s", quote(a.Text), quote("embercast: "+a.Title))
	if a.Sound {
		script += ` sound name "Basso"`
	}
	if err := exec.Command("osascript", "-e", script).Run(); err != nil {
		elog.Warn(elog.MsgAlertSent, elog.Reason, "osascript failed", elog.Err, err.Error())
	}
}

// quote makes s an AppleScript string literal.
func quote(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
}
