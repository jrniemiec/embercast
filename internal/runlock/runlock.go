// Package runlock keeps two copies of a singleton embercast process from
// running at once. Two Bluesky readers would publish every post twice; two
// clusterers would each hold half the state and both write to bsky.clusters.
// SPEC section 8 lists the singletons: read *, cluster, wikiwatch, match, web.
//
// The lock is a flock on one file per component. The kernel frees it when the
// process ends in any way (exit, panic, kill -9), so a lock is never left
// behind by a crash — which matters here, because these processes are meant
// to be killed and restarted. It needs a local disk: on NFS or a synced
// folder flock may do nothing.
//
// Trimmed from keel's tasklock, which locks per task; embercast locks per
// component, so the lock name is the subcommand ("read bsky").
package runlock

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// ErrLocked is returned by Lock when another process holds the component's
// lock. Callers should report it and exit without starting work.
var ErrLocked = errors.New("already running in another embercast process")

// Lock takes the lock for component in dir, without waiting; dir and the file
// are created if missing. component is the subcommand, e.g. "read bsky"; it is
// escaped, so a space is fine. It writes this process's PID into the file, for
// the message another process shows. unlock releases it; so does the
// process's exit, crash or kill. The file is never deleted: a process could
// then lock a file that's gone while another locks a new one.
func Lock(dir, component string) (unlock func(), err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("lock %s: %w", component, err)
	}
	// Go opens files close-on-exec, so child processes don't inherit the lock.
	f, err := os.OpenFile(filepath.Join(dir, url.PathEscape(component)+".lock"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("lock %s: %w", component, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		pid := holder(f)
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %s (pid %s)", ErrLocked, component, pid)
		}
		return nil, fmt.Errorf("lock %s: %w", component, err)
	}
	// The PID only after locking, so a process that didn't get the lock
	// can't overwrite it. A damaged file only spoils the message.
	if err := f.Truncate(0); err == nil {
		f.WriteAt([]byte(strconv.Itoa(os.Getpid())), 0)
	}
	return func() { f.Close() }, nil
}

// holder returns the PID in the lock file, or "unknown".
func holder(f *os.File) string {
	b := make([]byte, 20)
	n, _ := f.ReadAt(b, 0)
	if pid := strings.TrimSpace(string(b[:n])); pid != "" {
		return pid
	}
	return "unknown"
}
