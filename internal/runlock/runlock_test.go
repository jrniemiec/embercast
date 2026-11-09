package runlock

import (
	"bufio"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestMain lets the test binary hold a lock as a child process: with
// RUNLOCK_HOLD=<dir> it locks "read bsky" there, prints "locked" and sleeps.
func TestMain(m *testing.M) {
	if dir := os.Getenv("RUNLOCK_HOLD"); dir != "" {
		if _, err := Lock(dir, "read bsky"); err != nil {
			os.Exit(1)
		}
		os.Stdout.WriteString("locked\n")
		time.Sleep(time.Minute)
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestLock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "run") // created by Lock
	unlock, err := Lock(dir, "read bsky")
	if err != nil {
		t.Fatal(err)
	}

	// flock locks belong to an open file, so a second open in this process
	// conflicts too.
	_, err = Lock(dir, "read bsky")
	if !errors.Is(err, ErrLocked) || !strings.Contains(err.Error(), "pid "+strconv.Itoa(os.Getpid())) {
		t.Errorf("second Lock: err = %v, want ErrLocked with this PID", err)
	}

	// A different component is a different file, so it is free.
	unlock2, err := Lock(dir, "read wiki")
	if err != nil {
		t.Errorf("Lock on another component: %v", err)
	} else {
		unlock2()
	}

	// After unlock the component can be locked again — the restart case.
	unlock()
	unlock3, err := Lock(dir, "read bsky")
	if err != nil {
		t.Errorf("Lock after unlock: %v", err)
	} else {
		unlock3()
	}
}

// A space in the component name must not create a second path segment.
func TestLockFileName(t *testing.T) {
	dir := t.TempDir()
	unlock, err := Lock(dir, "work cluster")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "work%20cluster.lock" {
		t.Errorf("got %v, want one file named work%%20cluster.lock", entries)
	}
}

// The kernel releases the lock when the holding process dies, however it dies.
func TestLockFreedOnProcessDeath(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=TestMain")
	cmd.Env = append(os.Environ(), "RUNLOCK_HOLD="+dir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()

	// Wait until the child reports it holds the lock.
	if line, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || !strings.Contains(line, "locked") {
		t.Fatalf("child did not lock: %q, %v", line, err)
	}

	if _, err := Lock(dir, "read bsky"); !errors.Is(err, ErrLocked) {
		t.Fatalf("Lock while the child holds it: err = %v, want ErrLocked", err)
	}

	// SIGKILL: no deferred unlock runs, so only the kernel can free it.
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()

	deadline := time.Now().Add(2 * time.Second)
	for {
		unlock, err := Lock(dir, "read bsky")
		if err == nil {
			unlock()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("lock still held 2s after SIGKILL: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
