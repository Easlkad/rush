// Package settletest runs the real settle inside a test, as its own
// process built from ../settle: rush meets it only over HTTP, as it will in
// the showcase. It stores in a schema of the test's database and keeps its
// books in the ledger cluster it is given, the one rush's inventory uses,
// and it knows rush as a platform delivering to the test's receiver.
//
// RUSH_SETTLE_DIR overrides where settle's source is.
package settletest

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/rush/internal/testdb"
)

// Settle is a running settle.
type Settle struct {
	// URL is its API, Key rush's platform key.
	URL, Key string

	t    testing.TB
	bin  string
	args []string
	env  []string
	log  string

	mu   sync.Mutex
	cmd  *exec.Cmd
	done chan struct{}
}

type Options struct {
	// Ledger is the cluster's nodes and the token they require.
	Ledger map[raft.ID]string
	Token  string
	// Receiver is the URL rush's webhook receiver takes deliveries under.
	Receiver string
	// Flags are more of settle's flags.
	Flags []string
}

var build struct {
	once sync.Once
	bin  string
	err  error
}

// binary builds settle once for the test process.
func binary(t testing.TB) string {
	build.once.Do(func() {
		dir := os.Getenv("RUSH_SETTLE_DIR")
		if dir == "" {
			wd, err := os.Getwd()
			if err != nil {
				build.err = err
				return
			}
			for ; ; wd = filepath.Dir(wd) {
				if b, err := os.ReadFile(filepath.Join(wd, "go.mod")); err == nil && slices.Equal(strings.Fields(string(b))[:2], []string{"module", "github.com/Easlkad/rush"}) {
					break
				}
				if filepath.Dir(wd) == wd {
					build.err = fmt.Errorf("settletest: rush's go.mod not found")
					return
				}
			}
			dir = filepath.Join(filepath.Dir(wd), "settle")
		}
		out, err := os.MkdirTemp("", "rush-settletest-")
		if err != nil {
			build.err = err
			return
		}
		build.bin = filepath.Join(out, "settle")
		if runtime.GOOS == "windows" {
			build.bin += ".exe"
		}
		cmd := exec.Command("go", "build", "-o", build.bin, "./cmd/settle")
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if b, err := cmd.CombinedOutput(); err != nil {
			build.err = fmt.Errorf("settletest: building settle in %s: %v\n%s", dir, err, b)
		}
	})
	if build.err != nil {
		t.Fatal(build.err)
	}
	return build.bin
}

// Start builds and starts settle, and stops it when the test ends. It is
// skipped like any Postgres test when DATABASE_URL is not set.
func Start(t testing.TB, o Options) *Settle {
	t.Helper()
	db := testdb.URL(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	var nodes []string
	for id, url := range o.Ledger {
		nodes = append(nodes, fmt.Sprintf("%d=%s", id, url))
	}
	slices.Sort(nodes)
	s := &Settle{URL: "http://" + addr, Key: "settle_platform_" + strings.Repeat("RushTestKey0", 3)[:32], t: t, bin: binary(t),
		log: filepath.Join(t.TempDir(), "settle.log")}
	s.args = append([]string{"-addr", addr, "-ledger", strings.Join(nodes, ","), "-bank-addr", "127.0.0.1:0",
		"-hooks-addr", "127.0.0.1:0", "-platform", "rush=" + o.Receiver, "-session-limit", "0", "-bank-timeout", "500ms"}, o.Flags...)
	s.env = append(os.Environ(), "DATABASE_URL="+db, "SETTLE_LEDGER_TOKEN="+o.Token, "SETTLE_PLATFORM_KEY_RUSH="+s.Key)
	t.Cleanup(func() {
		s.Stop()
		if t.Failed() {
			t.Logf("settle's log, last lines:\n%s", s.tail(40))
		}
	})
	s.Start()
	return s
}

// Start starts settle again after Stop, at the same address with the same
// database, and waits until it serves.
func (s *Settle) Start() {
	s.t.Helper()
	logf, err := os.OpenFile(s.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		s.t.Fatal(err)
	}
	cmd := exec.Command(s.bin, s.args...)
	cmd.Env, cmd.Stdout, cmd.Stderr = s.env, logf, logf
	if err = cmd.Start(); err != nil {
		logf.Close()
		s.t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { cmd.Wait(); logf.Close(); close(done) }()
	s.mu.Lock()
	s.cmd, s.done = cmd, done
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for {
		req, _ := http.NewRequestWithContext(ctx, "GET", s.URL+"/healthz", nil)
		if res, err := http.DefaultClient.Do(req); err == nil {
			res.Body.Close()
			if res.StatusCode == http.StatusOK {
				return
			}
		}
		select {
		case <-done:
			s.t.Fatalf("settle exited at start:\n%s", s.tail(40))
		case <-ctx.Done():
			s.t.Fatalf("settle did not start:\n%s", s.tail(40))
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// Stop kills settle, as a crash would: work under way is cut off.
func (s *Settle) Stop() {
	s.mu.Lock()
	cmd, done := s.cmd, s.done
	s.cmd = nil
	s.mu.Unlock()
	if cmd == nil {
		return
	}
	cmd.Process.Kill()
	<-done
}

func (s *Settle) tail(n int) string {
	f, err := os.Open(s.log)
	if err != nil {
		return err.Error()
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}
