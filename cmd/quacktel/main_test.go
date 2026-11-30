package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/quacktel/cli/internal/paths"
	"github.com/quacktel/cli/internal/service"
)

var binPath string

func TestMain(m *testing.M) {
	os.Exit(testMain(m))
}

func testMain(m *testing.M) int {
	dir, err := os.MkdirTemp("", "quacktel-test")
	if err != nil {
		fmt.Fprintln(os.Stderr, "failed to create temp dir:", err)
		return 1
	}
	defer os.RemoveAll(dir)

	binPath = filepath.Join(dir, "quacktel")
	if out, err := exec.Command("go", "build", "-o", binPath, ".").CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "failed to build binary: %v\n%s", err, out)
		return 1
	}

	return m.Run()
}

func runBinHome(t *testing.T, home string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), binPath, args...)
	cmd.Env = append(os.Environ(), "HOME="+home)
	var out, errb bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errb
	err = cmd.Run()

	return out.String(), errb.String(), err
}

func runBin(t *testing.T, args ...string) (string, error) {
	t.Helper()
	stdout, _, err := runBinHome(t, t.TempDir(), args...)

	return stdout, err
}

func TestVersion(t *testing.T) {
	stdout, err := runBin(t, "version")
	require.NoError(t, err)
	require.Regexp(t, `^quacktel \S+ \(commit \S+, go[^)]+\)\n$`, stdout)
}

func TestVersionFlag(t *testing.T) {
	stdout, err := runBin(t, "--version")
	require.NoError(t, err)
	require.Regexp(t, `^quacktel \S+ \(commit \S+, go[^)]+\)\n$`, stdout)
}

func TestHelp(t *testing.T) {
	stdout, err := runBin(t, "--help")
	require.NoError(t, err)
	require.Contains(t, stdout, "version")
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	return addr
}

func dataDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "d")
	require.NoError(t, os.Mkdir(dir, 0o700))

	return dir
}

// syncBuf lets tests read stderr while the process is still writing it.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.b.String()
}

type serveProc struct {
	cmd    *exec.Cmd
	stderr *syncBuf
	done   chan error
}

func (p *serveProc) wait(t *testing.T) error {
	t.Helper()
	select {
	case err := <-p.done:
		return err
	case <-time.After(10 * time.Second):
		require.FailNow(t, "serve did not exit", p.stderr.String())
	}

	return nil
}

func (p *serveProc) stop(t *testing.T) {
	t.Helper()
	p.stopWith(t, syscall.SIGTERM)
}

func (p *serveProc) stopWith(t *testing.T, sig os.Signal) {
	t.Helper()
	require.NoError(t, p.cmd.Process.Signal(sig))
	require.NoError(t, p.wait(t), p.stderr.String())
}

func startServe(t *testing.T, addr, dir string, extra ...string) *serveProc {
	t.Helper()
	args := append([]string{"serve", "--listen", addr, "--data-dir", dir, "--flush-interval", "100ms"}, extra...)
	cmd := exec.CommandContext(t.Context(), binPath, args...)
	cmd.Env = append(os.Environ(), "HOME="+t.TempDir())
	p := &serveProc{cmd: cmd, stderr: &syncBuf{}, done: make(chan error, 1)}
	cmd.Stderr = p.stderr
	require.NoError(t, cmd.Start())
	go func() { p.done <- cmd.Wait() }()

	deadline := time.Now().Add(10 * time.Second)
	for {
		conn, err := (&net.Dialer{Timeout: 100 * time.Millisecond}).DialContext(t.Context(), "tcp", addr)
		if err == nil {
			require.NoError(t, conn.Close())
			return p
		}
		select {
		case err := <-p.done:
			require.FailNow(t, "serve exited early", "%v\n%s", err, p.stderr.String())
		case <-time.After(20 * time.Millisecond):
		}
		require.True(t, time.Now().Before(deadline), "serve did not start: %s", p.stderr.String())
	}
}

func post(t *testing.T, url, ctype string, body []byte, hdr ...string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", ctype)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	return resp.StatusCode
}

func readToken(t *testing.T, dir string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, paths.OTLPHeadersFile))
	require.NoError(t, err)
	m := regexp.MustCompile(`^authorization=Bearer ([0-9a-f]{64})\n$`).FindStringSubmatch(string(raw))
	require.NotNil(t, m, string(raw))

	return m[1]
}

func queryRows(t *testing.T, dir, sql string, extra ...string) []map[string]any {
	t.Helper()
	args := append([]string{"query", "--data-dir", dir, "--format", "json"}, extra...)
	args = append(args, sql)
	out, err := runBin(t, args...)
	require.NoError(t, err)
	var rows []map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &rows))

	return rows
}

func readStats(t *testing.T, dir string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "stats.json"))
	require.NoError(t, err)
	var stats map[string]any
	require.NoError(t, json.Unmarshal(raw, &stats))

	return stats
}

type manifestFile struct {
	Path string `json:"path"`
	Rows int64  `json:"rows"`
}

func readManifest(t *testing.T, svcDir string) []manifestFile {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(svcDir, "manifest.json"))
	require.NoError(t, err)
	var m struct {
		Files []manifestFile `json:"files"`
	}
	require.NoError(t, json.Unmarshal(raw, &m))

	return m.Files
}

func writeTestPlist(t *testing.T, home, label string, args []string) {
	t.Helper()
	m := &service.Manager{Label: label, Home: home}
	data, err := service.Render(service.Plist{
		Label:            label,
		ProgramArguments: args,
		LogPath:          filepath.Join(home, "launchd.log"),
	})
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(m.PlistPath()), 0o755))
	require.NoError(t, os.WriteFile(m.PlistPath(), data, 0o644))
}

func requireNoSecretOnDisk(t *testing.T, dir, secret string) {
	t.Helper()
	require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		require.NoError(t, err)
		if d.IsDir() {
			return nil
		}
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NotContains(t, string(b), secret, path)

		return nil
	}))
}
