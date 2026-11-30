package main

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
)

func TestServeEndToEnd(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("..", "..", "testdata", "claude_code_logs.json"))
	require.NoError(t, err)
	req := plogotlp.NewExportRequest()
	require.NoError(t, req.UnmarshalJSON(fixture))
	pb, err := req.MarshalProto()
	require.NoError(t, err)

	addr := freeAddr(t)
	dir := dataDir(t)
	p := startServe(t, addr, dir)
	base := "http://" + addr

	require.Equal(t, http.StatusOK, post(t, base+"/v1/logs", "application/json", fixture))
	require.Equal(t, http.StatusOK, post(t, base+"/v1/logs", "application/x-protobuf", pb))
	require.Equal(t, http.StatusForbidden, post(t, base+"/v1/logs", "application/json", fixture, "Origin", "https://evil.example"))
	require.Equal(t, http.StatusOK, post(t, base+"/v1/metrics", "application/x-protobuf", []byte("ignored")))

	p.stop(t)

	q := "SELECT event_name, session_id, attrs['api_key'] AS k, attrs['input_tokens'] AS it, attrs['cost_usd'] AS cost, trace_id FROM logs ORDER BY time, event_name"
	rows := queryRows(t, dir, q)
	require.Len(t, rows, 4)
	traceID := "0123456789abcdef0123456789abcdef"
	for i, row := range rows {
		require.Equal(t, "sess-test-1", row["session_id"])
		// Both posts carry the same timestamps, so rows sort as two prompts then two requests.
		if i < 2 {
			require.Equal(t, "user_prompt", row["event_name"])
			require.Nil(t, row["k"])
		} else {
			require.Equal(t, "api_request", row["event_name"])
			require.Equal(t, "[REDACTED]", row["k"])
			require.Equal(t, "100", row["it"])
			require.Equal(t, "0.0123", row["cost"])
			require.Equal(t, traceID, row["trace_id"])
		}
	}

	stats := readStats(t, dir)
	require.EqualValues(t, 1, stats["metrics_dropped"])
	require.EqualValues(t, 2, stats["values_redacted"])
	require.EqualValues(t, 4, stats["records_accepted"])

	requireNoSecretOnDisk(t, dir, "sk-test-not-a-real-key")
}

func TestServeMaxInFlightFlag(t *testing.T) {
	addr := freeAddr(t)
	dir := dataDir(t)
	p := startServe(t, addr, dir, "--max-inflight", "1")

	require.Equal(t, http.StatusOK, post(t, "http://"+addr+"/v1/metrics", "application/x-protobuf", []byte("ignored")))
	p.stop(t)
}

func TestServeLogFile(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "logs", "q.log")
	p := startServe(t, freeAddr(t), dataDir(t), "--log-file", logPath)
	p.stop(t)

	b, err := os.ReadFile(logPath)
	require.NoError(t, err)
	require.Contains(t, string(b), "serving")
	info, err := os.Stat(logPath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	require.NotContains(t, p.stderr.String(), "serving")
}

func TestServeRefusesNonLoopback(t *testing.T) {
	_, err := runBin(t, "serve", "--listen", "0.0.0.0:0", "--data-dir", dataDir(t))
	require.Error(t, err)
}

func TestServeRefusesSecondInstance(t *testing.T) {
	dir := dataDir(t)
	p := startServe(t, freeAddr(t), dir)

	_, stderr, err := runBinHome(t, t.TempDir(), "serve", "--listen", freeAddr(t), "--data-dir", dir)
	require.Error(t, err)
	require.Contains(t, stderr, "another quacktel serve is using data dir")

	p.stop(t)
}

func TestServeRejectsLooseDataDir(t *testing.T) {
	dir := dataDir(t)
	require.NoError(t, os.Chmod(dir, 0o755))
	_, err := runBin(t, "serve", "--listen", "127.0.0.1:0", "--data-dir", dir)
	require.Error(t, err)
}

func TestServeAuth(t *testing.T) {
	dir := dataDir(t)
	addr := freeAddr(t)
	url := "http://" + addr + "/v1/logs"
	body := []byte("{}")

	p := startServe(t, addr, dir, "--auth")
	info, err := os.Stat(filepath.Join(dir, "otlp-headers"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	token := readToken(t, dir)

	require.Equal(t, http.StatusUnauthorized, post(t, url, "application/json", body))
	require.Equal(t, http.StatusOK, post(t, url, "application/json", body, "Authorization", "Bearer "+token))
	p.stop(t)
	require.NotContains(t, p.stderr.String(), token)
	require.Contains(t, p.stderr.String(), "otlp-headers")

	require.EqualValues(t, 1, readStats(t, dir)["unauthorized"])

	p = startServe(t, addr, dir, "--auth")
	require.Equal(t, token, readToken(t, dir))
	require.Equal(t, http.StatusOK, post(t, url, "application/json", body, "Authorization", "Bearer "+token))
	p.stop(t)
}

func TestServeUnsafeBindImpliesAuth(t *testing.T) {
	dir := dataDir(t)
	addr := freeAddr(t)
	p := startServe(t, addr, dir, "--unsafe-bind")
	require.Equal(t, http.StatusUnauthorized, post(t, "http://"+addr+"/v1/logs", "application/json", []byte("{}")))
	require.FileExists(t, filepath.Join(dir, "otlp-headers"))
	p.stop(t)
}

func TestServeRejectsBadHeadersFile(t *testing.T) {
	tests := []struct {
		name    string
		content string
		mode    os.FileMode
	}{
		{"corrupted", "authorization=Bearer short\n", 0o600},
		{"wide mode", "authorization=Bearer " + strings.Repeat("a", 64) + "\n", 0o644},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := dataDir(t)
			path := filepath.Join(dir, "otlp-headers")
			require.NoError(t, os.WriteFile(path, []byte(tt.content), tt.mode))
			require.NoError(t, os.Chmod(path, tt.mode))
			_, err := runBin(t, "serve", "--auth", "--listen", "127.0.0.1:0", "--data-dir", dir)
			require.Error(t, err)
		})
	}
}

func TestServeOpenShellOCSF(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("..", "..", "testdata", "openshell_ocsf_logs.json"))
	require.NoError(t, err)
	req := plogotlp.NewExportRequest()
	require.NoError(t, req.UnmarshalJSON(fixture))
	pb, err := req.MarshalProto()
	require.NoError(t, err)
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, err = zw.Write(pb)
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	addr := freeAddr(t)
	dir := dataDir(t)
	p := startServe(t, addr, dir, "--auth")
	auth := "Bearer " + readToken(t, dir)
	// The second post simulates a gateway retry.
	for range 2 {
		require.Equal(t, http.StatusOK, post(t, "http://"+addr+"/v1/logs", "application/x-protobuf", buf.Bytes(),
			"Content-Encoding", "gzip", "Authorization", auth))
	}
	p.stop(t)

	from := " FROM logs WHERE "

	// Duplicates are stored: the store does not dedupe gateway retries.
	rows := queryRows(t, dir, "SELECT count(*) AS n"+from+"service_name='openshell'")
	require.EqualValues(t, 6, rows[0]["n"])
	rows = queryRows(t, dir, "SELECT count(DISTINCT attrs['ocsf.metadata.uid']) AS n"+from+"service_name='openshell'")
	require.EqualValues(t, 2, rows[0]["n"])

	rows = queryRows(t, dir, // DISTINCT collapses the duplicate retry rows, as a real query would.
		"SELECT DISTINCT json_extract_string(body, '$.action') AS action, attrs['openshell.sandbox.id'] AS sb, event_name, attrs['ocsf.metadata.uid'] AS uid"+
			from+"attrs['ocsf.class_uid'] = '4001' ORDER BY attrs['ocsf.metadata.uid'] LIMIT 2")
	require.Len(t, rows, 2)
	require.Equal(t, "Allowed", rows[0]["action"])
	require.Equal(t, "Denied", rows[1]["action"])
	for _, r := range rows {
		require.Equal(t, "sb-test", r["sb"])
	}

	rows = queryRows(t, dir, "SELECT event_name, attrs['openshell.ocsf.gap.dropped'] AS dropped, resource_attrs['openshell.sandbox.id'] AS sb"+
		from+"event_name = 'openshell.ocsf.gap' LIMIT 1")
	require.Len(t, rows, 1)
	require.Equal(t, "openshell.ocsf.gap", rows[0]["event_name"])
	require.Equal(t, "7", rows[0]["dropped"])
	require.Equal(t, "sb-test", rows[0]["sb"])
}

// runGoApp builds examples/otel-go-app and runs it once against the receiver at addr.
func runGoApp(t *testing.T, addr string) {
	t.Helper()
	appBin := filepath.Join(t.TempDir(), "app")
	build := exec.CommandContext(t.Context(), "go", "build", "-C", filepath.Join("..", "..", "examples", "otel-go-app"), "-o", appBin, ".")
	// The example is built without the race detector, which the test run's GOFLAGS may request.
	build.Env = append(os.Environ(), "GOFLAGS="+strings.Join(slices.DeleteFunc(strings.Fields(os.Getenv("GOFLAGS")), func(f string) bool {
		return f == "-race"
	}), " "))
	out, err := build.CombinedOutput()
	require.NoError(t, err, string(out))

	app := exec.CommandContext(t.Context(), appBin)
	app.Env = append(os.Environ(),
		"OTEL_EXPORTER_OTLP_ENDPOINT=http://"+addr,
		"OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf",
		"HOME="+t.TempDir())
	out, err = app.CombinedOutput()
	require.NoError(t, err, string(out))
}

func TestServeTracesFromGoApp(t *testing.T) {
	addr := freeAddr(t)
	dir := dataDir(t)
	p := startServe(t, addr, dir)

	runGoApp(t, addr)
	p.stop(t)

	rows := queryRows(t, dir, "SELECT trace_id, span_id, parent_span_id, name, kind, status_code, http_request_method, http_route, "+
		"http_response_status_code, gen_ai_request_model, gen_ai_usage_input_tokens, gen_ai_usage_output_tokens, session_id, "+
		"attrs['auth_token'] AS tok, len(events) AS n_events, events[1].name AS ev, duration_ns "+
		"FROM spans ORDER BY name")
	require.Len(t, rows, 3)
	// Byte order sorts the uppercase root first.
	root, chat, cache := rows[0], rows[1], rows[2]
	require.Equal(t, "GET /items", root["name"])
	require.Equal(t, "chat test-model", chat["name"])
	require.Equal(t, "load-cache", cache["name"])
	for _, r := range rows {
		require.Equal(t, root["trace_id"], r["trace_id"])
		require.GreaterOrEqual(t, r["duration_ns"], float64(0))
	}

	require.Nil(t, root["parent_span_id"])
	require.Equal(t, root["span_id"], chat["parent_span_id"])
	require.Equal(t, root["span_id"], cache["parent_span_id"])

	require.Equal(t, "server", root["kind"])
	require.Equal(t, "client", chat["kind"])
	require.Equal(t, "internal", cache["kind"])

	require.Equal(t, "GET", root["http_request_method"])
	require.Equal(t, "/items", root["http_route"])
	require.EqualValues(t, 200, root["http_response_status_code"])

	require.Equal(t, "test-model", chat["gen_ai_request_model"])
	require.EqualValues(t, 12, chat["gen_ai_usage_input_tokens"])
	require.EqualValues(t, 34, chat["gen_ai_usage_output_tokens"])
	require.Equal(t, "sess-go-1", chat["session_id"])
	require.Equal(t, "[REDACTED]", chat["tok"])
	require.Equal(t, "retry", chat["ev"])

	require.Equal(t, "error", cache["status_code"])
	require.Equal(t, "exception", cache["ev"])

	require.EqualValues(t, 3, readStats(t, dir)["spans_accepted"])
	requireNoSecretOnDisk(t, dir, "tok-not-real")
}

func TestServeTracesJSON(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("..", "..", "testdata", "traces.json"))
	require.NoError(t, err)

	addr := freeAddr(t)
	dir := dataDir(t)
	p := startServe(t, addr, dir)
	require.Equal(t, http.StatusOK, post(t, "http://"+addr+"/v1/traces", "application/json", fixture))
	p.stop(t)

	rows := queryRows(t, dir, "SELECT name, kind, status_code, http_response_status_code, service_name "+
		"FROM spans ORDER BY name")
	require.Len(t, rows, 2)
	require.Equal(t, "GET /missing", rows[0]["name"])
	require.Equal(t, "server", rows[0]["kind"])
	require.Equal(t, "error", rows[0]["status_code"])
	require.EqualValues(t, 404, rows[0]["http_response_status_code"])
	require.Equal(t, "json-svc", rows[0]["service_name"])
	require.Equal(t, "lookup", rows[1]["name"])
	require.Equal(t, "internal", rows[1]["kind"])
	require.Equal(t, "ok", rows[1]["status_code"])
}

func TestServeRejectsBadMaintenanceFlags(t *testing.T) {
	for _, args := range [][]string{{"--seal-min-files", "1"}, {"--retention", "0s"}, {"--max-disk", "0"}, {"--compact-interval", "0s"}, {"--retire-grace", "0s"}} {
		t.Run(args[0]+"="+args[1], func(t *testing.T) {
			dir := dataDir(t)
			_, stderr, err := runBinHome(t, t.TempDir(), append([]string{"serve", "--listen", "127.0.0.1:0", "--data-dir", dir}, args...)...)
			require.Error(t, err)
			require.Contains(t, stderr, args[0])
			require.NoFileExists(t, filepath.Join(dir, ".lock"))
		})
	}
}

func countParquet(t *testing.T, root string) int {
	t.Helper()
	n := 0
	require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if err == nil && !d.IsDir() && strings.HasSuffix(path, ".parquet") {
			n++
		}

		return nil
	}))

	return n
}

func TestServeCompaction(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("..", "..", "testdata", "claude_code_logs.json"))
	require.NoError(t, err)
	req := plogotlp.NewExportRequest()
	require.NoError(t, req.UnmarshalJSON(fixture))
	perPost := req.Logs().LogRecordCount()
	const posts = 12

	addr := freeAddr(t)
	dir := dataDir(t)
	p := startServe(t, addr, dir, "--flush-interval", "50ms", "--compact-interval", "200ms", "--seal-min-files", "3", "--retire-grace", "200ms")

	var svcDir string
	for i := range posts {
		before := 0
		if svcDir != "" {
			before = countParquet(t, svcDir)
		}
		require.Equal(t, http.StatusOK, post(t, "http://"+addr+"/v1/logs", "application/json", fixture))
		if i == 0 {
			require.Eventually(t, func() bool {
				dirs, _ := filepath.Glob(filepath.Join(dir, "services", "*"))
				if len(dirs) != 1 {
					return false
				}
				svcDir = dirs[0]

				return countParquet(t, svcDir) > 0
			}, 5*time.Second, 10*time.Millisecond)

			continue
		}
		// A file only appears once the flush ran, so the next post lands in a later flush.
		require.Eventually(t, func() bool { return countParquet(t, svcDir) != before }, 5*time.Second, 10*time.Millisecond)
	}

	// A pass leaves at most SealMinFiles sealed files plus fewer than SealMinFiles tails, and a few more tails can land before the next pass.
	logsDir := filepath.Join(svcDir, "logs")
	require.Eventually(t, func() bool {
		n := countParquet(t, logsDir)

		return n <= 2*3+1 && n == len(readManifest(t, svcDir)) && readStats(t, dir)["compactions"].(float64) >= 1
	}, 10*time.Second, 50*time.Millisecond, p.stderr.String())

	p.stop(t)

	want := posts * perPost
	rows := queryRows(t, dir, "SELECT count(*) AS n FROM logs")
	require.EqualValues(t, want, rows[0]["n"])

	files := readManifest(t, svcDir)
	listed := map[string]bool{}
	var sum int64
	for _, f := range files {
		listed[filepath.Join(svcDir, f.Path)] = true
		sum += f.Rows
	}
	require.EqualValues(t, want, sum)

	require.NoError(t, filepath.WalkDir(svcDir, func(path string, d fs.DirEntry, err error) error {
		require.NoError(t, err)
		if !d.IsDir() && strings.HasSuffix(path, ".parquet") {
			require.True(t, listed[path], "unlisted parquet file %s", path)
		}

		return nil
	}))
}

func TestServeStatsWrittenOnChange(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("..", "..", "testdata", "claude_code_logs.json"))
	require.NoError(t, err)

	addr := freeAddr(t)
	dir := dataDir(t)
	p := startServe(t, addr, dir, "--flush-interval", "50ms")
	statsPath := filepath.Join(dir, "stats.json")
	mtime := func() time.Time {
		info, err := os.Stat(statsPath)
		require.NoError(t, err)

		return info.ModTime()
	}

	require.Eventually(t, func() bool { _, err := os.Stat(statsPath); return err == nil }, 5*time.Second, 10*time.Millisecond)
	initial := mtime()
	time.Sleep(250 * time.Millisecond)
	require.Equal(t, initial, mtime())

	require.Equal(t, http.StatusOK, post(t, "http://"+addr+"/v1/logs", "application/json", fixture))
	require.Eventually(t, func() bool { return !mtime().Equal(initial) }, 5*time.Second, 20*time.Millisecond)

	p.stop(t)
}

func TestServeRejectsInvalidStartupFlags(t *testing.T) {
	for _, tc := range []struct {
		flag []string
		want string
	}{
		{[]string{"--flush-interval", "0s"}, "--flush-interval"},
		{[]string{"--max-body", "0"}, "--max-body"},
		{[]string{"--max-inflight", "0"}, "--max-inflight"},
		{[]string{"--buffer-bytes", "0"}, "--buffer-bytes"},
		{[]string{"--max-services", "0"}, "--max-services"},
		{[]string{"--listen", "127.0.0.1:99999"}, "invalid port"},
	} {
		t.Run(tc.flag[0], func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "absent")
			args := append([]string{"serve", "--auth", "--data-dir", dir}, tc.flag...)
			if tc.flag[0] != "--listen" {
				args = append(args, "--listen", "127.0.0.1:0")
			}
			_, stderr, err := runBinHome(t, t.TempDir(), args...)
			require.Error(t, err)
			require.Contains(t, stderr, tc.want)
			require.NoDirExists(t, dir)
		})
	}
}

func TestServeAuthDoesNotCreateHeadersOnStartupFailure(t *testing.T) {
	// Invalid listen address must fail before touching disk.
	absent := filepath.Join(t.TempDir(), "absent")
	_, _, err := runBinHome(t, t.TempDir(), "serve", "--auth", "--data-dir", absent, "--listen", "0.0.0.0:4318")
	require.Error(t, err)
	require.NoDirExists(t, absent)

	// A second serve --auth against a locked non-auth data dir must not leave otlp-headers behind.
	dir := dataDir(t)
	p := startServe(t, freeAddr(t), dir)
	t.Cleanup(func() {
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		_ = p.wait(t)
	})
	_, _, err = runBinHome(t, t.TempDir(), "serve", "--auth", "--data-dir", dir, "--listen", "127.0.0.1:0")
	require.Error(t, err)
	require.NoFileExists(t, filepath.Join(dir, "otlp-headers"))

	// A bind failure (port already in use) must not leave a newly created otlp-headers behind,
	// and must preserve a pre-existing otlp-headers file.
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	bindDir := dataDir(t)
	_, stderr, err := runBinHome(t, t.TempDir(), "serve", "--auth", "--data-dir", bindDir, "--listen", ln.Addr().String())
	require.Error(t, err)
	require.NotContains(t, stderr, "auth enabled")
	require.NoFileExists(t, filepath.Join(bindDir, "otlp-headers"))

	existing := "authorization=Bearer " + strings.Repeat("a", 64) + "\n"
	existingPath := filepath.Join(bindDir, "otlp-headers")
	require.NoError(t, os.WriteFile(existingPath, []byte(existing), 0o600))
	_, _, err = runBinHome(t, t.TempDir(), "serve", "--auth", "--data-dir", bindDir, "--listen", ln.Addr().String())
	require.Error(t, err)
	got, err := os.ReadFile(existingPath)
	require.NoError(t, err)
	require.Equal(t, existing, string(got))
}
