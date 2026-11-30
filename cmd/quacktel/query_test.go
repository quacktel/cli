package main

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQueryJSON(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "d")
	stdout, err := runBin(t, "query", "--data-dir", dir, "--format", "json", "SELECT 42 AS answer")
	require.NoError(t, err)
	require.Equal(t, "[{\"answer\":42}]\n", stdout)
}

func TestQueryLogsViewEmptyDataDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "d")
	stdout, err := runBin(t, "query", "--data-dir", dir, "--format", "json", "SELECT count(*) AS n FROM logs")
	require.NoError(t, err)
	require.Equal(t, "[{\"n\":0}]\n", stdout)
}

func TestQueryRejectsCopy(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "d")
	out := filepath.Join(dir, "x.csv")
	_, err := runBin(t, "query", "--data-dir", dir, "--format", "json", "COPY (SELECT 1) TO '"+out+"'")
	require.Error(t, err)
	require.NoFileExists(t, out)
}

func TestQueryRejectsWideDataDir(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o755))
	_, err := runBin(t, "query", "--data-dir", dir, "--format", "json", "SELECT 1")
	require.Error(t, err)
}

func TestQueryServiceScope(t *testing.T) {
	addr := freeAddr(t)
	dir := dataDir(t)
	p := startServe(t, addr, dir)
	for _, name := range []string{"claude_code_logs.json", "openshell_ocsf_logs.json"} {
		fixture, err := os.ReadFile(filepath.Join("..", "..", "testdata", name))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, post(t, "http://"+addr+"/v1/logs", "application/json", fixture))
	}
	p.stop(t)

	all := queryRows(t, dir, "SELECT DISTINCT service_name FROM logs ORDER BY service_name")
	require.Len(t, all, 2)

	rows := queryRows(t, dir, "SELECT DISTINCT service_name FROM logs", "--service", "claude-code")
	require.Equal(t, []map[string]any{{"service_name": "claude-code"}}, rows)

	rows = queryRows(t, dir, "SELECT count(*) AS n FROM logs", "--service", "nonexistent")
	require.Equal(t, []map[string]any{{"n": float64(0)}}, rows)
}

func TestQueryTableNullIsEmpty(t *testing.T) {
	dir := dataDir(t)
	out, err := runBin(t, "query", "--data-dir", dir, "--format", "table", "SELECT 1 AS a, NULL AS b, 'x' AS c")
	require.NoError(t, err)
	require.NotContains(t, out, "<nil>")
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	require.Len(t, lines, 2)
	require.Equal(t, []string{"1", "x"}, strings.Fields(lines[1]))
}

func TestQueryCannotReadHeadersFile(t *testing.T) {
	dir := dataDir(t)
	p := startServe(t, freeAddr(t), dir, "--auth")
	p.stop(t)
	require.FileExists(t, filepath.Join(dir, "otlp-headers"))

	stdout, err := runBin(t, "query", "--data-dir", dir, "SELECT content FROM read_text('"+filepath.Join(dir, "otlp-headers")+"')")
	require.Error(t, err)
	require.NotContains(t, stdout, "Bearer")
}
