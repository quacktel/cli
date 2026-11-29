package paths

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDataDir(t *testing.T) {
	base, err := os.UserConfigDir()
	require.NoError(t, err)

	got, err := DataDir()
	require.NoError(t, err)
	require.Equal(t, filepath.Join(base, "quacktel"), got)
}

func TestEnsureDirCreates(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b")
	require.NoError(t, EnsureDir(dir))

	info, err := os.Stat(dir)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o700), info.Mode().Perm())
}

func TestEnsureDirExistingOK(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o700))
	require.NoError(t, EnsureDir(dir))
}

func TestEnsureDirRejectsWideMode(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o755))

	err := EnsureDir(dir)
	require.ErrorContains(t, err, "0755")

	info, statErr := os.Stat(dir)
	require.NoError(t, statErr)
	require.Equal(t, os.FileMode(0o755), info.Mode().Perm())
}

func TestEnsureDirRejectsFile(t *testing.T) {
	f := filepath.Join(t.TempDir(), "f")
	require.NoError(t, os.WriteFile(f, nil, 0o600))
	require.Error(t, EnsureDir(f))
}

func TestReadOTLPHeaders(t *testing.T) {
	dir := t.TempDir()
	_, err := ReadOTLPHeaders(dir)
	require.ErrorIs(t, err, os.ErrNotExist)

	token := strings.Repeat("ab", 32)
	path := filepath.Join(dir, OTLPHeadersFile)
	require.NoError(t, os.WriteFile(path, []byte("authorization=Bearer "+token+"\n"), 0o600))
	got, err := ReadOTLPHeaders(dir)
	require.NoError(t, err)
	require.Equal(t, token, got)

	require.NoError(t, os.Chmod(path, 0o400))
	got, err = ReadOTLPHeaders(dir)
	require.NoError(t, err)
	require.Equal(t, token, got)

	require.NoError(t, os.Chmod(path, 0o644))
	_, err = ReadOTLPHeaders(dir)
	require.ErrorContains(t, err, "0644")

	require.NoError(t, os.Chmod(path, 0o600))
	require.NoError(t, os.WriteFile(path, []byte("bad\n"), 0o600))
	_, err = ReadOTLPHeaders(dir)
	require.ErrorContains(t, err, "64 hex")
	require.ErrorContains(t, err, "delete it to create a new one")
}
