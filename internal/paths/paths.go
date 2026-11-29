package paths

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
)

func DataDir() (string, error) {
	base, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("failed to resolve user config dir: %w", err)
	}

	return filepath.Join(base, "quacktel"), nil
}

// EnsureDir refuses wider modes rather than chmod, so a user's choice is never silently changed.
func EnsureDir(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return fmt.Errorf("failed to create directory %s: %w", path, err)
	}

	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("failed to stat directory %s: %w", path, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	if mode := info.Mode().Perm(); mode&^0o700 != 0 {
		return fmt.Errorf("directory %s has mode %04o, want 0700 or stricter", path, mode)
	}

	return nil
}

// OTLPHeadersFile is shared so serve, env and doctor agree on one name and format.
const OTLPHeadersFile = "otlp-headers"

var OTLPHeadersFormat = regexp.MustCompile(`^authorization=Bearer ([0-9a-f]{64})\n$`)

// ReadOTLPHeaders checks that <dir>/otlp-headers is 0600 or stricter and returns its bearer token.
func ReadOTLPHeaders(dir string) (string, error) {
	path := filepath.Join(dir, OTLPHeadersFile)
	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("failed to stat %s: %w", path, err)
	}
	if info.Mode().Perm()&^0o600 != 0 {
		return "", fmt.Errorf("%s has mode %04o, want 0600 or stricter; run chmod 600 on it", path, info.Mode().Perm())
	}
	data, err := os.ReadFile(path) //nolint:gosec // fixed name inside the data dir
	if err != nil {
		return "", fmt.Errorf("failed to read %s: %w", path, err)
	}
	m := OTLPHeadersFormat.FindStringSubmatch(string(data))
	if m == nil {
		return "", fmt.Errorf("%s is not in the form authorization=Bearer <64 hex characters>; delete it to create a new one", path)
	}

	return m[1], nil
}
