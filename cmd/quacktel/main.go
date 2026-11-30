package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strconv"
	"syscall"

	"github.com/alecthomas/kong"
	"github.com/lmittmann/tint"

	"github.com/quacktel/cli/internal/logfile"
	"github.com/quacktel/cli/internal/paths"
	"github.com/quacktel/cli/internal/receiver"
	"github.com/quacktel/cli/internal/service"
)

// Set by ldflags at release time.
var (
	version = ""
	commit  = ""
	date    = ""
)

type Globals struct {
	Debug   bool   `help:"Enable debug logging on stderr."`
	LogFile string `help:"Write logs to this file, rotated at 10 MiB, keeping 3 old files." type:"path"`

	Logger *slog.Logger `kong:"-"`
}

type cli struct {
	Globals

	VersionFlag kong.VersionFlag `name:"version" help:"Print version information and exit."`

	Version versionCmd `cmd:"" help:"Print version information."`
	Serve   serveCmd   `cmd:"" help:"Run the OTLP receiver and write logs and traces to Parquet."`
	Query   queryCmd   `cmd:"" help:"Run a read-only SQL query over stored telemetry."`
	Env     envCmd     `cmd:"" help:"Print shell exports or MCP config for pointing apps at quacktel."`
	Service serviceCmd `cmd:"" help:"Manage the launchd agent that runs quacktel serve."`
	Doctor  doctorCmd  `cmd:"" help:"Check that the receiver, service, data dir and read path are healthy."`
	MCP     mcpCmd     `cmd:"" name:"mcp" help:"Serve stored telemetry to agents over MCP on stdio."`
}

type versionCmd struct{}

func (*versionCmd) Run(globals *Globals, w io.Writer) error {
	globals.Logger.Debug("printing version", slog.String("date", date))

	_, err := fmt.Fprintln(w, versionString())

	return err
}

func versionString() string {
	v, c := version, commit
	if v == "" || c == "" {
		bv, bc := buildInfo()
		if v == "" {
			v = bv
		}
		if c == "" {
			c = bc
		}
	}

	return fmt.Sprintf("quacktel %s (commit %s, %s)", v, c, runtime.Version())
}

func buildInfo() (string, string) {
	v, c := "dev", "unknown"

	info, ok := debug.ReadBuildInfo()
	if !ok {
		return v, c
	}
	// Main.Version is "(devel)" for local builds.
	if info.Main.Version != "" && info.Main.Version != "(devel)" {
		v = info.Main.Version
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" && s.Value != "" {
			c = s.Value
		}
	}

	return v, c
}

func resolveDataDir(dir string) (string, error) {
	if dir != "" {
		return dir, nil
	}

	return paths.DataDir()
}

func main() {
	if err := run(); err != nil {
		// The table or JSON already reported the failing checks.
		if errors.Is(err, errChecksFailed) {
			os.Exit(1)
		}
		slog.New(tint.NewTextHandler(os.Stderr, &tint.Options{
			NoColor: os.Getenv("NO_COLOR") != "",
		})).Error("quacktel failed", slog.Any("error", err))
		os.Exit(1)
	}
}

func newLogger(path string, level slog.Level) (*slog.Logger, func() error, error) {
	if path == "" {
		return slog.New(tint.NewTextHandler(os.Stderr, &tint.Options{
			Level:   level,
			NoColor: os.Getenv("NO_COLOR") != "",
		})), func() error { return nil }, nil
	}

	w, err := logfile.Open(path, logfile.DefaultMaxBytes, logfile.DefaultKeep)
	if err != nil {
		return nil, nil, err
	}

	return slog.New(tint.NewTextHandler(w, &tint.Options{Level: level, NoColor: true})), w.Close, nil
}

func kongVars() kong.Vars {
	return kong.Vars{
		"listen":        receiver.DefaultAddr,
		"max_body":      strconv.Itoa(receiver.DefaultMaxBody),
		"max_disk":      strconv.FormatInt(defaultMaxDisk, 10),
		"max_inflight":  strconv.Itoa(receiver.DefaultMaxInFlight),
		"service_label": service.DefaultLabel,
		"version":       versionString(),
	}
}

func run() (retErr error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var args cli
	parser, err := kong.New(&args,
		kong.Name("quacktel"),
		kong.Description("Local OTLP to Parquet store with MCP query. Results go to stdout; logs go to stderr."),
		kong.Writers(os.Stdout, os.Stderr),
		kongVars(),
	)
	if err != nil {
		return fmt.Errorf("failed to build CLI: %w", err)
	}

	kctx, err := parser.Parse(os.Args[1:])
	if err != nil {
		return err
	}

	level := slog.LevelInfo
	// The MCP SDK logs every session at Info, which floods client logs.
	if kctx.Command() == "mcp" {
		level = slog.LevelWarn
	}
	if args.Debug {
		level = slog.LevelDebug
	}
	logger, closeLog, err := newLogger(args.LogFile, level)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, closeLog()) }()
	args.Logger = logger

	kctx.BindTo(ctx, (*context.Context)(nil))
	kctx.Bind(&args.Globals)
	kctx.Bind(kctx)
	kctx.BindTo(os.Stdout, (*io.Writer)(nil))

	return kctx.Run()
}
