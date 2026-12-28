package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/SlugZero/odmount/internal/profiler"
	"github.com/SlugZero/odmount/pkg/ipc"
)

func createDefaultProfileOutDir() (string, error) {
	return os.MkdirTemp("", "odmnt-profile-"+time.Now().Format("20060102-150405")+"-*")
}

func runProfileCommand(ctx context.Context, client *ipc.Client, args []string) {
	if len(args) < 1 {
		printProfileUsage()
		os.Exit(1)
	}
	sub := args[0]
	subArgs := args[1:]

	switch sub {
	case "start":
		fset := flag.NewFlagSet("profile start", flag.ExitOnError)
		traceFlag := fset.Bool("trace", false, "Capture Go execution trace (trace.out)")
		maxDur := fset.Duration("max-duration", 10*time.Minute, "Safety auto-stop duration (max 30m)")
		_ = fset.Parse(subArgs)

		sec := int(maxDur.Round(time.Second).Seconds())
		if sec <= 0 {
			sec = 600
		}
		st, err := client.ProfileStart(ctx, ipc.ProfileStartRequest{
			Trace:          *traceFlag,
			MaxDurationSec: sec,
		})
		must(err)
		fmt.Printf("Profiling started (max-duration %ds, trace=%v, started %s)\n",
			sec, st.TraceEnabled, st.StartedAt.Local().Format(time.RFC3339))
		fmt.Println("Run your workload, then collect results with: odmnt profile stop [--out <dir>]")

	case "stop":
		fset := flag.NewFlagSet("profile stop", flag.ExitOnError)
		outDir := fset.String("out", "", "Output directory for extracted profile bundle")
		_ = fset.Parse(subArgs)

		dir := *outDir
		if dir == "" {
			var err error
			dir, err = createDefaultProfileOutDir()
			must(err)
		}
		bundle, err := client.ProfileStop(ctx)
		must(err)
		must(extractAndPrintBundle(bundle, dir))

	case "run":
		fset := flag.NewFlagSet("profile run", flag.ExitOnError)
		dur := fset.Duration("duration", 30*time.Second, "Recording duration (stops early on Ctrl+C)")
		traceFlag := fset.Bool("trace", false, "Capture Go execution trace (trace.out)")
		outDir := fset.String("out", "", "Output directory for extracted profile bundle")
		_ = fset.Parse(subArgs)

		if *dur <= 0 {
			must(errors.New("--duration must be positive"))
		}
		maxSec := int(dur.Round(time.Second).Seconds()) + 60
		if maxSec < 60 {
			maxSec = 60
		}
		st, err := client.ProfileStart(ctx, ipc.ProfileStartRequest{
			Trace:          *traceFlag,
			MaxDurationSec: maxSec,
		})
		must(err)
		fmt.Printf("Profiling started for %s (trace=%v, started %s). Press Ctrl+C to stop early.\n",
			dur.String(), st.TraceEnabled, st.StartedAt.Local().Format(time.RFC3339))

		sigCtx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
		timer := time.NewTimer(*dur)
		select {
		case <-timer.C:
		case <-sigCtx.Done():
			timer.Stop()
			fmt.Println("\nSignal received, stopping profile session...")
		}
		stop()

		dir := *outDir
		if dir == "" {
			var err error
			dir, err = createDefaultProfileOutDir()
			must(err)
		}
		bundle, err := client.ProfileStop(context.Background())
		must(err)
		must(extractAndPrintBundle(bundle, dir))

	case "status":
		st, err := client.ProfileStatus(ctx)
		must(err)
		if !st.Active && !st.AutoStopped {
			fmt.Println("No active profiling session.")
			return
		}
		if st.Active {
			fmt.Printf("Profiling ACTIVE (elapsed %.2fs, trace=%v)\n", st.ElapsedSec, st.TraceEnabled)
		} else {
			fmt.Printf("Profiling AUTO-STOPPED awaiting collection (elapsed %.2fs, trace=%v)\n", st.ElapsedSec, st.TraceEnabled)
			fmt.Println("Collect results with: odmnt profile stop [--out <dir>]")
		}
		if st.Report != nil {
			fmt.Println()
			profiler.FormatReport(os.Stdout, st.Report, "")
		}

	case "report":
		requireArg(subArgs, "odmnt profile report <dir>")
		metricsPath := filepath.Join(subArgs[0], "metrics.json")
		raw, err := os.ReadFile(metricsPath)
		must(err)
		var rep ipc.ProfileReport
		must(json.Unmarshal(raw, &rep))
		profiler.FormatReport(os.Stdout, &rep, subArgs[0])

	case "help", "--help", "-h":
		printProfileUsage()

	default:
		fmt.Fprintf(os.Stderr, "Unknown profile subcommand %q\n\n", sub)
		printProfileUsage()
		os.Exit(1)
	}
}

func extractAndPrintBundle(bundle []byte, outDir string) error {
	if err := extractTarGz(bundle, outDir); err != nil {
		return err
	}
	metricsPath := filepath.Join(outDir, "metrics.json")
	raw, err := os.ReadFile(metricsPath)
	if err != nil {
		return fmt.Errorf("read %s: %w", metricsPath, err)
	}
	var rep ipc.ProfileReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		return fmt.Errorf("parse %s: %w", metricsPath, err)
	}
	profiler.FormatReport(os.Stdout, &rep, outDir)
	return nil
}

// extractTarGz safely extracts regular flat files from a profile .tar.gz into outDir (0700)
// with file mode 0600, rejecting path traversal, symlinks, and non-regular entries.
func extractTarGz(data []byte, outDir string) error {
	if fi, err := os.Lstat(outDir); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			return fmt.Errorf("output path %q must be a real directory", outDir)
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Uid != uint32(os.Geteuid()) {
			return fmt.Errorf("output directory %q is owned by uid %d, expected %d", outDir, st.Uid, os.Geteuid())
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat output dir %q: %w", outDir, err)
	}
	if err := os.MkdirAll(outDir, 0o700); err != nil {
		return fmt.Errorf("create output dir %q: %w", outDir, err)
	}
	if err := os.Chmod(outDir, 0o700); err != nil {
		return fmt.Errorf("chmod output dir %q: %w", outDir, err)
	}
	gzr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("open gzip stream: %w", err)
	}
	defer gzr.Close()

	tr := tar.NewReader(gzr)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read tar stream: %w", err)
		}
		name := hdr.Name
		if name == "" || strings.Contains(name, "/") || strings.Contains(name, "\\") || name == "." || name == ".." || filepath.Base(name) != name {
			return fmt.Errorf("refusing unsafe archive entry %q", name)
		}
		if hdr.Typeflag != tar.TypeReg {
			return fmt.Errorf("refusing non-regular archive entry %q", name)
		}
		dst := filepath.Join(outDir, name)
		f, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|syscall.O_NOFOLLOW, 0o600)
		if err != nil {
			return fmt.Errorf("create %q: %w", dst, err)
		}
		_, copyErr := io.Copy(f, tr)
		closeErr := f.Close()
		if copyErr != nil {
			return fmt.Errorf("write %q: %w", dst, copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close %q: %w", dst, closeErr)
		}
	}
	return nil
}

func printProfileUsage() {
	fmt.Println(`Usage:
  odmnt profile start [--trace] [--max-duration 10m]
  odmnt profile stop [--out <dir>]
  odmnt profile run [--duration 30s] [--trace] [--out <dir>]
  odmnt profile status
  odmnt profile report <dir>`)
}
