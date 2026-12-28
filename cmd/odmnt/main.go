package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/SlugZero/odmount/pkg/ipc"
)

var version = "0.1.0"

func main() {
	socketPath := os.Getenv("ODMNT_SOCKET")
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	client := ipc.NewClient(socketPath)
	ctx := context.Background()

	cmd := os.Args[1]
	args := os.Args[2:]

	switch cmd {
	case "version", "--version", "-v":
		fmt.Printf("odmnt %s\n", version)

	case "status":
		st, err := client.Status(ctx)
		must(err)
		mode := "ONLINE"
		if !st.Online {
			mode = "OFFLINE (cached reads & local writes queued)"
		} else if st.Syncing {
			if !st.Bootstrapped {
				if st.SyncItems > 0 {
					mode = fmt.Sprintf("ONLINE (building initial metadata index: %d items, %d pages...)", st.SyncItems, st.SyncPages)
				} else {
					mode = "ONLINE (building initial metadata index...)"
				}
			} else if st.SyncItems > 0 {
				mode = fmt.Sprintf("ONLINE (syncing: %d items, %d pages...)", st.SyncItems, st.SyncPages)
			} else {
				mode = "ONLINE (syncing...)"
			}
		}
		limitStr := "unlimited"
		if st.CacheMaxBytes > 0 {
			limitStr = formatBytes(st.CacheMaxBytes)
		}
		fmt.Printf("ODmount %s [%s]\n", st.Version, mode)
		fmt.Printf("  Remote:     %s\n", st.Remote)
		fmt.Printf("  Mountpoint: %s\n", st.MountPoint)
		fmt.Printf("  Cache Dir:  %s\n", st.CacheDir)
		fmt.Printf("  Cache Unpinned: %s / %s (%s dirty)\n",
			formatBytes(st.CacheUnpinnedBytes), limitStr, formatBytes(st.CacheDirtyBytes))
		fmt.Printf("  Cache Pinned:   %s (on top of cap; total %s, %d blobs)\n",
			formatBytes(st.CachePinnedBytes), formatBytes(st.CacheUsedBytes), st.CachedBlobCount)
		if st.OverQuotaWarning {
			fmt.Printf("  Warning:        Unsynced/local unpinned files exceed max-cache-size (never evicted)\n")
		}
		fmt.Printf("  Uploads:    %d active, %d queued in writeback\n", st.ActiveUploads, st.QueuedUploads)
		for _, u := range st.Uploads {
			pct := int64(0)
			if u.TotalBytes > 0 {
				pct = (u.UploadedBytes * 100) / u.TotalBytes
			}
			fmt.Printf("    ↑ %s (%s / %s, %d%%)\n", u.Path, formatBytes(u.UploadedBytes), formatBytes(u.TotalBytes), pct)
		}
		fmt.Printf("  Downloads:  %d active, %d pending pin hydrations\n", st.ActiveDownloads, st.PendingPinJobs)
		for _, d := range st.Downloads {
			pct := int64(0)
			if d.TotalBytes > 0 {
				pct = min(100, (d.DownloadedBytes*100)/d.TotalBytes)
			}
			fmt.Printf("    ↓ %s (%s / %s, %d%%)\n", d.Path, formatBytes(d.DownloadedBytes), formatBytes(d.TotalBytes), pct)
		}
		if st.RemoteTrashCount > 0 {
			fmt.Printf("  Trash Refs: %d remote recycle-bin item(s)\n", st.RemoteTrashCount)
		}
		if st.ConflictCount > 0 {
			fmt.Printf("  Conflicts:  %d unresolved sync conflict(s):\n", st.ConflictCount)
			for _, c := range st.Conflicts {
				fmt.Printf("    ! %s -> %s (id: %s)\n", c.OriginalPath, c.ConflictPath, c.ID)
			}
		}
		if !st.LastDeltaSync.IsZero() {
			fmt.Printf("  Last Sync:  %s\n", st.LastDeltaSync.Local().Format(time.RFC3339))
		}
		if st.WebUIURL != "" {
			fmt.Printf("  Web UI:     %s\n", st.WebUIURL)
		}

	case "ls":
		rel := ""
		if len(args) > 0 {
			rel = args[0]
		}
		entries, err := client.ListEntries(ctx, rel)
		must(err)
		for _, e := range entries {
			kind := "FILE"
			sizeStr := fmt.Sprintf("%10s", formatBytes(e.Size))
			if e.IsDir {
				kind = "DIR "
				sizeStr = "         -"
			}
			stateStr := string(e.Hydration)
			if e.Hydration == ipc.StateUploading && e.Size > 0 {
				pct := min(100, (e.UploadedBytes*100)/e.Size)
				stateStr = fmt.Sprintf("upload(%d%%)", pct)
			} else if e.Hydration == ipc.StateDownloading && e.Size > 0 {
				pct := min(100, (e.DownloadedBytes*100)/e.Size)
				stateStr = fmt.Sprintf("download(%d%%)", pct)
			}
			if e.Conflict {
				stateStr += ",conflict"
			}
			fmt.Printf("%s  %-10s  %-14s  %s  %s\n", kind, e.Pin, stateStr, sizeStr, e.Name)
		}

	case "pin":
		requireArg(args, "odmnt pin <path>")
		must(client.Pin(ctx, args[0], true))
		fmt.Printf("Pinned: %s\n", args[0])

	case "unpin":
		requireArg(args, "odmnt unpin <path>")
		must(client.Unpin(ctx, args[0], true))
		fmt.Printf("Unpinned: %s\n", args[0])

	case "evict":
		requireArg(args, "odmnt evict <path>")
		res, err := client.Evict(ctx, args[0], true)
		must(err)
		fmt.Printf("Evicted local cache for %s (freed %s)\n", args[0], formatBytes(res.FreedBytes))

	case "sync":
		must(client.Sync(ctx))
		fmt.Println("Delta sync complete.")

	case "conflicts":
		conflicts, err := client.ListConflicts(ctx)
		must(err)
		if len(conflicts) == 0 {
			fmt.Println("No unresolved sync conflicts.")
			return
		}
		for _, c := range conflicts {
			fmt.Printf("%s  %s -> %s  (%s)\n", c.ID, c.OriginalPath, c.ConflictPath, c.DetectedAt.Local().Format(time.RFC3339))
		}

	case "resolve":
		requireArg(args, "odmnt resolve <conflict-id-or-path>")
		must(client.ResolveConflict(ctx, args[0]))
		fmt.Printf("Resolved conflict: %s\n", args[0])

	case "dump":
		fs := flag.NewFlagSet("dump", flag.ExitOnError)
		offlineOnly := fs.Bool("offline-only", false, "Export only locally cached blobs without network calls")
		sourcePath := fs.String("source", "/", "Remote subtree or mounted path to export")
		_ = fs.Parse(args)
		if fs.NArg() < 1 {
			fmt.Fprintln(os.Stderr, "Usage: odmnt dump [--offline-only] [--source /] <target-dir>")
			os.Exit(1)
		}
		res, err := client.Dump(ctx, ipc.DumpRequest{
			SourcePath:  *sourcePath,
			TargetDir:   fs.Arg(0),
			OfflineOnly: *offlineOnly,
		})
		must(err)
		fmt.Printf("Dump complete: %d from cache, %d from cloud, %d skipped offline (%s written)\n",
			res.FilesExportedFromCache, res.FilesExportedFromRemote, res.FilesSkippedOffline, formatBytes(res.BytesWritten))

	case "prune-remote":
		fs := flag.NewFlagSet("prune-remote", flag.ExitOnError)
		apply := fs.Bool("apply", false, "Delete matching remote copies from OneDrive (default is dry-run)")
		includeUncached := fs.Bool("include-uncached", false, "Also delete remote-only files that have no local cached copy")
		detach := fs.Bool("detach", false, "Download uncached remote files into local cache before deleting remote copies")
		only := fs.String("only", "all", "Filter by reason: all, ignored, or root")
		_ = fs.Parse(args)
		rel := ""
		if fs.NArg() > 0 {
			rel = fs.Arg(0)
		}
		res, err := client.PruneRemoteStream(ctx, ipc.PruneRemoteRequest{
			Path:            rel,
			Only:            *only,
			IncludeUncached: *includeUncached,
			Detach:          *detach,
			Apply:           *apply,
		}, func(ev ipc.PruneRemoteEvent) {
			it := ev.Item
			kind := "FILE"
			if it.IsDir {
				kind = "DIR "
			}
			cacheState := "uncached"
			if it.Cached {
				cacheState = "cached"
			}
			line := fmt.Sprintf("  [%d/%d] [%s] %s (%s, %s, %s) %s", ev.Done, ev.Total, it.Action, kind, it.Reason, cacheState, formatBytes(it.Size), it.Path)
			if it.Error != "" {
				line += " - " + it.Error
			}
			fmt.Println(line)
		})
		must(err)
		if !res.Applied {
			fmt.Printf("Dry-run: %d remote item(s) matched (%s; %d cached, %d uncached, %d skipped uncached). Re-run with --apply to delete.\n",
				res.MatchedCount, formatBytes(res.MatchedBytes), res.CachedCount, res.UncachedCount, res.SkippedUncached)
		} else {
			fmt.Printf("Pruned remote: %d file(s) deleted, %d dir(s) deleted, %d downloaded, %d kept local, %d skipped uncached, %d error(s).\n",
				res.DeletedFiles, res.DeletedDirs, res.HydratedFiles, res.KeptLocalFiles, res.SkippedUncached, res.ErrorCount)
		}

	case "ui":
		if len(args) > 0 {
			if args[0] == "stop" && len(args) == 1 {
				must(client.StopUI(ctx))
				fmt.Println("ODmount Web UI stopped.")
				return
			}
			fmt.Fprintln(os.Stderr, "Usage: odmnt ui [stop]")
			os.Exit(1)
		}
		res, err := client.StartUI(ctx)
		must(err)
		fmt.Printf("ODmount Web UI: %s\n", res.URL)
		_ = exec.Command("xdg-open", res.URL).Start()

	case "profile":
		runProfileCommand(ctx, client, args)

	case "setup":
		daemonBin, err := findDaemonBinary()
		must(err)
		cmdExec := exec.Command(daemonBin, append([]string{"setup"}, args...)...)
		cmdExec.Stdin = os.Stdin
		cmdExec.Stdout = os.Stdout
		cmdExec.Stderr = os.Stderr
		cmdExec.Env = os.Environ()
		if err := cmdExec.Run(); err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				os.Exit(exitErr.ExitCode())
			}
			must(err)
		}
		if !containsHelpFlag(args) {
			syncCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_ = client.Sync(syncCtx)
			cancel()
		}

	case "help", "--help", "-h":
		printUsage()

	default:
		fmt.Fprintf(os.Stderr, "Unknown subcommand %q\n\n", cmd)
		printUsage()
		os.Exit(1)
	}
}

func formatBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}

func findDaemonBinary() (string, error) {
	if exe, err := os.Executable(); err == nil {
		if path, ok := findDaemonBinaryFrom(exe); ok {
			return path, nil
		}
	}
	if path, err := exec.LookPath("odmntd"); err == nil {
		return path, nil
	}
	return "", errors.New("odmntd binary not found next to odmnt or in PATH (install odmntd or run 'odmntd setup' directly)")
}

func findDaemonBinaryFrom(exePath string) (string, bool) {
	candidate := filepath.Join(filepath.Dir(exePath), "odmntd")
	st, err := os.Stat(candidate)
	if err != nil || st.IsDir() {
		return "", false
	}
	if st.Mode()&0o111 == 0 {
		return "", false
	}
	return candidate, true
}

func containsHelpFlag(args []string) bool {
	for _, a := range args {
		if a == "-h" || a == "--help" || a == "-help" {
			return true
		}
	}
	return false
}

func printUsage() {
	fmt.Println(`ODmount CLI (odmnt)

Usage:
  odmnt setup [--reconnect] [name]          Configure or re-authenticate a OneDrive remote
  odmnt status                              Show mount, cache, and connection status
  odmnt ls [path]                           List pin and cache state of entries
  odmnt pin <path>                          Pin file or folder recursively & hydrate
  odmnt unpin <path>                        Remove pin rule from file or folder
  odmnt evict <path>                        Free local cache space immediately
  odmnt sync                                Trigger immediate OneDrive /delta sync
  odmnt conflicts                           List unresolved sync conflict copies
  odmnt resolve <id-or-path>                Dismiss a resolved sync conflict notice
  odmnt dump [--offline-only] <target-dir>  Export clean directory tree
  odmnt prune-remote [--apply] [--detach|--include-uncached] [--only all|ignored|root] [path]
                                            Preview or delete remote copies of unsynced files
  odmnt ui [stop]                           Start & open local browser GUI (or stop it)
  odmnt profile <subcommand>                Capture CPU/heap/block/mutex + FUSE/SQLite latency profiles
  odmnt version                             Show CLI version`)
}

func requireArg(args []string, usage string) {
	if len(args) < 1 {
		fmt.Fprintf(os.Stderr, "Usage: %s\n", usage)
		os.Exit(1)
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}
