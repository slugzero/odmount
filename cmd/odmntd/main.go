package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/rclone/rclone/fs"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/control"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/mount"
	"github.com/SlugZero/odmount/internal/pinfs"
	"github.com/SlugZero/odmount/internal/profiler"
	"github.com/SlugZero/odmount/internal/setup"
	"github.com/SlugZero/odmount/internal/syncer"
	"github.com/SlugZero/odmount/pkg/ipc"
)

var version = "0.1.0"

func main() {
	if len(os.Args) > 1 && os.Args[1] == "setup" {
		if err := runSetupSubcommand(os.Args[2:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	var (
		remote         = flag.String("remote", "onedrive:", "Rclone remote specification from rclone.conf (e.g. 'onedrive:' or 'onedrive:Subdir')")
		mountPoint     = flag.String("mount", defaultMountDir(), "Target FUSE mount directory")
		volName        = flag.String("volname", "", "Custom display label for file managers via virtual .xdg-volume-info (default: '<remote> (<OneDrive account>)')")
		cacheDir       = flag.String("cache-dir", defaultCacheDir(), "Dedicated opaque local blob cache directory")
		dbPath         = flag.String("db-path", defaultDBPath(), "SQLite metadata database path")
		socketPath     = flag.String("socket", ipc.DefaultSocketPath(), "Unix Domain Socket path for odmnt CLI & Web UI")
		maxCacheSize   = flag.String("max-cache-size", "20G", "Maximum disk quota for unpinned cached blobs (0 = unlimited)")
		transfers      = flag.Int("transfers", pinfs.DefaultUploadWorkers, "Number of parallel background file uploads and pin hydration downloads")
		writeBack      = flag.Duration("write-back", mount.DefaultWriteBack, "Delay after close() before uploading staged writes to OneDrive")
		trashRetention = flag.Duration("trash-retention", 0, "Remote recycle-bin retention for trashed items (0 = auto: 30d Personal, 93d Business)")
		pollInterval   = flag.Duration("poll-interval", 30*time.Second, "Background OneDrive /delta polling interval")
		uiAddr         = flag.String("ui-listen", "127.0.0.1:8765", "Localhost address for on-demand browser GUI started by 'odmnt ui' (empty disables TCP UI)")
		logLevelStr    = flag.String("log-level", "info", "Console log verbosity: debug, info, warn, error (file paths logged at debug only)")
		allowOther     = flag.Bool("allow-other", false, "Allow other OS users to access the FUSE mount (note: default 0755/0644 modes expose files read-only; run chmod 700 on the mount root to restrict)")
		defaultUID     = flag.Int("uid", -1, "Default owner UID for mounted files (-1 = daemon user UID; set e.g. 1000 when mounting as root with --allow-other)")
		defaultGID     = flag.Int("gid", -1, "Default group GID for mounted files (-1 = daemon user GID; set e.g. 1000 when mounting as root with --allow-other)")
		syncRootFiles  = flag.Bool("sync-root-files", false, "Upload root-owned (UID 0) files and folders to OneDrive (default false keeps them local-only)")
		debugFUSE      = flag.Bool("debug-fuse", false, "Enable verbose FUSE kernel debug logging")
		showVersion    = flag.Bool("version", false, "Print version and exit")
	)
	flag.Parse()

	if *showVersion {
		fmt.Printf("odmntd %s\n", version)
		return
	}

	lvl, err := parseLogLevel(*logLevelStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(2)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
	if err := run(logger, *remote, *mountPoint, *volName, *cacheDir, *dbPath, *socketPath, *maxCacheSize, *transfers, *writeBack, *trashRetention, *pollInterval, *uiAddr, *allowOther, *defaultUID, *defaultGID, *syncRootFiles, *debugFUSE); err != nil {
		logger.Error("odmntd exited with error", "err", err)
		os.Exit(1)
	}
}

func runSetupSubcommand(args []string) error {
	fset := flag.NewFlagSet("setup", flag.ContinueOnError)
	reconnect := fset.Bool("reconnect", false, "Re-authenticate an existing OneDrive remote")
	force := fset.Bool("force", false, "Overwrite an existing remote with the same name")
	headless := fset.Bool("headless", false, "Authenticate on a headless machine without a local browser (paste redirect URL from another device)")
	region := fset.String("region", "", "OneDrive cloud region: global, us, de, cn (default: global)")
	fset.Usage = func() {
		fmt.Fprintf(fset.Output(), `Usage:
  odmnt setup [flags] [remote-name]
  odmntd setup [flags] [remote-name]

Interactively configures or re-authenticates a OneDrive remote in rclone.conf
without installing the rclone CLI separately (default remote name: onedrive).

Flags:
`)
		fset.PrintDefaults()
	}
	if err := fset.Parse(args); err != nil {
		return err
	}
	if fset.NArg() > 1 {
		fset.Usage()
		return fmt.Errorf("expected at most one remote name argument, got %d", fset.NArg())
	}
	rawName := "onedrive"
	if fset.NArg() == 1 {
		rawName = fset.Arg(0)
	}
	name, err := setup.NormalizeRemoteName(rawName)
	if err != nil {
		return err
	}

	if *reconnect {
		fmt.Printf("Re-authenticating OneDrive remote %q...\n", name)
	} else {
		fmt.Printf("Configuring OneDrive remote %q (Personal, Business, or SharePoint)...\n", name)
	}
	// Do not trap SIGINT during interactive setup so Ctrl+C exits immediately
	// instead of looping inside Rclone's ReadLine prompt.
	cfgPath, err := setup.Run(context.Background(), setup.Options{
		RemoteName: name,
		Region:     *region,
		Reconnect:  *reconnect,
		Force:      *force,
		Headless:   *headless,
	})
	if err != nil {
		return err
	}
	fmt.Printf("Saved OneDrive remote %q to %s\n", name, cfgPath)
	fmt.Printf("Start the daemon with: odmntd --remote %s: --mount ~/OneDrive\n", name)
	return nil
}

func run(
	logger *slog.Logger,
	rawRemote, mountPoint, volName, cacheDir, dbPath, socketPath, maxCacheSize string,
	transfers int,
	writeBack, trashRetention, pollInterval time.Duration,
	uiAddr string,
	allowOther bool,
	defaultUID, defaultGID int,
	syncRootFiles, debugFUSE bool,
) error {
	remoteSpec := syncer.NormalizeRemoteSpec(rawRemote)

	resolvedUID := os.Getuid()
	if defaultUID >= 0 {
		resolvedUID = defaultUID
	}
	resolvedGID := os.Getgid()
	if defaultGID >= 0 {
		resolvedGID = defaultGID
	}
	if resolvedUID < 0 || resolvedGID < 0 {
		return fmt.Errorf("invalid --uid (%d) or --gid (%d)", resolvedUID, resolvedGID)
	}
	if resolvedUID == 0 && !syncRootFiles {
		logger.Warn("default mount UID is 0 (root) while --sync-root-files=false: root-owned files remain local-only; pass --uid <user-uid> or --sync-root-files to upload")
	}

	var quotaSuffix fs.SizeSuffix
	if err := quotaSuffix.Set(maxCacheSize); err != nil {
		return fmt.Errorf("invalid --max-cache-size %q: %w", maxCacheSize, err)
	}

	// Keep signal trap active throughout shutdown so a second Ctrl+C during writeback
	// flush does not hard-kill the daemon before fusermount3 detaches the mountpoint.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	go func() {
		select {
		case sig := <-sigCh:
			logger.Info("received shutdown signal, unmounting cleanly", "signal", sig.String())
			cancel()
		case <-ctx.Done():
		}
	}()

	// 1. Open local SQLite metadata store & opaque blob cache (zero network calls!)
	prof := profiler.New()
	defer prof.Close()

	rawStore, err := metadb.OpenSQLite(dbPath)
	if err != nil {
		return fmt.Errorf("open metadata DB %q: %w", dbPath, err)
	}
	defer rawStore.Close()
	prof.SetDBPoolStatsFunc(rawStore.DBPoolStats)
	prof.SetReadCacheStatsFunc(func() ipc.ProfileReadCacheStats {
		rc := rawStore.ReadCacheStats()
		return ipc.ProfileReadCacheStats{
			HitsDelta:             rc.Hits,
			MissesDelta:           rc.Misses,
			InvalidationsDelta:    rc.Invalidations,
			DirWarmQueriesDelta:   rc.DirWarmQueries,
			DirWarmCoalescedDelta: rc.DirWarmCoalesced,
		}
	})
	store := metadb.WrapProfiled(rawStore, prof)

	cacheMgr, err := blobcache.NewManager(cacheDir, store, int64(quotaSuffix))
	if err != nil {
		return fmt.Errorf("initialize opaque blob cache %q: %w", cacheDir, err)
	}

	var ctrlSrv *control.Server
	notifyUI := func() {
		if ctrlSrv != nil {
			ctrlSrv.NotifyStateChanged()
		}
	}
	pfsCtx, pfsCancel := context.WithCancel(context.Background())
	defer pfsCancel()
	pfs, err := pinfs.New(pfsCtx, pinfs.Config{
		Name:           remoteSpec,
		Store:          store,
		Cache:          cacheMgr,
		Online:         false,
		WriteBack:      writeBack,
		TrashRetention: trashRetention,
		UploadWorkers:  transfers,
		DefaultUID:     uint32(resolvedUID),
		DefaultGID:     uint32(resolvedGID),
		HasExplicitIDs: true,
		AllowOther:     allowOther,
		SyncRootFiles:  syncRootFiles,
		Logger:         logger,
		OnOnlineChange: func(online bool) {
			logger.Info("connectivity state changed", "online", online)
			notifyUI()
		},
		OnTransferUpdate: notifyUI,
	})
	if err != nil {
		return fmt.Errorf("initialize pinfs: %w", err)
	}
	defer pfs.Shutdown()

	// 2. Start Unix Domain Socket IPC & embedded localhost Web UI immediately so
	// status and local browsing work even before initial sync completes.
	ctrlSrv = control.NewServer(control.Config{
		Version:    version,
		Remote:     remoteSpec,
		MountPoint: mountPoint,
		CacheDir:   cacheDir,
		SocketPath: socketPath,
		UIAddr:     uiAddr,
		PinFS:      pfs,
		Profiler:   prof,
	}, logger)
	ctrlErrCh := make(chan error, 1)
	go func() {
		ctrlErrCh <- ctrlSrv.Run(ctx)
	}()

	// 3. Start lazy OneDrive connector & persistent /delta syncer on a separate lifecycle
	// context so MountedFS.Unmount() can flush pending writes before upstream disconnects.
	syncCtx, syncCancel := context.WithCancel(context.Background())
	_, _, subPath, _, _ := fs.ParseRemote(remoteSpec)
	connector := syncer.NewRcloneConnector(remoteSpec)
	connector.Logger = logger
	syncer.InstallRcloneThrottleLogger(logger)
	sy := syncer.New(syncer.Config{
		PinFS:         pfs,
		Connector:     connector,
		PollInterval:  pollInterval,
		RootSubpath:   subPath,
		Logger:        logger,
		OnStateChange: notifyUI,
	})
	syncerDone := make(chan struct{})
	syncerStarted := false
	defer func() {
		syncCancel()
		if syncerStarted {
			<-syncerDone
		}
	}()

	if ctx.Err() != nil {
		<-ctrlErrCh
		return nil
	}

	// 4. Mount FUSE immediately BEFORE any network request (Instant Offline Boot Invariant!)
	logger.Info("mounting FUSE filesystem (reloading any pending staged writes)...", "mount", mountPoint)
	mounted, err := mount.Mount(pfsCtx, pfs, mount.Options{
		MountPoint: mountPoint,
		VolumeName: volName,
		AllowOther: allowOther,
		WriteBack:  writeBack,
		DebugFUSE:  debugFUSE,
		Profiler:   prof,
	})
	if err != nil {
		cancel()
		<-ctrlErrCh
		return fmt.Errorf("mount FUSE filesystem at %q: %w", mountPoint, err)
	}
	defer func() {
		logger.Info("unmounting FUSE filesystem", "mount", mountPoint)
		if err := mounted.Unmount(); err != nil {
			logger.Warn("unmount returned warning", "err", err)
		}
	}()
	logger.Info("FUSE filesystem mounted (instant offline-ready)", "mount", mountPoint)

	ctrlSrv.SetSyncer(sy)
	syncerStarted = true
	go func() {
		defer close(syncerDone)
		_ = sy.Run(syncCtx) // stops cleanly after unmount flush cancels syncCtx
	}()

	logger.Info("odmntd ready",
		"version", version,
		"remote", remoteSpec,
		"mount", mountPoint,
		"cache_dir", cacheDir,
		"db_path", dbPath,
		"max_cache_size", quotaSuffix.String(),
		"transfers", transfers,
		"socket", socketPath,
	)

	if err := <-ctrlErrCh; err != nil {
		return fmt.Errorf("control server: %w", err)
	}
	return nil
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info", "":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("invalid --log-level %q (expected debug, info, warn, or error)", raw)
	}
}

func defaultMountDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, "OneDrive")
}

func defaultCacheDir() string {
	if d := os.Getenv("XDG_CACHE_HOME"); d != "" {
		return filepath.Join(d, "odmnt")
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".cache", "odmnt")
}

func defaultDBPath() string {
	if d := os.Getenv("XDG_DATA_HOME"); d != "" {
		return filepath.Join(d, "odmnt", "meta.db")
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "odmnt", "meta.db")
}
