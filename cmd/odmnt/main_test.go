package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFindDaemonBinaryFrom(t *testing.T) {
	dir := t.TempDir()
	exePath := filepath.Join(dir, "odmnt")
	daemonPath := filepath.Join(dir, "odmntd")

	if _, ok := findDaemonBinaryFrom(exePath); ok {
		t.Fatal("expected false when sibling odmntd does not exist")
	}

	if err := os.WriteFile(daemonPath, []byte("#!/bin/sh\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, ok := findDaemonBinaryFrom(exePath); ok {
		t.Fatal("expected false when sibling odmntd is not executable")
	}

	if err := os.Chmod(daemonPath, 0o755); err != nil {
		t.Fatal(err)
	}
	got, ok := findDaemonBinaryFrom(exePath)
	if !ok || got != daemonPath {
		t.Fatalf("findDaemonBinaryFrom(%q) = %q, %v; want %q, true", exePath, got, ok, daemonPath)
	}
}
