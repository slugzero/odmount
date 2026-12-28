package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func makeTestTarGz(t *testing.T, name string, content []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)
	if err := tw.WriteHeader(&tar.Header{
		Name: name,
		Mode: 0o600,
		Size: int64(len(content)),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestCreateDefaultProfileOutDirUniqueAndPrivate(t *testing.T) {
	dir1, err := createDefaultProfileOutDir()
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir1)

	dir2, err := createDefaultProfileOutDir()
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir2)

	if dir1 == dir2 {
		t.Fatalf("expected unique random temp dirs, both were %q", dir1)
	}
	fi, err := os.Lstat(dir1)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o700 {
		t.Fatalf("expected mode 0700 on %q, got %o", dir1, fi.Mode().Perm())
	}
}

func TestExtractTarGzRejectsSymlinkOutDirAndTargetFile(t *testing.T) {
	tmp := t.TempDir()
	bundle := makeTestTarGz(t, "metrics.json", []byte(`{}`))

	// 1. Reject symlinked output directory.
	realDir := filepath.Join(tmp, "real")
	if err := os.Mkdir(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(tmp, "linkdir")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	if err := extractTarGz(bundle, linkDir); err == nil || !strings.Contains(err.Error(), "real directory") {
		t.Fatalf("expected symlink outDir rejection, got %v", err)
	}

	// 2. Reject pre-existing symlink inside output directory (O_NOFOLLOW).
	outDir := filepath.Join(tmp, "out")
	if err := os.Mkdir(outDir, 0o700); err != nil {
		t.Fatal(err)
	}
	victim := filepath.Join(tmp, "victim.txt")
	if err := os.WriteFile(victim, []byte("untouched"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(victim, filepath.Join(outDir, "metrics.json")); err != nil {
		t.Fatal(err)
	}
	if err := extractTarGz(bundle, outDir); err == nil {
		t.Fatalf("expected O_NOFOLLOW error when archive entry matches pre-existing symlink")
	}
	got, err := os.ReadFile(victim)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "untouched" {
		t.Fatalf("victim file was overwritten: %q", string(got))
	}
}
