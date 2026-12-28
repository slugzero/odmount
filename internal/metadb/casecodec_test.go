package metadb

import (
	"strings"
	"testing"
)

func TestCaseCodecRoundTrip(t *testing.T) {
	cases := []struct {
		name      string
		localName string
		isDir     bool
		wantExt   string
	}{
		{name: "file with ext", localName: "4C.xml", isDir: false, wantExt: ".xml"},
		{name: "file lowercase", localName: "4c.xml", isDir: false, wantExt: ".xml"},
		{name: "extensionless file", localName: "makefile", isDir: false, wantExt: ""},
		{name: "dotfile", localName: ".bashrc", isDir: false, wantExt: ""},
		{name: "symlink", localName: "Foo.rclonelink", isDir: false, wantExt: ".rclonelink"},
		{name: "symlink with ext", localName: "Bar.txt.rclonelink", isDir: false, wantExt: ".txt.rclonelink"},
		{name: "dir plain", localName: "Res", isDir: true, wantExt: ""},
		{name: "dir with dot", localName: "v1.0", isDir: true, wantExt: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc := EncodeCaseSegment(tc.localName, tc.isDir)
			if enc == tc.localName {
				t.Fatalf("expected encoded name to differ from %q", tc.localName)
			}
			if !strings.Contains(enc, caseTagPrefix) {
				t.Fatalf("expected %q to contain %q", enc, caseTagPrefix)
			}
			if tc.wantExt != "" && !strings.HasSuffix(enc, tc.wantExt) {
				t.Fatalf("expected %q to preserve suffix %q", enc, tc.wantExt)
			}
			if tc.isDir && !strings.Contains(enc, tc.localName+caseTagPrefix) {
				t.Fatalf("expected dir encoding %q to append tag after %q", enc, tc.localName)
			}
			dec, ok := DecodeCaseSegment(enc)
			if !ok || dec != tc.localName {
				t.Fatalf("DecodeCaseSegment(%q) = (%q, %v), want (%q, true)", enc, dec, ok, tc.localName)
			}
		})
	}

	// Distinct casing produces distinct hashes.
	if EncodeCaseSegment("4c.xml", false) == EncodeCaseSegment("4C.xml", false) {
		t.Fatalf("expected distinct encodings for 4c.xml and 4C.xml")
	}
}

func TestCaseCodecFalsePositiveResistance(t *testing.T) {
	inputs := []string{
		"report.odmnt-case-000000.pdf",
		"report.odmnt-case-ZZZZZZ.pdf",
		"report.odmnt-case-abc.pdf",
		".odmnt-case-123456",
		"normal.txt",
	}
	for _, in := range inputs {
		got, ok := DecodeCaseSegment(in)
		if ok || got != in {
			t.Fatalf("DecodeCaseSegment(%q) = (%q, %v), expected unchanged", in, got, ok)
		}
	}
}

func TestDecodeRemotePathNested(t *testing.T) {
	dirEnc := EncodeCaseSegment("Res", true)
	fileEnc := EncodeCaseSegment("4C.xml", false)
	raw := "Projekte/" + dirEnc + "/" + fileEnc
	want := "Projekte/Res/4C.xml"
	if got := DecodeRemotePath(raw); got != want {
		t.Fatalf("DecodeRemotePath(%q) = %q, want %q", raw, got, want)
	}
	if got := DecodeRemotePath("Projekte/res/4c.xml"); got != "Projekte/res/4c.xml" {
		t.Fatalf("expected fast path unchanged, got %q", got)
	}
}
