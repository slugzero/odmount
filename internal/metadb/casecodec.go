package metadb

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
	"strings"
)

const (
	caseTagPrefix = ".odmnt-case-"
	caseTagHexLen = 6
)

func caseHash6(localName string) string {
	sum := sha256.Sum256([]byte(localName))
	return hex.EncodeToString(sum[:3])
}

func isLowerHex(s string) bool {
	if len(s) != caseTagHexLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// EncodeCaseSegment appends a deterministic self-describing case-collision tag
// (".odmnt-case-<6hex>") to localName so case-colliding siblings can coexist on
// case-insensitive OneDrive without a sidecar mapping file.
func EncodeCaseSegment(localName string, isDir bool) string {
	if localName == "" {
		return ""
	}
	hash := caseHash6(localName)
	tag := caseTagPrefix + hash

	if isDir {
		return localName + tag
	}

	linkSuffix := ""
	base := localName
	if strings.HasSuffix(base, rclonelinkSuffix) && len(base) > len(rclonelinkSuffix) {
		linkSuffix = rclonelinkSuffix
		base = base[:len(base)-len(rclonelinkSuffix)]
	}

	ext := path.Ext(base)
	stem := base[:len(base)-len(ext)]
	// Treat dotfiles such as ".bashrc" as extensionless so the tag goes at the end.
	if stem == "" {
		stem = base
		ext = ""
	}
	return stem + tag + ext + linkSuffix
}

// DecodeCaseSegment strips a valid ".odmnt-case-<6hex>" tag from remoteName when
// its checksum matches sha256(decodedLocalName)[:3]. Non-matching names are returned unchanged.
func DecodeCaseSegment(remoteName string) (localName string, wasEncoded bool) {
	if !strings.Contains(remoteName, caseTagPrefix) {
		return remoteName, false
	}

	linkSuffix := ""
	base := remoteName
	if strings.HasSuffix(base, rclonelinkSuffix) && len(base) > len(rclonelinkSuffix) {
		linkSuffix = rclonelinkSuffix
		base = base[:len(base)-len(rclonelinkSuffix)]
	}

	idx := strings.LastIndex(base, caseTagPrefix)
	if idx < 0 {
		return remoteName, false
	}
	hexStart := idx + len(caseTagPrefix)
	hexEnd := hexStart + caseTagHexLen
	if hexEnd > len(base) {
		return remoteName, false
	}
	tagHex := base[hexStart:hexEnd]
	if !isLowerHex(tagHex) {
		return remoteName, false
	}

	candidate := base[:idx] + base[hexEnd:] + linkSuffix
	if candidate == "" || caseHash6(candidate) != tagHex {
		return remoteName, false
	}
	return candidate, true
}

// DecodeRemotePath normalizes remotePath and decodes any valid ".odmnt-case-<6hex>"
// path segments back to their exact case-sensitive local names.
func DecodeRemotePath(remotePath string) string {
	if !strings.Contains(remotePath, caseTagPrefix) {
		return NormalizePath(remotePath)
	}
	norm := NormalizePath(remotePath)
	if norm == "" {
		return ""
	}
	parts := strings.Split(norm, "/")
	changed := false
	for i, seg := range parts {
		if decoded, ok := DecodeCaseSegment(seg); ok {
			parts[i] = decoded
			changed = true
		}
	}
	if !changed {
		return norm
	}
	return strings.Join(parts, "/")
}
