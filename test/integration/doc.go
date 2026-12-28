// Package integration contains end-to-end FUSE mount tests (using /dev/fuse
// in t.TempDir()) verifying cold offline startup, pin hydration, LRU eviction
// immunity, runtime online/offline transitions, and odmnt dump exports.
package integration
