// Package syncer manages background connectivity to rclone/backend/onedrive
// and runs incremental Microsoft Graph /delta synchronization.
//
// Responsibilities (Milestone 3):
//   - Initialize the upstream OneDrive remote asynchronously so FUSE mounting
//     never blocks without network access.
//   - Persist the Graph deltaLink in internal/metadb across restarts.
//   - Push ChangeNotify events to rclone/vfs on remote updates and enqueue
//     modified files under pinned paths for background re-hydration.
package syncer
