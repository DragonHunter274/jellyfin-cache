package cache

import (
	"testing"
	"time"

	"jellyfin-cache/backend"
)

func newDirMtimeManager(t *testing.T) *Manager {
	t.Helper()
	return &Manager{
		db:        openTestDB(t),
		dirCache:  make(map[string]dirCacheEntry),
		knownDirs: make(map[string]bool),
		dirMtime:  make(map[string]time.Time),
		startTime: time.Unix(1_000_000, 0),
	}
}

func storeDir(m *Manager, dir string, infos []backend.Info) {
	m.dirMu.Lock()
	m.storeDirCacheLocked(dir, infos)
	m.dirMu.Unlock()
}

// Linux NFS clients restart READDIR whenever the directory mtime changes, so
// it must stay put across repeated Stat calls and identical refreshes.
func TestDirModTime_StableUntilListingChanges(t *testing.T) {
	m := newDirMtimeManager(t)

	if got := m.DirModTime("shows"); !got.Equal(m.startTime) {
		t.Fatalf("unlisted dir: got %v, want startTime %v", got, m.startTime)
	}

	newest := time.Unix(2_000_000, 0)
	infos := []backend.Info{
		{Path: "shows/a.mkv", Name: "a.mkv", ModTime: time.Unix(1_500_000, 0)},
		{Path: "shows/b.mkv", Name: "b.mkv", ModTime: newest},
	}
	storeDir(m, "shows", infos)
	first := m.DirModTime("shows")
	if !first.Equal(newest) {
		t.Fatalf("first listing: got %v, want newest entry %v", first, newest)
	}
	if again := m.DirModTime("shows"); !again.Equal(first) {
		t.Fatalf("repeated DirModTime changed: %v → %v", first, again)
	}

	// Background refresh with the same entries must not move the mtime.
	storeDir(m, "shows", append([]backend.Info(nil), infos...))
	if got := m.DirModTime("shows"); !got.Equal(first) {
		t.Fatalf("identical refresh changed mtime: %v → %v", first, got)
	}

	// A new entry must move it so clients notice.
	storeDir(m, "shows", append(infos, backend.Info{Path: "shows/c.mkv", Name: "c.mkv"}))
	if got := m.DirModTime("shows"); !got.After(first) {
		t.Fatalf("changed listing did not bump mtime: %v → %v", first, got)
	}
}

func TestDirModTime_InvalidateBumps(t *testing.T) {
	m := newDirMtimeManager(t)
	storeDir(m, "shows", []backend.Info{{Path: "shows/a.mkv", Name: "a.mkv", ModTime: time.Unix(1_500_000, 0)}})
	before := m.DirModTime("shows")

	m.invalidateDirCache("shows/new.mkv")
	if got := m.DirModTime("shows"); !got.After(before) {
		t.Fatalf("invalidate did not bump mtime: %v → %v", before, got)
	}
}
