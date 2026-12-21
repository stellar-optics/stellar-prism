package stream

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type faultLeaseFile struct {
	*os.File
	failWrite error
	failSync  error
	synced    *bool
}

func (f *faultLeaseFile) Write(p []byte) (int, error) {
	if f.failWrite != nil {
		return 0, f.failWrite
	}
	return f.File.Write(p)
}

func (f *faultLeaseFile) Sync() error {
	if f.synced != nil {
		*f.synced = true
	}
	if f.failSync != nil {
		return f.failSync
	}
	return f.File.Sync()
}

type faultLeaseFS struct {
	base       osLeaseRecordFS
	failWrite  error
	failSync   error
	failRename error
	failDir    error

	fileSynced bool
	dirSynced  bool
	renamed    bool
}

func (fs *faultLeaseFS) CreateTemp(dir, pattern string) (leaseRecordFile, error) {
	f, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	return &faultLeaseFile{
		File:      f,
		failWrite: fs.failWrite,
		failSync:  fs.failSync,
		synced:    &fs.fileSynced,
	}, nil
}

func (fs *faultLeaseFS) Rename(oldpath, newpath string) error {
	fs.renamed = true
	if fs.failRename != nil {
		return fs.failRename
	}
	return fs.base.Rename(oldpath, newpath)
}

func (fs *faultLeaseFS) Remove(name string) error {
	return fs.base.Remove(name)
}

func (fs *faultLeaseFS) SyncDir(dir string) error {
	fs.dirSynced = true
	if fs.failDir != nil {
		return fs.failDir
	}
	return fs.base.SyncDir(dir)
}

// TestLeaseRecordWriteAtomicFaultInjection uses a fault-injecting filesystem
// seam to verify that lease record writes fsync the temp file, atomically
// rename over the record, fsync the directory, and leave the previous valid
// record completely intact (with no leftover temp files) if any step fails.
func TestLeaseRecordWriteAtomicFaultInjection(t *testing.T) {
	t.Parallel()

	errInjected := errors.New("injected disk fault")

	tests := []struct {
		name       string
		setupFS    func() *faultLeaseFS
		wantErr    bool
		wantSync   bool
		wantDir    bool
		wantIntact bool
	}{
		{
			name: "happy path syncs file, renames, and syncs dir",
			setupFS: func() *faultLeaseFS {
				return &faultLeaseFS{}
			},
			wantErr:    false,
			wantSync:   true,
			wantDir:    true,
			wantIntact: false,
		},
		{
			name: "write failure preserves prior record and cleans temp file",
			setupFS: func() *faultLeaseFS {
				return &faultLeaseFS{failWrite: errInjected}
			},
			wantErr:    true,
			wantSync:   false,
			wantDir:    false,
			wantIntact: true,
		},
		{
			name: "fsync failure preserves prior record and cleans temp file",
			setupFS: func() *faultLeaseFS {
				return &faultLeaseFS{failSync: errInjected}
			},
			wantErr:    true,
			wantSync:   true,
			wantDir:    false,
			wantIntact: true,
		},
		{
			name: "rename failure preserves prior record and cleans temp file",
			setupFS: func() *faultLeaseFS {
				return &faultLeaseFS{failRename: errInjected}
			},
			wantErr:    true,
			wantSync:   true,
			wantDir:    false,
			wantIntact: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			path := filepath.Join(dir, "prism.lock")
			e, err := NewLeaderElection(LeaderElectionOptions{
				Path:      path,
				Holder:    "leader-1",
				Heartbeat: 10 * time.Millisecond,
				TTL:       30 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("NewLeaderElection() error = %v", err)
			}
			defer func() { _ = e.Close() }()

			acquired, err := e.Acquire(context.Background())
			if err != nil || !acquired {
				t.Fatalf("Acquire() = %v, %v", acquired, err)
			}

			beforeBytes, err := os.ReadFile(leaseRecordPath(path))
			if err != nil {
				t.Fatalf("ReadFile(before) error = %v", err)
			}
			var beforeRec LeaseRecord
			if err := json.Unmarshal(beforeBytes, &beforeRec); err != nil {
				t.Fatalf("Unmarshal(before) error = %v", err)
			}

			ffs := tc.setupFS()
			e.recordFS = ffs

			_, renewErr := e.Renew(context.Background())
			if tc.wantErr && renewErr == nil {
				t.Fatal("Renew() error = nil, want injected error")
			}
			if !tc.wantErr && renewErr != nil {
				t.Fatalf("Renew() error = %v", renewErr)
			}
			if ffs.fileSynced != tc.wantSync {
				t.Errorf("fileSynced = %v, want %v", ffs.fileSynced, tc.wantSync)
			}
			if ffs.dirSynced != tc.wantDir {
				t.Errorf("dirSynced = %v, want %v", ffs.dirSynced, tc.wantDir)
			}

			// Verify record on disk is still valid JSON, and unchanged when faulted.
			afterBytes, err := os.ReadFile(leaseRecordPath(path))
			if err != nil {
				t.Fatalf("ReadFile(after) error = %v", err)
			}
			var afterRec LeaseRecord
			if err := json.Unmarshal(afterBytes, &afterRec); err != nil {
				t.Fatalf("Unmarshal(after) error = %v", err)
			}
			if tc.wantIntact && string(afterBytes) != string(beforeBytes) {
				t.Errorf("record was modified on fault:\nbefore: %s\nafter:  %s", beforeBytes, afterBytes)
			}

			// Verify no temporary files were left behind.
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatalf("ReadDir() error = %v", err)
			}
			for _, ent := range entries {
				if strings.Contains(ent.Name(), ".tmp-") {
					t.Errorf("leftover temp file %q found in lease directory", ent.Name())
				}
			}
		})
	}
}
