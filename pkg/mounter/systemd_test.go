package mounter

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSystemdUnitNames(t *testing.T) {
	tests := []struct {
		volumeID string
		want     []string
	}{
		{
			// kubelet's ID for an inline ephemeral volume
			volumeID: "csi-0123abcd",
			want:     []string{"geesefs-csi_2d0123abcd.service", "gcsfuse-csi_2d0123abcd.service"},
		},
		{
			// bucket/prefix ID of a provisioned volume
			volumeID: "bucket/pvc-1",
			want:     []string{"geesefs-bucket_2fpvc_2d1.service", "gcsfuse-bucket_2fpvc_2d1.service"},
		},
	}
	for _, tt := range tests {
		if got := systemdUnitNames(tt.volumeID); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("systemdUnitNames(%q) = %q, want %q", tt.volumeID, got, tt.want)
		}
	}
	if got, want := systemdUnitName(gcsfuseUnitPrefix, "csi-0123abcd"), "gcsfuse-csi_2d0123abcd.service"; got != want {
		t.Errorf("gcsfuse unit = %q, want %q", got, want)
	}
	if got, want := systemdUnitName(geesefsUnitPrefix, "csi-0123abcd"), "geesefs-csi_2d0123abcd.service"; got != want {
		t.Errorf("geesefs unit = %q, want %q", got, want)
	}
}

func TestGcsfuseTempDirNameIsOnePathElement(t *testing.T) {
	for _, volumeID := range []string{"csi-0123abcd", "bucket/pvc-1", "../../etc", "a/../b"} {
		name := gcsfuseTempDirName(volumeID)
		if strings.ContainsAny(name, "/.") || name == "" {
			t.Errorf("gcsfuseTempDirName(%q) = %q, want a single plain path element", volumeID, name)
		}
	}
}

func TestStopPropsDropInIgnoresUmountFailure(t *testing.T) {
	got := stopPropsDropIn("/mnt/target")
	want := "[Service]\nExecStopPost=-/bin/umount -f -l /mnt/target\nTimeoutStopSec=600\n"
	if got != want {
		t.Errorf("drop-in = %q, want %q", got, want)
	}
}

func TestHostPluginDir(t *testing.T) {
	t.Setenv("PLUGIN_DIR", "")
	if got := hostPluginDir(); got != defaultPluginDir {
		t.Errorf("hostPluginDir() = %q, want %q", got, defaultPluginDir)
	}
	t.Setenv("PLUGIN_DIR", "/custom")
	if got := hostPluginDir(); got != "/custom" {
		t.Errorf("hostPluginDir() = %q, want /custom", got)
	}
}

func writeBinary(t *testing.T, path, content string, modTime time.Time) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, modTime, modTime); err != nil {
		t.Fatal(err)
	}
}

func TestCopyBinary(t *testing.T) {
	dir := t.TempDir()
	from := filepath.Join(dir, "src")
	to := filepath.Join(dir, "plugin", "bin")
	if err := os.Mkdir(filepath.Dir(to), 0755); err != nil {
		t.Fatal(err)
	}
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	writeBinary(t, from, "version one", modTime)

	if err := copyBinary(from, to); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(to)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0755 {
		t.Errorf("mode = %v, want 0755", st.Mode().Perm())
	}
	if !st.ModTime().Equal(modTime) {
		t.Errorf("mtime = %v, want the source's %v", st.ModTime(), modTime)
	}

	// Same size and mtime: the destination is left alone, even with other content.
	writeBinary(t, to, "VERSION ONE", modTime)
	if err := copyBinary(from, to); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(to); string(got) != "VERSION ONE" {
		t.Errorf("an up to date destination was rewritten: %q", got)
	}

	// A changed source replaces the destination with a new file, so a process
	// still executing the old one is not disturbed.
	old, err := os.Open(to)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	writeBinary(t, from, "version two", modTime.Add(time.Hour))
	if err := copyBinary(from, to); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(to); string(got) != "version two" {
		t.Errorf("destination = %q, want the new source", got)
	}
	buf := make([]byte, 11)
	if _, err := old.ReadAt(buf, 0); err != nil || string(buf) != "VERSION ONE" {
		t.Errorf("old file read %q, %v: it was modified in place", buf, err)
	}

	entries, err := os.ReadDir(filepath.Dir(to))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("plugin directory holds %d entries, want only the binary: temporary files left behind", len(entries))
	}
}

func TestCopyBinaryConcurrent(t *testing.T) {
	dir := t.TempDir()
	from := filepath.Join(dir, "src")
	to := filepath.Join(dir, "bin")
	content := strings.Repeat("x", 1<<20)
	writeBinary(t, from, content, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := copyBinary(from, to); err != nil {
				errs <- err
				return
			}
			// Whoever returns must see the whole file: systemd executes it next.
			got, err := os.ReadFile(to)
			if err != nil {
				errs <- err
			} else if len(got) != len(content) {
				t.Errorf("destination has %d bytes after copyBinary returned, want %d", len(got), len(content))
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestCopyBinaryMissingSource(t *testing.T) {
	dir := t.TempDir()
	if err := copyBinary(filepath.Join(dir, "missing"), filepath.Join(dir, "bin")); err == nil {
		t.Error("copyBinary succeeded without a source")
	}
}
