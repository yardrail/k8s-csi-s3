package driver

import (
	"errors"
	"os"
	"syscall"
	"testing"

	"k8s.io/mount-utils"
)

// stubMounter answers IsLikelyNotMountPoint the way mount-utils' Linux mounter
// does: on a stat error it returns notMnt=true together with the error. (The
// library's FakeMounter returns false there, which would hide bugs that read
// notMnt before err.)
type stubMounter struct {
	mount.Interface
	notMnt     bool
	checkErr   error
	unmountErr error
	unmounted  []string
}

func (s *stubMounter) IsLikelyNotMountPoint(string) (bool, error) {
	if s.checkErr != nil {
		return true, s.checkErr
	}
	return s.notMnt, nil
}

func (s *stubMounter) Unmount(path string) error {
	s.unmounted = append(s.unmounted, path)
	return s.unmountErr
}

func TestUnmountIfMounted(t *testing.T) {
	const path = "/var/lib/kubelet/plugins/kubernetes.io/csi/ru.yandex.s3.csi/x/globalmount"
	statErr := func(errno syscall.Errno) error { return &os.PathError{Op: "statx", Path: path, Err: errno} }
	unmountErr := errors.New("device or resource busy")

	tests := []struct {
		name        string
		m           *stubMounter
		wantUnmount bool
		wantErr     error
	}{
		{name: "mounted: unmounts", m: &stubMounter{notMnt: false}, wantUnmount: true},
		{name: "not mounted: nothing to do", m: &stubMounter{notMnt: true}},
		{name: "path missing: nothing to do", m: &stubMounter{checkErr: statErr(syscall.ENOENT)}},
		{name: "dead FUSE daemon (ENOTCONN): unmounts", m: &stubMounter{checkErr: statErr(syscall.ENOTCONN)}, wantUnmount: true},
		{name: "corrupted mount (EIO): unmounts", m: &stubMounter{checkErr: statErr(syscall.EIO)}, wantUnmount: true},
		{name: "corrupted mount, bare errno: unmounts", m: &stubMounter{checkErr: syscall.ENOTCONN}, wantUnmount: true},
		{name: "other stat error: returned, not unmounted", m: &stubMounter{checkErr: statErr(syscall.ELOOP)}, wantErr: syscall.ELOOP},
		{name: "unmount fails: returned", m: &stubMounter{notMnt: false, unmountErr: unmountErr}, wantUnmount: true, wantErr: unmountErr},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := unmountIfMounted(tt.m, path)
			if !errors.Is(err, tt.wantErr) || (err != nil) != (tt.wantErr != nil) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if got := len(tt.m.unmounted) > 0; got != tt.wantUnmount {
				t.Errorf("unmounted = %v, want %v", tt.m.unmounted, tt.wantUnmount)
			}
		})
	}
}
