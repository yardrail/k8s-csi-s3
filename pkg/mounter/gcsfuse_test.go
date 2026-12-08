package mounter

import (
	"reflect"
	"testing"

	"github.com/yandex-cloud/k8s-csi-s3/pkg/s3"
)

func TestFilterGcsfuseOptions(t *testing.T) {
	tests := []struct {
		name         string
		options      []string
		wantArgs     []string
		wantHostPath []string
		wantSystemd  bool
	}{
		{
			name:        "no options",
			wantSystemd: true,
		},
		{
			name:        "ordinary options pass through with their values",
			options:     []string{"--file-mode", "0644", "--implicit-dirs=false", "-o", "noexec", "--debug_fuse"},
			wantArgs:    []string{"--file-mode", "0644", "--implicit-dirs=false", "-o", "noexec", "--debug_fuse"},
			wantSystemd: true,
		},
		{
			name:        "no-systemd is consumed",
			options:     []string{"--no-systemd", "--uid", "0"},
			wantArgs:    []string{"--uid", "0"},
			wantSystemd: false,
		},
		{
			name:         "host path option with a separate value",
			options:      []string{"--log-file", "/var/log/x", "--uid", "0"},
			wantArgs:     []string{"--uid", "0"},
			wantHostPath: []string{"--log-file", "/var/log/x"},
			wantSystemd:  true,
		},
		{
			name:         "host path option with an attached value keeps the next option",
			options:      []string{"--key-file=/etc/key.json", "--uid", "0"},
			wantArgs:     []string{"--uid", "0"},
			wantHostPath: []string{"--key-file=/etc/key.json"},
			wantSystemd:  true,
		},
		{
			name: "every host path option",
			options: []string{
				"--cache-dir", "/a", "--config-file", "/b", "--kernel-params-file", "/c", "--key-file", "/d",
				"--log-file", "/e", "--temp-dir", "/f", "--wire-log", "/g", "--workload-insight-output-file", "/h",
			},
			wantHostPath: []string{
				"--cache-dir", "/a", "--config-file", "/b", "--kernel-params-file", "/c", "--key-file", "/d",
				"--log-file", "/e", "--temp-dir", "/f", "--wire-log", "/g", "--workload-insight-output-file", "/h",
			},
			wantSystemd: true,
		},
		{
			name:         "single dash and underscore spellings",
			options:      []string{"-log_file", "/var/log/x", "-temp_dir=/y"},
			wantHostPath: []string{"-log_file", "/var/log/x", "-temp_dir=/y"},
			wantSystemd:  true,
		},
		{
			name:        "only-dir is dropped with its value",
			options:     []string{"--only-dir", "other/prefix", "--only-dir=again", "--gid", "0"},
			wantArgs:    []string{"--gid", "0"},
			wantSystemd: true,
		},
		{
			name:        "foreground is dropped without eating the next option",
			options:     []string{"--foreground", "--uid", "0", "--foreground=false"},
			wantArgs:    []string{"--uid", "0"},
			wantSystemd: true,
		},
		{
			name:         "host path option at the end without a value",
			options:      []string{"--uid", "0", "--log-file"},
			wantArgs:     []string{"--uid", "0"},
			wantHostPath: []string{"--log-file"},
			wantSystemd:  true,
		},
		{
			name:        "empty and bare dash options are dropped",
			options:     []string{"", "-", "--", "--uid", "0"},
			wantArgs:    []string{"--uid", "0"},
			wantSystemd: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args, hostPath, useSystemd := filterGcsfuseOptions(tt.options)
			if !reflect.DeepEqual(args, tt.wantArgs) {
				t.Errorf("args = %q, want %q", args, tt.wantArgs)
			}
			if !reflect.DeepEqual(hostPath, tt.wantHostPath) {
				t.Errorf("host path args = %q, want %q", hostPath, tt.wantHostPath)
			}
			if useSystemd != tt.wantSystemd {
				t.Errorf("useSystemd = %v, want %v", useSystemd, tt.wantSystemd)
			}
		})
	}
}

func TestGcsfuseArgs(t *testing.T) {
	defaults := []string{
		"--implicit-dirs", "-o", "allow_other", "--uid", "65534", "--gid", "65534",
		"--file-mode", "0777", "--dir-mode", "0777", "--rename-dir-limit", "200000",
	}
	with := func(before []string, after ...string) []string {
		args := append([]string{}, before...)
		args = append(args, defaults...)
		return append(args, after...)
	}
	const target = "/var/lib/kubelet/pods/p/volumes/kubernetes.io~csi/outdir/mount"
	tests := []struct {
		name       string
		meta       s3.FSMeta
		options    []string
		foreground bool
		tempDir    string
		want       []string
	}{
		{
			name:       "prefix with a trailing slash, on the host",
			meta:       s3.FSMeta{BucketName: "bkt", Prefix: "workflows/run1/out/"},
			foreground: true,
			tempDir:    "/plugin/gcsfuse-tmp/vol",
			want: with([]string{"--foreground"},
				"--temp-dir", "/plugin/gcsfuse-tmp/vol", "--only-dir", "workflows/run1/out", "bkt", target),
		},
		{
			name: "prefix with leading and trailing slashes",
			meta: s3.FSMeta{BucketName: "bkt", Prefix: "/a/b//"},
			want: with(nil, "--only-dir", "a/b", "bkt", target),
		},
		{
			name: "no prefix mounts the whole bucket",
			meta: s3.FSMeta{BucketName: "bkt"},
			want: with(nil, "bkt", target),
		},
		{
			name: "a prefix of only slashes mounts the whole bucket",
			meta: s3.FSMeta{BucketName: "bkt", Prefix: "/"},
			want: with(nil, "bkt", target),
		},
		{
			name:       "read-only",
			meta:       s3.FSMeta{BucketName: "bkt", Prefix: "workflows/run1/stg/", ReadOnly: true},
			foreground: true,
			want:       with([]string{"--foreground"}, "--only-dir", "workflows/run1/stg", "-o", "ro", "bkt", target),
		},
		{
			name:       "volume options come after the defaults and before what the driver sets",
			meta:       s3.FSMeta{BucketName: "bkt", Prefix: "p"},
			options:    []string{"--uid", "0", "--file-mode", "0644"},
			foreground: true,
			tempDir:    "/t",
			want: with([]string{"--foreground"},
				"--uid", "0", "--file-mode", "0644", "--temp-dir", "/t", "--only-dir", "p", "bkt", target),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := gcsfuseArgs(&tt.meta, tt.options, tt.foreground, tt.tempDir, target)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("args =\n %q\nwant\n %q", got, tt.want)
			}
			if got[len(got)-1] != target {
				t.Errorf("last argument = %q, want the target: an existing unit is matched by it", got[len(got)-1])
			}
		})
	}
}

func TestGcsfuseArgsDoesNotChangeDefaults(t *testing.T) {
	before := append([]string{}, gcsfuseDefaultArgs...)
	gcsfuseArgs(&s3.FSMeta{BucketName: "b", Prefix: "p"}, []string{"--uid", "0"}, true, "/t", "/m")
	gcsfuseArgs(&s3.FSMeta{BucketName: "b", Prefix: "q"}, []string{"--gid", "1"}, false, "", "/m")
	if !reflect.DeepEqual(gcsfuseDefaultArgs, before) {
		t.Errorf("default args changed to %q", gcsfuseDefaultArgs)
	}
}

func TestNewSelectsGcsfuse(t *testing.T) {
	m, err := New(&s3.FSMeta{Mounter: "gcsfuse"}, &s3.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m.(*gcsfuseMounter); !ok {
		t.Errorf("mounter is %T, want *gcsfuseMounter", m)
	}
	m, err = New(&s3.FSMeta{}, &s3.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m.(*geesefsMounter); !ok {
		t.Errorf("default mounter is %T, want *geesefsMounter", m)
	}
}

func TestUsesS3Credentials(t *testing.T) {
	for mounterType, want := range map[string]bool{
		"": true, "geesefs": true, "s3fs": true, "rclone": true, "unknown": true, "gcsfuse": false,
	} {
		if got := UsesS3Credentials(mounterType); got != want {
			t.Errorf("UsesS3Credentials(%q) = %v, want %v", mounterType, got, want)
		}
	}
}
