package driver

import (
	"testing"

	"github.com/yandex-cloud/k8s-csi-s3/pkg/mounter"
)

func TestMounterConfig(t *testing.T) {
	s3Secret := map[string]string{
		"accessKeyID":     "key",
		"secretAccessKey": "secret",
		"endpoint":        "http://127.0.0.1:9000",
	}
	tests := []struct {
		name    string
		mounter string
		secrets map[string]string
		wantErr bool
	}{
		{name: "gcsfuse without a secret", mounter: "gcsfuse"},
		{name: "gcsfuse ignores an S3 secret", mounter: "gcsfuse", secrets: s3Secret},
		{name: "geesefs with a secret", mounter: "geesefs", secrets: s3Secret},
		{name: "geesefs without a secret", mounter: "geesefs", wantErr: true},
		{name: "default mounter without a secret", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := mounterConfig(map[string]string{mounter.TypeKey: tt.mounter}, tt.secrets)
			if tt.wantErr {
				if err == nil {
					t.Fatal("mounterConfig succeeded, want an error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg == nil {
				t.Fatal("mounterConfig returned no config")
			}
			if cfg.Endpoint != tt.secrets["endpoint"] {
				t.Errorf("endpoint = %q, want %q", cfg.Endpoint, tt.secrets["endpoint"])
			}
		})
	}
}
