package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// TestMinIO runs the whole checker against a real MinIO server, once honest and once
// sabotaged, so a pass means the checks pass on a correct store and fail on a broken one.
// It needs the minio binary and runs only with S3CAS_INTEGRATION=1 (script/test sets it
// when asked); otherwise it skips and says so.
func TestMinIO(t *testing.T) {
	if os.Getenv("S3CAS_INTEGRATION") != "1" {
		t.Skip("SKIPPED: end-to-end MinIO test; run S3CAS_INTEGRATION=1 script/test")
	}
	endpoint := startMinIO(t)
	t.Setenv("AWS_ACCESS_KEY_ID", minioUser)
	t.Setenv("AWS_SECRET_ACCESS_KEY", minioPassword)
	common := []string{"-endpoint", endpoint, "-bucket", minioBucket, "-path-style", "-duration", "4s", "-clients", "10"}

	cases := []struct {
		name    string
		args    []string
		anomaly bool
	}{
		{name: "honest store passes", args: nil, anomaly: false},
		{name: "honest store passes under faults with unquoted etags", args: []string{"-faults", "net", "-etag", "unquoted"}, anomaly: false},
		{name: "dropped conditions are caught", args: []string{"-sabotage", "drop-conditions"}, anomaly: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := append(append([]string{"-out", t.TempDir()}, common...), tc.args...)
			err := run(t.Context(), args, io.Discard, io.Discard)
			if got := errors.Is(err, errAnomaly); got != tc.anomaly {
				t.Fatalf("run() error = %v, want anomaly %t", err, tc.anomaly)
			}
			if !tc.anomaly && err != nil {
				t.Fatalf("run() error = %v, want nil", err)
			}
		})
	}
}

const (
	minioUser     = "s3cas"
	minioPassword = "s3cas-test-password"
	minioBucket   = "cas-probe"
)

func startMinIO(t *testing.T) string {
	t.Helper()
	bin, err := exec.LookPath("minio")
	if err != nil {
		t.Fatalf("finding minio on PATH (script/bootstrap installs it): %v", err)
	}
	addr := freeAddr(t)
	data := t.TempDir()
	if err := os.Mkdir(filepath.Join(data, minioBucket), 0o755); err != nil { // a top-level directory is a bucket
		t.Fatalf("creating bucket directory: %v", err)
	}
	cmd := exec.Command(bin, "server", data, "--address", addr, "--console-address", freeAddr(t), "--quiet")
	cmd.Env = append(os.Environ(), "MINIO_ROOT_USER="+minioUser, "MINIO_ROOT_PASSWORD="+minioPassword)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting minio: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	endpoint := "http://" + addr
	deadline := time.Now().Add(20 * time.Second)
	for {
		resp, err := http.Get(endpoint + "/minio/health/ready")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return endpoint
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiting for minio at %s: last error %v", endpoint, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("finding a free port: %v", err)
	}
	defer l.Close()
	return fmt.Sprintf("127.0.0.1:%d", l.Addr().(*net.TCPAddr).Port)
}
