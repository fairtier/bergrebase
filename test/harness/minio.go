// Package harness wires up containerised dependencies (MinIO today,
// Lakekeeper tomorrow) used by the e2e test suite under test/...
//
// Tests skip rather than fail when Docker is unavailable, so the suite
// remains friendly on machines without a daemon and gates only on
// environments that opt in.
package harness

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/minio"

	bergstorage "github.com/fairtier/bergrebase/internal/storage"
)

// defaultMinioImage is Silo, the community continuation of the MinIO
// server on its last Apache-2.0 lineage. It runs through the testcontainers
// MinIO module unchanged: its entrypoint maps the module's `server /data`
// onto `silo`, and it answers the same S3 API on :9000. duckflight's
// Iceberg suite runs the same tag.
//
// Not MinIO itself. `minio/minio` on Docker Hub started answering anonymous
// pulls with 401 in 2026-09 (CI went red on 2026-09-12), and this moved to
// `quay.io/minio/minio:RELEASE.2024-01-16T16-07-38Z`. quay.io followed in
// 2026-10 with "unauthorized: access to the requested resource is not
// authorized", failing every testcontainers e2e test again.
//
// Pinned, because an unpinned tag is how a test starts failing without
// anything in this repo changing. Override via BERGREBASE_TEST_MINIO_IMAGE.
// Any S3-compatible MinIO build works for our tests — we only exercise
// GetObject / PutObject / HeadObject / CreateBucket.
//
// NOT bitnami/minio: Broadcom's 2025-08 rug-pull emptied it (the repo
// resolves but lists ZERO tags) and moved the archive to bitnamilegacy/,
// unmaintained.
const defaultMinioImage = "docker.io/pgsty/silo:RELEASE.2026-09-03T13-18-01Z"

func minioImage() string {
	if img := os.Getenv("BERGREBASE_TEST_MINIO_IMAGE"); img != "" {
		return img
	}
	return defaultMinioImage
}

// MinIO holds a running MinIO testcontainer plus the connection details
// the e2e tests need.
type MinIO struct {
	Endpoint     string // http://host:port
	AccessKey    string
	SecretKey    string
	SourceBucket string // s3://<SourceBucket>/...
	TargetBucket string // s3://<TargetBucket>/...

	container testcontainers.Container // set by StartProviders
}

// StartMinIO launches a single MinIO container with two empty buckets
// ("source" and "target") and registers cleanup on the test. If Docker
// is unavailable the test is skipped — the harness never fails the run
// for environmental reasons.
func StartMinIO(ctx context.Context, t *testing.T) *MinIO {
	t.Helper()

	c, err := minio.Run(ctx, minioImage())
	if err != nil {
		if isDockerUnavailable(err) {
			SkipOrFail(t, "docker unavailable, skipping testcontainers test: %v", err)
		}
		t.Fatalf("minio.Run: %v", err)
	}
	t.Cleanup(func() {
		if c == nil {
			return
		}
		_ = c.Terminate(context.Background())
	})

	cs, err := c.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("minio ConnectionString: %v", err)
	}
	endpoint := "http://" + cs

	m := &MinIO{
		Endpoint:     endpoint,
		AccessKey:    c.Username,
		SecretKey:    c.Password,
		SourceBucket: "source",
		TargetBucket: "target",
	}
	if err := m.createBuckets(ctx); err != nil {
		t.Fatalf("create buckets: %v", err)
	}
	return m
}

// StorageClient returns a *bergstorage.Client wired to this MinIO
// instance. The same client is used for both source and target sides;
// bucket selection is encoded in the s3:// URI.
func (m *MinIO) StorageClient() *bergstorage.Client {
	return bergstorage.New(bergstorage.Config{
		Region:          "us-east-1",
		Endpoint:        m.Endpoint,
		PathStyle:       true,
		AccessKeyID:     m.AccessKey,
		SecretAccessKey: m.SecretKey,
	})
}

func (m *MinIO) createBuckets(ctx context.Context) error {
	cli, err := m.s3Client(ctx)
	if err != nil {
		return err
	}
	for _, b := range []string{m.SourceBucket, m.TargetBucket} {
		if err := createBucketWhenReady(ctx, cli, b); err != nil {
			return fmt.Errorf("create bucket %s: %w", b, err)
		}
	}
	return nil
}

// createBucketWhenReady waits out the server's start-up. The container's health
// check passes before the object layer is up, and until then the server answers
// 503 XMinioServerNotInitialized. The SDK's own three attempts span well under a
// second, which is not always long enough on a busy runner.
func createBucketWhenReady(ctx context.Context, cli *s3.Client, bucket string) error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		_, err := cli.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
		var apiErr smithy.APIError
		if err == nil || !errors.As(err, &apiErr) || apiErr.ErrorCode() != "XMinioServerNotInitialized" || time.Now().After(deadline) {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (m *MinIO) s3Client(ctx context.Context) (*s3.Client, error) {
	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(m.AccessKey, m.SecretKey, "")),
	)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(m.Endpoint)
		o.UsePathStyle = true
	}), nil
}

// isDockerUnavailable reports whether err is the kind of failure that
// indicates "no Docker daemon", as opposed to a real test failure. We
// match on substrings because testcontainers wraps the underlying
// docker-client errors and there's no typed sentinel to switch on.
func isDockerUnavailable(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for _, needle := range []string{
		"Cannot connect to the Docker daemon",
		"docker daemon",
		"connection refused",
		"no such file or directory",
		"executable file not found",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return errors.Is(err, context.DeadlineExceeded)
}
