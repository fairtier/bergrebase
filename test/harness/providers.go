package harness

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/modules/minio"
	"github.com/testcontainers/testcontainers-go/network"
)

// Providers is a stack for moving a warehouse between storage providers: two S3
// servers with different endpoints, credentials and buckets, and one Lakekeeper
// that starts on Old. Stack.MinIO is whichever provider the warehouse is on.
//
// Both endpoints are container addresses, which the host and the containers
// reach alike, so readers can use what the catalog vends. That needs Linux.
type Providers struct {
	*Stack

	Old, New *MinIO
}

// StartProviders brings the two providers up and creates the warehouse the way
// a workspace has it: s3-compat, with temporary credentials vended over STS.
// The old bucket is "workspace-old"; newBucket may have the same name.
func StartProviders(ctx context.Context, t *testing.T, newBucket string) *Providers {
	t.Helper()
	nw, err := network.New(ctx)
	if err != nil {
		if isDockerUnavailable(err) {
			SkipOrFail(t, "docker unavailable: %v", err)
		}
		t.Fatalf("network.New: %v", err)
	}
	t.Cleanup(func() { _ = nw.Remove(context.Background()) })

	oldS3 := startProvider(ctx, t, nw.Name, "old-provider-key", "old-provider-secret", "workspace-old")
	newS3 := startProvider(ctx, t, nw.Name, "new-provider-key", "new-provider-secret", newBucket)
	pg := startPostgresOnNetwork(ctx, t, nw.Name)
	runLakekeeperMigrate(ctx, t, nw.Name)
	lake := startLakekeeperOnNetwork(ctx, t, nw.Name)
	fixAddress(t, lake)
	bootstrapLakekeeper(ctx, t, lake.BaseURI)
	createWarehouse(ctx, t, lake, oldS3, storageProfile(oldS3))
	return &Providers{
		Stack: &Stack{MinIO: oldS3, Lakekeeper: lake, Vended: true, network: nw, postgres: pg},
		Old:   oldS3,
		New:   newS3,
	}
}

func startProvider(ctx context.Context, t *testing.T, networkName, accessKey, secretKey, bucket string) *MinIO {
	t.Helper()
	c, err := minio.Run(ctx, minioImage(),
		minio.WithUsername(accessKey), minio.WithPassword(secretKey),
		network.WithNetworkName(nil, networkName),
	)
	if err != nil {
		t.Fatalf("start provider: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })
	info, err := c.Inspect(ctx)
	if err != nil {
		t.Fatalf("inspect provider: %v", err)
	}
	ep, ok := info.NetworkSettings.Networks[networkName]
	if !ok {
		t.Fatalf("provider is not on network %s", networkName)
	}
	m := &MinIO{
		Endpoint:     fmt.Sprintf("http://%s:9000", ep.IPAddress),
		AccessKey:    accessKey,
		SecretKey:    secretKey,
		SourceBucket: bucket,
		TargetBucket: bucket,
		container:    c,
	}
	cli, err := m.s3Client(ctx)
	if err != nil {
		t.Fatalf("s3 client: %v", err)
	}
	if err := createBucketWhenReady(ctx, cli, bucket); err != nil {
		t.Fatalf("create bucket %s: %v", bucket, err)
	}
	return m
}

func storageProfile(m *MinIO) map[string]any {
	return map[string]any{
		"type": "s3", "bucket": m.TargetBucket, "endpoint": m.Endpoint, "region": "us-east-1",
		"path-style-access": true, "flavor": "s3-compat",
		"sts-enabled": true, "remote-signing-enabled": false,
	}
}

// CopyAll copies every object of the old bucket to the same key in the new one,
// like "rclone copy", and returns how many it wrote. With missingOnly it leaves
// existing objects alone, like "rclone copy --ignore-existing".
func (p *Providers) CopyAll(ctx context.Context, t *testing.T, missingOnly bool) int {
	t.Helper()
	have := map[string]bool{}
	if missingOnly {
		for _, key := range p.New.ListKeys(ctx, t, p.New.TargetBucket, "") {
			have[key] = true
		}
	}
	copied := 0
	for _, key := range p.Old.ListKeys(ctx, t, p.Old.TargetBucket, "") {
		if have[key] {
			continue
		}
		p.New.Put(ctx, t, key, p.Old.Get(ctx, t, key))
		copied++
	}
	return copied
}

// SwitchBucket moves the warehouse and its namespaces to to's bucket in
// Lakekeeper's database, with the catalog stopped: the API refuses both edits.
// It runs the SQL of docs/migration-recipes.md §5.
func (p *Providers) SwitchBucket(ctx context.Context, t *testing.T, to *MinIO) {
	t.Helper()
	from := p.MinIO.TargetBucket
	p.Lakekeeper.Stop(ctx, t)
	out := p.pgExec(ctx, t, "psql", "-U", "lakekeeper", "-d", "lakekeeper", "-v", "ON_ERROR_STOP=1", "--single-transaction",
		"-c", fmt.Sprintf(`UPDATE warehouse
			SET storage_profile = jsonb_set(storage_profile, '{bucket}', '"%s"')
			WHERE warehouse_name = '%s'`, to.TargetBucket, p.Lakekeeper.Warehouse),
		"-c", fmt.Sprintf(`UPDATE namespace
			SET namespace_properties = jsonb_set(namespace_properties, '{location}',
				to_jsonb('s3://%[2]s/' || substr(namespace_properties->>'location', length('s3://%[1]s/') + 1)))
			WHERE starts_with(namespace_properties->>'location', 's3://%[1]s/')
			AND warehouse_id = (SELECT warehouse_id FROM warehouse WHERE warehouse_name = '%[3]s')`,
			from, to.TargetBucket, p.Lakekeeper.Warehouse))
	if !strings.Contains(out, "UPDATE 1") {
		t.Fatalf("switch bucket: %s", out)
	}
	p.Lakekeeper.Start(ctx, t)
}

// SwitchEndpoint gives the warehouse to's endpoint and credentials through the
// management API. Lakekeeper checks the new storage before it accepts them.
func (p *Providers) SwitchEndpoint(ctx context.Context, t *testing.T, to *MinIO) (int, string) {
	t.Helper()
	code, body := p.updateWarehouseStorage(ctx, t, storageProfile(to), to)
	if code < 300 {
		p.MinIO = to
	}
	return code, body
}

// Move runs bergrb from the old provider to the new one over every namespace.
func (p *Providers) Move(t *testing.T, extra ...string) BergrbRun {
	t.Helper()
	return p.move(t, p.New.Endpoint, nil, extra...)
}

// MoveKilled is Move with a SIGKILL when bergrb sends its nth PUT, which never
// reaches the new provider. It reports false if the run ended before that.
func (p *Providers) MoveKilled(t *testing.T, nth int64) (BergrbRun, bool) {
	t.Helper()
	u, err := url.Parse(p.New.Endpoint)
	if err != nil {
		t.Fatalf("parse endpoint: %v", err)
	}
	proxy := keepHostProxy(func() *url.URL { return u })
	var puts atomic.Int64
	kill := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && puts.Add(1) == nth {
			_, _ = io.Copy(io.Discard, r.Body) // or the server cannot see the client go
			close(kill)
			<-r.Context().Done()
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	defer srv.Close()
	run := p.move(t, srv.URL, kill)
	return run, puts.Load() >= nth
}

func (p *Providers) move(t *testing.T, targetEndpoint string, kill <-chan struct{}, extra ...string) BergrbRun {
	t.Helper()
	target := *p.New
	target.Endpoint = targetEndpoint
	return p.runBergrb(t, p.Old, &target,
		"s3://"+p.Old.TargetBucket+"/", "s3://"+p.New.TargetBucket+"/", kill,
		append([]string{"--all-namespaces"}, extra...)...)
}

// DumpCatalog returns the whole Lakekeeper database as SQL.
func (p *Providers) DumpCatalog(ctx context.Context, t *testing.T) string {
	t.Helper()
	return p.pgExec(ctx, t, "pg_dump", "-U", "lakekeeper", "--clean", "--if-exists", "lakekeeper")
}

// RestoreCatalog replaces the Lakekeeper database with a dump, with the catalog
// stopped meanwhile.
func (p *Providers) RestoreCatalog(ctx context.Context, t *testing.T, dump string) {
	t.Helper()
	p.Lakekeeper.Stop(ctx, t)
	if err := p.postgres.CopyToContainer(ctx, []byte(dump), "/tmp/lakekeeper.sql", 0o644); err != nil {
		t.Fatalf("copy dump: %v", err)
	}
	p.pgExec(ctx, t, "psql", "-U", "lakekeeper", "-d", "lakekeeper", "-v", "ON_ERROR_STOP=1", "-q", "-f", "/tmp/lakekeeper.sql")
	p.Lakekeeper.Start(ctx, t)
}

func (s *Stack) pgExec(ctx context.Context, t *testing.T, cmd ...string) string {
	t.Helper()
	code, out, err := s.postgres.Exec(ctx, cmd, tcexec.Multiplexed())
	if err != nil {
		t.Fatalf("%s: %v", cmd[0], err)
	}
	b, err := io.ReadAll(out)
	if err != nil {
		t.Fatalf("%s: %v", cmd[0], err)
	}
	if code != 0 {
		t.Fatalf("%s: exit %d: %s", cmd[0], code, b)
	}
	return string(b)
}

// Stop stops the catalog container.
func (l *LakekeeperHandle) Stop(ctx context.Context, t *testing.T) {
	t.Helper()
	if err := l.container.Stop(ctx, nil); err != nil {
		t.Fatalf("stop lakekeeper: %v", err)
	}
}

// Start starts a stopped catalog container and waits until it is healthy.
func (l *LakekeeperHandle) Start(ctx context.Context, t *testing.T) {
	t.Helper()
	if err := l.container.Start(ctx); err != nil {
		t.Fatalf("start lakekeeper: %v", err)
	}
	l.restarted(lakekeeperOrigin(ctx, t, l.container))
}

// fixAddress puts a proxy in front of the catalog. Docker gives a restarted
// container a new host port, and clients that outlive the restart must not see
// that, as they would not in a cluster.
func fixAddress(t *testing.T, l *LakekeeperHandle) {
	t.Helper()
	var origin atomic.Pointer[url.URL]
	l.restarted = func(addr string) {
		u, err := url.Parse(addr)
		if err != nil {
			t.Fatalf("parse %s: %v", addr, err)
		}
		origin.Store(u)
	}
	l.restarted(strings.TrimSuffix(l.BaseURI, "/catalog"))
	srv := httptest.NewServer(keepHostProxy(origin.Load))
	t.Cleanup(srv.Close)
	l.BaseURI = srv.URL + "/catalog"
}

// keepHostProxy forwards to target and leaves the Host header alone, which S3
// signatures cover.
func keepHostProxy(target func() *url.URL) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		r.SetURL(target())
		r.Out.Host = r.In.Host
	}}
}

// ShutDown stops the server for good; nothing can be read from it afterwards.
func (m *MinIO) ShutDown(ctx context.Context, t *testing.T) {
	t.Helper()
	if err := m.container.Terminate(ctx); err != nil {
		t.Fatalf("shut down provider: %v", err)
	}
	if _, err := http.Get(m.Endpoint); err == nil { //nolint:bodyclose,noctx // the request must fail
		t.Fatalf("%s still answers", m.Endpoint)
	}
}

// Put writes one object to the server's bucket.
func (m *MinIO) Put(ctx context.Context, t *testing.T, key string, body []byte) {
	t.Helper()
	cli, err := m.s3Client(ctx)
	if err != nil {
		t.Fatalf("s3 client: %v", err)
	}
	if _, err := cli.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(m.TargetBucket), Key: aws.String(key), Body: bytes.NewReader(body),
	}); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

// Get reads one object from the server's bucket.
func (m *MinIO) Get(ctx context.Context, t *testing.T, key string) []byte {
	t.Helper()
	cli, err := m.s3Client(ctx)
	if err != nil {
		t.Fatalf("s3 client: %v", err)
	}
	out, err := cli.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(m.TargetBucket), Key: aws.String(key)})
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	defer func() { _ = out.Body.Close() }()
	body, err := io.ReadAll(out.Body)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return body
}

// TrimEndpoint is the host:port of an endpoint, for searching text for it.
func TrimEndpoint(endpoint string) string { return strings.TrimPrefix(endpoint, "http://") }
