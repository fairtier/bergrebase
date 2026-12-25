package test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/fairtier/bergrebase/internal/catalog"
	"github.com/fairtier/bergrebase/internal/catalog/rest"
	"github.com/fairtier/bergrebase/test/harness"
)

// TestMigrate_E2E_CommitDuringTheSwapIsReported runs bergrb against
// Lakekeeper through a proxy that lets a writer commit to the table just
// before bergrb's register reaches the catalog: after the pre-swap reload,
// which therefore sees nothing. The register with overwrite then replaces
// the writer's commit, and nothing in the catalog shows it. bergrb must not
// exit 0: it names the metadata file the commit wrote.
func TestMigrate_E2E_CommitDuringTheSwapIsReported(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping testcontainers stack test in short mode")
	}
	ctx := context.Background()
	s := harness.StartStack(ctx, t)
	store := s.StorageClient()
	bergrbBin := harness.BuildBergrb(t)

	const tableName = "orders_swaprace"
	const oldTable, newTable = "orders_swaprace_old", "orders_swaprace_new"
	seed := harness.SeedV2Basic(ctx, t, store, s.MinIO.TargetBucket, oldTable)
	ns := []string{"default"}
	s.CreateNamespace(ctx, t, ns)
	s.RegisterTable(ctx, t, ns, tableName, seed.MetadataURI)

	oldKeyPrefix := "iceberg/db/" + oldTable + "/"
	newKeyPrefix := "iceberg/db/" + newTable + "/"
	for _, src := range seed.AllURIs {
		body, err := store.GetObject(ctx, src)
		if err != nil {
			t.Fatalf("get %s: %v", src, err)
		}
		if err := store.PutObject(ctx, strings.Replace(src, oldKeyPrefix, newKeyPrefix, 1), body); err != nil {
			t.Fatalf("copy %s: %v", src, err)
		}
	}
	metadataDir := "s3://" + s.MinIO.TargetBucket + "/" + oldKeyPrefix + "metadata/"
	before, err := store.ListObjects(ctx, metadataDir)
	if err != nil {
		t.Fatalf("list %s: %v", metadataDir, err)
	}

	// The writer: a real commit through the catalog, which writes a new
	// metadata file next to the seed's and moves the pointer to it.
	// The proxy runs it once, when bergrb's register arrives, and sends the
	// register on only after the commit has landed.
	target, err := url.Parse(s.Lakekeeper.BaseURI)
	if err != nil {
		t.Fatal(err)
	}
	// The handler hands the commit's outcome to the test through a channel,
	// which also orders the handler's write before the test's read.
	var once sync.Once
	committed := make(chan error, 1)
	commitBody := `{"requirements":[],"updates":[{"action":"set-properties","updates":{"written-by":"concurrent-writer"}}]}`
	writeCommit := func(r *http.Request) error {
		// /v1/<prefix>/namespaces/default/register → .../tables/<name>
		commitURL := *target
		commitURL.Path = target.Path + strings.TrimSuffix(r.URL.Path, "register") + "tables/" + tableName
		req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, commitURL.String(), strings.NewReader(commitBody))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode >= 300 {
			return fmt.Errorf("commit: %d %s", resp.StatusCode, body)
		}
		return nil
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/register") {
			once.Do(func() { committed <- writeCommit(r) })
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	var log bytes.Buffer
	cmd := exec.CommandContext(ctx, bergrbBin,
		"--catalog-uri", srv.URL,
		"--catalog-warehouse", s.Lakekeeper.Warehouse,
		"--catalog-token-from-env", "BERGREBASE_TEST_TOKEN",
		"--source-prefix", "s3://"+s.MinIO.TargetBucket+"/"+oldKeyPrefix,
		"--target-prefix", "s3://"+s.MinIO.TargetBucket+"/"+newKeyPrefix,
		"--source-endpoint", s.MinIO.Endpoint, "--source-region", "us-east-1", "--source-path-style",
		"--target-endpoint", s.MinIO.Endpoint, "--target-region", "us-east-1", "--target-path-style",
		"--namespace", "default", "--table", tableName,
	)
	cmd.Env = append(os.Environ(),
		"BERGREBASE_TEST_TOKEN=anonymous",
		"SOURCE_AWS_ACCESS_KEY_ID="+s.MinIO.AccessKey,
		"SOURCE_AWS_SECRET_ACCESS_KEY="+s.MinIO.SecretKey,
		"TARGET_AWS_ACCESS_KEY_ID="+s.MinIO.AccessKey,
		"TARGET_AWS_SECRET_ACCESS_KEY="+s.MinIO.SecretKey,
	)
	// One writer for both streams: os/exec then copies them through one
	// pipe and one goroutine. Two MultiWriters over the same buffer get a
	// goroutine each, and those race on it.
	out := io.MultiWriter(&log, os.Stderr)
	cmd.Stdout = out
	cmd.Stderr = out
	runErr := cmd.Run()
	select {
	case err := <-committed:
		if err != nil {
			t.Fatalf("the writer did not commit: %v\n%s", err, log.String())
		}
	default:
		t.Fatalf("the writer did not commit: bergrb sent no register\n%s", log.String())
	}

	after, err := store.ListObjects(ctx, metadataDir)
	if err != nil {
		t.Fatalf("list %s: %v", metadataDir, err)
	}
	var commit string
	for _, uri := range after {
		if !slices.Contains(before, uri) && strings.HasSuffix(uri, ".metadata.json") {
			commit = uri
		}
	}
	if commit == "" {
		t.Fatalf("the writer's commit wrote no metadata file under %s: %v", metadataDir, after)
	}

	// The catalog shows no trace of the commit: the swap replaced it.
	cat := rest.New(rest.Config{URI: s.Lakekeeper.BaseURI, Warehouse: s.Lakekeeper.Warehouse})
	tbl, err := cat.LoadTable(ctx, catalog.Identifier{Namespace: ns, Name: tableName})
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	if !strings.Contains(tbl.MetadataLocation, newKeyPrefix) {
		t.Fatalf("catalog at %q; this test expects the swap to have overwritten the commit", tbl.MetadataLocation)
	}

	if runErr == nil {
		t.Fatalf("bergrb exited 0 after overwriting a concurrent commit:\n%s", log.String())
	}
	if !strings.Contains(log.String(), "a writer wrote table metadata during the swap") || !strings.Contains(log.String(), commit) {
		t.Errorf("bergrb's failure does not name the commit %s:\n%s", commit, log.String())
	}

	// A rerun finds the table at the target. It must still refuse: the
	// commit's metadata is only in the source bucket.
	log.Reset()
	rerun := exec.CommandContext(ctx, bergrbBin, cmd.Args[1:]...)
	rerun.Env = cmd.Env
	rerun.Stdout = out
	rerun.Stderr = out
	if err := rerun.Run(); err == nil {
		t.Fatalf("a rerun exited 0 with the overwritten commit unresolved:\n%s", log.String())
	}
	if !strings.Contains(log.String(), commit) {
		t.Errorf("the rerun does not name the commit %s:\n%s", commit, log.String())
	}
}
