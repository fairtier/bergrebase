package test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/fairtier/bergrebase/internal/catalog"
	"github.com/fairtier/bergrebase/internal/catalog/rest"
	"github.com/fairtier/bergrebase/internal/rewrite"
	"github.com/fairtier/bergrebase/internal/storage"
	"github.com/fairtier/bergrebase/test/harness"
)

// TestDropRegister_E2E_FailedSwapIsNotARerunSuccess runs the bergrb binary
// through a proxy in front of a real Lakekeeper that turns it into a catalog
// without register-with-overwrite (as Polaris 1.4.0 is) and, for the first run,
// one that answers 503 to every register, as during a restart.
//
//  1. Run 1 drops the table, the register and the rollback both fail: exit 1,
//     and the table is gone from the catalog.
//  2. Run 2, the rerun a Job with retries used to make, finds nothing in the
//     listing. It must still exit non-zero and print how to register the table.
//  3. After the table is registered again by hand, run 3 completes the move.
//     Its start check leaves the record alone (it is recent), but its own swap
//     of the table writes the record again and removes it on success.
func TestDropRegister_E2E_FailedSwapIsNotARerunSuccess(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping testcontainers stack test in short mode")
	}
	ctx := context.Background()
	s := harness.StartStack(ctx, t)
	store := s.StorageClient()
	bergrbBin := harness.BuildBergrb(t)

	const (
		tableName    = "orders_rr"
		oldKeyPrefix = "iceberg/db/orders_rr_old/"
		newKeyPrefix = "iceberg/db/orders_rr_new/"
	)
	seed := harness.SeedV2Basic(ctx, t, store, s.MinIO.TargetBucket, "orders_rr_old")
	ns := []string{"rerun"}
	s.CreateNamespace(ctx, t, ns)
	s.RegisterTable(ctx, t, ns, tableName, seed.MetadataURI)
	for _, srcURI := range seed.AllURIs {
		body, err := store.GetObject(ctx, srcURI)
		if err != nil {
			t.Fatalf("get %s: %v", srcURI, err)
		}
		if err := store.PutObject(ctx, strings.Replace(srcURI, oldKeyPrefix, newKeyPrefix, 1), body); err != nil {
			t.Fatalf("put copy of %s: %v", srcURI, err)
		}
	}

	origin, err := url.Parse(strings.TrimSuffix(s.Lakekeeper.BaseURI, "/catalog"))
	if err != nil {
		t.Fatal(err)
	}
	var failRegister atomic.Bool
	failRegister.Store(true)
	upstream := httputil.NewSingleHostReverseProxy(origin)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/register") {
			if r.URL.Query().Get("overwrite") == "true" {
				http.Error(w, `{"error":{"message":"table already exists","type":"AlreadyExistsException","code":409}}`, http.StatusConflict)
				return
			}
			if failRegister.Load() {
				http.Error(w, "service unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		upstream.ServeHTTP(w, r)
	}))
	t.Cleanup(proxy.Close)

	srcPrefix := "s3://" + s.MinIO.TargetBucket + "/" + oldKeyPrefix
	tgtPrefix := "s3://" + s.MinIO.TargetBucket + "/" + newKeyPrefix
	wantNewLoc := strings.Replace(seed.MetadataURI, oldKeyPrefix, newKeyPrefix, 1)
	runBergrb := func(phase string) (string, error) {
		var stdout bytes.Buffer
		cmd := exec.CommandContext(ctx, bergrbBin,
			"--catalog-uri", proxy.URL+"/catalog",
			"--catalog-warehouse", s.Lakekeeper.Warehouse,
			"--catalog-token-from-env", "BERGREBASE_TEST_TOKEN",
			"--source-prefix", srcPrefix,
			"--target-prefix", tgtPrefix,
			"--source-endpoint", s.MinIO.Endpoint, "--source-region", "us-east-1", "--source-path-style",
			"--target-endpoint", s.MinIO.Endpoint, "--target-region", "us-east-1", "--target-path-style",
			"--namespace", "rerun",
			"--all-tables",
		)
		cmd.Env = append(os.Environ(),
			"BERGREBASE_TEST_TOKEN=anonymous",
			"SOURCE_AWS_ACCESS_KEY_ID="+s.MinIO.AccessKey,
			"SOURCE_AWS_SECRET_ACCESS_KEY="+s.MinIO.SecretKey,
			"TARGET_AWS_ACCESS_KEY_ID="+s.MinIO.AccessKey,
			"TARGET_AWS_SECRET_ACCESS_KEY="+s.MinIO.SecretKey,
		)
		cmd.Stdout = io.MultiWriter(&stdout, os.Stderr)
		cmd.Stderr = os.Stderr
		t.Logf("%s: running bergrb", phase)
		err := cmd.Run()
		return stdout.String(), err
	}

	cat := rest.New(rest.Config{URI: s.Lakekeeper.BaseURI, Warehouse: s.Lakekeeper.Warehouse})
	id := catalog.Identifier{Namespace: ns, Name: tableName}

	// Run 1: drop, then both registers fail.
	out, err := runBergrb("run 1")
	if err == nil {
		t.Fatal("run 1: bergrb exited 0 with both registers failing")
	}
	if !strings.Contains(out, "dropping rerun."+tableName) {
		t.Errorf("run 1: stdout does not record the drop:\n%s", out)
	}
	if _, err := cat.LoadTable(ctx, id); err == nil {
		t.Fatal("run 1: the table is still in the catalog; the failure was not reproduced")
	}

	// Run 2: the catalog is healthy again but the table is gone.
	failRegister.Store(false)
	out, err = runBergrb("run 2")
	if err == nil {
		t.Fatal("run 2: bergrb exited 0 while a table it dropped is missing from the catalog")
	}
	for _, want := range []string{"table rerun." + tableName + " (table-uuid ", "is not in the catalog", seed.MetadataURI, wantNewLoc} {
		if !strings.Contains(out, want) {
			t.Errorf("run 2: stdout lacks %q:\n%s", want, out)
		}
	}
	if _, err := cat.LoadTable(ctx, id); err == nil {
		t.Error("run 2 must not register the table itself")
	}

	// The operator follows the instructions; run 3 completes the move.
	s.RegisterTable(ctx, t, ns, tableName, seed.MetadataURI)
	if _, err := runBergrb("run 3"); err != nil {
		t.Fatalf("run 3: %v", err)
	}
	tbl, err := cat.LoadTable(ctx, id)
	if err != nil {
		t.Fatalf("run 3: LoadTable: %v", err)
	}
	if tbl.MetadataLocation != wantNewLoc {
		t.Errorf("run 3: table at %q, want %q", tbl.MetadataLocation, wantNewLoc)
	}
	if err := rewrite.ValidateAfterSwap(ctx, store, wantNewLoc, rewrite.PrefixMapping{Source: srcPrefix, Target: tgtPrefix}); err != nil {
		t.Errorf("run 3: ValidateAfterSwap: %v", err)
	}
	left, err := store.ListObjects(ctx, tgtPrefix+"_bergrb/")
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Errorf("drop records left after a complete move: %s", fmt.Sprint(left))
	}
}

// TestStorage_E2E_ListMissingBucket: the dry run before a move to a bucket that
// does not exist yet lists the journal there. The S3 server must report the
// missing bucket in a way ListObjects recognises.
func TestStorage_E2E_ListMissingBucket(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping testcontainers stack test in short mode")
	}
	ctx := context.Background()
	s := harness.StartStack(ctx, t)
	_, err := s.StorageClient().ListObjects(ctx, "s3://bucket-that-does-not-exist/iceberg/_bergrb/dropped-tables/")
	if !errors.Is(err, storage.ErrNoSuchBucket) {
		t.Fatalf("want storage.ErrNoSuchBucket, got %v", err)
	}
}
