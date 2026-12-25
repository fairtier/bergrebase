package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/fairtier/bergrebase/internal/catalog"
	"github.com/fairtier/bergrebase/internal/rewrite"
	"github.com/fairtier/bergrebase/internal/storage"
)

// racingCatalog holds one table. Its swap runs during() first, which is where
// a writer's commit lands in the window the catalog cannot close: after the
// pre-swap reload, before the register.
type racingCatalog struct {
	location string
	during   func()
	swapErr  error
}

func (c *racingCatalog) ListNamespaces(context.Context, catalog.Namespace) ([]catalog.Namespace, error) {
	return nil, nil
}

func (c *racingCatalog) ListTables(context.Context, catalog.Namespace) ([]catalog.Identifier, error) {
	return []catalog.Identifier{{Namespace: []string{"db"}, Name: "orders"}}, nil
}

func (c *racingCatalog) ListViews(context.Context, catalog.Namespace) ([]catalog.Identifier, error) {
	return nil, nil
}

func (c *racingCatalog) LoadTable(_ context.Context, id catalog.Identifier) (*catalog.Table, error) {
	return &catalog.Table{Identifier: id, MetadataLocation: c.location}, nil
}

func (c *racingCatalog) SwapMetadataLocation(_ context.Context, _ catalog.Identifier, oldLocation, newLocation string) error {
	if c.during != nil {
		c.during()
	}
	if c.swapErr != nil {
		return c.swapErr
	}
	if c.location != oldLocation {
		return errors.New("drift")
	}
	c.location = newLocation
	return nil
}

const (
	guardOld = "s3://old/wh/db/orders/metadata/00001-a.metadata.json"
	guardNew = "s3://new/wh/db/orders/metadata/00001-a.metadata.json"
)

func guardStore() *memStore {
	store := newMemStore()
	store.objects[guardOld] = []byte(`{}`)
	store.objects["s3://old/wh/db/orders/metadata/00000-z.gz.metadata.json"] = []byte(`{}`)
	store.objects["s3://old/wh/db/orders/metadata/snap-1.avro"] = []byte(`x`)
	return store
}

func TestSwapGuarded(t *testing.T) {
	ctx := context.Background()
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}

	t.Run("quiet table swaps", func(t *testing.T) {
		store := guardStore()
		cat := &racingCatalog{location: guardOld}
		if err := swapGuarded(ctx, cat, store, nil, id, guardOld, guardNew); err != nil {
			t.Fatalf("swapGuarded: %v", err)
		}
		if cat.location != guardNew {
			t.Errorf("catalog at %q, want %q", cat.location, guardNew)
		}
	})

	t.Run("a commit during the swap is reported", func(t *testing.T) {
		store := guardStore()
		const commit = "s3://old/wh/db/orders/metadata/00002-b.gz.metadata.json"
		cat := &racingCatalog{location: guardOld, during: func() {
			store.objects[commit] = []byte(`{}`)
		}}
		err := swapGuarded(ctx, cat, store, nil, id, guardOld, guardNew)
		if !errors.Is(err, errConcurrentCommit) || !strings.Contains(err.Error(), commit) {
			t.Fatalf("want errConcurrentCommit naming %s, got %v", commit, err)
		}
	})

	t.Run("a writer's manifest alone is not a commit", func(t *testing.T) {
		store := guardStore()
		cat := &racingCatalog{location: guardOld, during: func() {
			store.objects["s3://old/wh/db/orders/metadata/m-new.avro"] = []byte(`x`)
		}}
		if err := swapGuarded(ctx, cat, store, nil, id, guardOld, guardNew); err != nil {
			t.Fatalf("swapGuarded: %v", err)
		}
	})

	t.Run("a listing that fails stops the swap", func(t *testing.T) {
		store := guardStore()
		store.listErr = errors.New("AccessDenied")
		cat := &racingCatalog{location: guardOld}
		err := swapGuarded(ctx, cat, store, nil, id, guardOld, guardNew)
		if err == nil || !strings.Contains(err.Error(), "not swapped") {
			t.Fatalf("want a refusal, got %v", err)
		}
		if cat.location != guardOld {
			t.Errorf("catalog moved to %q despite the refusal", cat.location)
		}
	})

	t.Run("a refused swap is passed on", func(t *testing.T) {
		store := guardStore()
		cat := &racingCatalog{location: guardOld, swapErr: errors.New("drift")}
		if err := swapGuarded(ctx, cat, store, nil, id, guardOld, guardNew); err == nil || err.Error() != "drift" {
			t.Fatalf("want the catalog's error, got %v", err)
		}
	})
}

// TestMigrate_ConcurrentCommitFailsTheRun: the whole run exits non-zero
// when a writer committed during the swap, even though the table is at
// the target.
func TestMigrate_ConcurrentCommitFailsTheRun(t *testing.T) {
	ctx := context.Background()
	store := guardStore()
	store.objects[guardOld] = []byte(`{"format-version":2,"table-uuid":"` + tableUUID + `","location":"s3://old/wh/db/orders","snapshots":[]}`)
	const commit = "s3://old/wh/db/orders/metadata/00002-b.metadata.json"
	cat := &racingCatalog{location: guardOld, during: func() {
		store.objects[commit] = []byte(`{}`)
	}}
	cfg := &config{
		catalogURI: "http://catalog.invalid", catalogWarehouse: "wh",
		sourcePrefix: "s3://old/", targetPrefix: "s3://new/",
		namespace: "db", allTables: true, noValidate: true,
	}
	journal := newDropJournal(store, cfg.targetPrefix, cfg.catalogURI, &strings.Builder{})
	engine := &rewrite.Engine{Source: store, Target: store, Opts: rewrite.Options{
		Mapping: rewrite.PrefixMapping{Source: cfg.sourcePrefix, Target: cfg.targetPrefix},
	}}
	captureLog(t)
	err := migrate(ctx, cfg, cat, engine, store, journal)
	if !errors.Is(err, errConcurrentCommit) {
		t.Fatalf("want errConcurrentCommit, got %v", err)
	}
	records, _ := store.ListObjects(ctx, cfg.targetPrefix+raceDir)
	if len(records) != 1 {
		t.Fatalf("want one race record, got %v", records)
	}

	// The rerun the review found: the table is at the target, so without the
	// record it validates bergrb's own metadata and exits 0.
	cat.during = nil
	var out strings.Builder
	journal = newDropJournal(store, cfg.targetPrefix, cfg.catalogURI, &out)
	err = migrate(ctx, cfg, cat, engine, store, journal)
	if !errors.Is(err, errUnresolvedRaces) {
		t.Fatalf("rerun: want errUnresolvedRaces, got %v", err)
	}
	for _, want := range []string{"db.orders", commit, records[0]} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("rerun stdout lacks %q:\n%s", want, out.String())
		}
	}

	// The operator decided and deleted the record: the run goes on.
	_ = store.DeleteObject(ctx, records[0])
	if err := migrate(ctx, cfg, cat, engine, store, journal); err != nil {
		t.Fatalf("after the record is deleted: %v", err)
	}
}

func TestMetadataDir(t *testing.T) {
	for in, want := range map[string]string{
		"s3://b/wh/t/metadata/v1.metadata.json":   "s3://b/wh/t/metadata/",
		"s3a://b/wh//t/metadata/v1.metadata.json": "s3a://b/wh//t/metadata/",
	} {
		if got := metadataDir(in); got != want {
			t.Errorf("metadataDir(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestSchemeRulesAgree: storage parses exactly the schemes rewrite matches as
// S3, so a path the mapping rewrites is one storage can read and write.
func TestSchemeRulesAgree(t *testing.T) {
	for _, scheme := range []string{"s3", "s3a", "s3n", "S3", "S3A", "s3N", "gs", "https", "file", "abfs", "s3x", ""} {
		_, _, err := storage.ParseS3URI(scheme + "://b/k")
		if got := err == nil; got != rewrite.IsS3Scheme(scheme) {
			t.Errorf("scheme %q: storage parses it %v, rewrite.IsS3Scheme %v", scheme, got, rewrite.IsS3Scheme(scheme))
		}
	}
}
