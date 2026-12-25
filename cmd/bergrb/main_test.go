package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/fairtier/bergrebase/internal/catalog"
)

func TestValidate_AllNamespacesMatrix(t *testing.T) {
	base := func() config {
		return config{
			catalogURI:       "http://x",
			catalogWarehouse: "wh",
			sourcePrefix:     "s3://a/",
			targetPrefix:     "s3://b/",
		}
	}

	cases := []struct {
		name    string
		mut     func(*config)
		wantErr string // substring; "" means must succeed
	}{
		{
			name: "all-namespaces alone is enough",
			mut: func(c *config) {
				c.allNamespaces = true
			},
		},
		{
			name: "all-namespaces conflicts with --namespace",
			mut: func(c *config) {
				c.allNamespaces = true
				c.namespace = "db"
			},
			wantErr: "mutually exclusive",
		},
		{
			name: "all-namespaces conflicts with --table",
			mut: func(c *config) {
				c.allNamespaces = true
				c.table = "orders"
			},
			wantErr: "mutually exclusive",
		},
		{
			name: "all-namespaces conflicts with --all-tables",
			mut: func(c *config) {
				c.allNamespaces = true
				c.allTables = true
			},
			wantErr: "mutually exclusive",
		},
		{
			name: "single-namespace path still requires --namespace",
			mut: func(c *config) {
				c.allTables = true
			},
			wantErr: "--namespace",
		},
		{
			name: "single-namespace path requires --table xor --all-tables",
			mut: func(c *config) {
				c.namespace = "db"
			},
			wantErr: "--table or --all-tables",
		},
		{
			name: "single-namespace happy path with --all-tables",
			mut: func(c *config) {
				c.namespace = "db"
				c.allTables = true
			},
		},
		{
			name: "single-namespace happy path with --table",
			mut: func(c *config) {
				c.namespace = "db"
				c.table = "orders"
			},
		},
		{
			name: "source prefix without trailing slash rejected",
			mut: func(c *config) {
				c.namespace = "db"
				c.table = "orders"
				c.sourcePrefix = "s3://a/warehouse"
			},
			wantErr: "must end with '/'",
		},
		{
			name: "target prefix without trailing slash rejected",
			mut: func(c *config) {
				c.namespace = "db"
				c.table = "orders"
				c.targetPrefix = "s3://b/warehouse"
			},
			wantErr: "must end with '/'",
		},
		{
			name: "target nested under source rejected (breaks idempotency)",
			mut: func(c *config) {
				c.namespace = "db"
				c.table = "orders"
				c.sourcePrefix = "s3://b/x/"
				c.targetPrefix = "s3://b/x/deep/"
			},
			wantErr: "must not be nested",
		},
		{
			name: "source nested under target rejected",
			mut: func(c *config) {
				c.namespace = "db"
				c.table = "orders"
				c.sourcePrefix = "s3://b/x/deep/"
				c.targetPrefix = "s3://b/x/"
			},
			wantErr: "must not be nested",
		},
		{
			// s3a:// is the same location as s3://: nested all the same.
			name: "target nested under source through a scheme alias rejected",
			mut: func(c *config) {
				c.namespace = "db"
				c.table = "orders"
				c.sourcePrefix = "s3a://b/x/"
				c.targetPrefix = "s3://b/x/deep/"
			},
			wantErr: "must not be nested",
		},
		{
			name: "source and target equal but for the scheme's spelling rejected",
			mut: func(c *config) {
				c.namespace = "db"
				c.table = "orders"
				c.sourcePrefix = "s3n://b/x/"
				c.targetPrefix = "S3://b/x/"
			},
			wantErr: "must differ",
		},
		{
			name: "s3a prefixes accepted",
			mut: func(c *config) {
				c.namespace = "db"
				c.table = "orders"
				c.sourcePrefix = "s3a://a/"
				c.targetPrefix = "s3a://b/"
			},
		},
		{
			name: "a prefix that is not S3 rejected",
			mut: func(c *config) {
				c.namespace = "db"
				c.table = "orders"
				c.targetPrefix = "gs://b/"
			},
			wantErr: "must start with s3://",
		},
		{
			name: "negative max-object-size rejected",
			mut: func(c *config) {
				c.namespace = "db"
				c.table = "orders"
				c.maxObjectSize = -1
			},
			wantErr: "--max-object-size",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := base()
			tc.mut(&c)
			err := c.validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("expected ok, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

// fakeCatalog implements catalog.Catalog for selectBatches /
// listAllNamespaces tests. It returns the configured nested namespace
// tree and a per-namespace table list. Only the read methods are wired.
type fakeCatalog struct {
	// children maps a parent namespace key (joined with ".") to its
	// immediate children. The empty key holds the root listing.
	children map[string][]catalog.Namespace
	// tables maps a namespace key to its tables.
	tables map[string][]catalog.Identifier
	// views maps a namespace key to its views; viewsErr fails the listing.
	views    map[string][]catalog.Identifier
	viewsErr map[string]error
	// locations maps a qualified table name to its metadata location. A table
	// without one fails to load.
	locations map[string]string
	// uuids maps a qualified table name to its table-uuid.
	uuids map[string]string
}

func nsKey(ns catalog.Namespace) string { return strings.Join(ns, ".") }

func (f *fakeCatalog) ListNamespaces(_ context.Context, parent catalog.Namespace) ([]catalog.Namespace, error) {
	return f.children[nsKey(parent)], nil
}

func (f *fakeCatalog) ListTables(_ context.Context, ns catalog.Namespace) ([]catalog.Identifier, error) {
	return f.tables[nsKey(ns)], nil
}

func (f *fakeCatalog) ListViews(_ context.Context, ns catalog.Namespace) ([]catalog.Identifier, error) {
	return f.views[nsKey(ns)], f.viewsErr[nsKey(ns)]
}

func (f *fakeCatalog) LoadTable(_ context.Context, id catalog.Identifier) (*catalog.Table, error) {
	loc, ok := f.locations[qualifiedName(id)]
	if !ok {
		return nil, errors.New("no such table")
	}
	return &catalog.Table{Identifier: id, MetadataLocation: loc, TableUUID: f.uuids[qualifiedName(id)]}, nil
}

func (f *fakeCatalog) SwapMetadataLocation(_ context.Context, _ catalog.Identifier, _, _ string) error {
	return nil
}

func TestListAllNamespaces_BFSDescendsIntoNested(t *testing.T) {
	cat := &fakeCatalog{
		children: map[string][]catalog.Namespace{
			"":                  {{"bronze"}, {"silver"}, {"analytics"}},
			"bronze":            nil,
			"silver":            nil,
			"analytics":         {{"analytics", "exports"}},
			"analytics.exports": nil,
		},
	}
	got, err := listAllNamespaces(context.Background(), cat)
	if err != nil {
		t.Fatalf("listAllNamespaces: %v", err)
	}
	want := []catalog.Namespace{
		{"bronze"}, {"silver"}, {"analytics"}, {"analytics", "exports"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if strings.Join(got[i], ".") != strings.Join(want[i], ".") {
			t.Errorf("[%d] = %v, want %v", i, got[i], want[i])
		}
	}
}

// TestListAllNamespaces_CycleGuard feeds the BFS a catalog that lists a
// namespace under itself; without the visited set the walk would loop
// forever.
func TestListAllNamespaces_CycleGuard(t *testing.T) {
	cat := &fakeCatalog{
		children: map[string][]catalog.Namespace{
			"":            {{"loopy"}},
			"loopy":       {{"loopy"}, {"loopy", "child"}},
			"loopy.child": nil,
		},
	}
	got, err := listAllNamespaces(context.Background(), cat)
	if err != nil {
		t.Fatalf("listAllNamespaces: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d namespaces, want 2 (loopy, loopy.child): %+v", len(got), got)
	}
}

func TestSelectBatches_AllNamespaces(t *testing.T) {
	cat := &fakeCatalog{
		children: map[string][]catalog.Namespace{
			"":                  {{"bronze"}, {"analytics"}},
			"bronze":            nil,
			"analytics":         {{"analytics", "exports"}},
			"analytics.exports": nil,
		},
		tables: map[string][]catalog.Identifier{
			"bronze": {
				{Namespace: []string{"bronze"}, Name: "orders"},
				{Namespace: []string{"bronze"}, Name: "customers"},
			},
			"analytics":         {},
			"analytics.exports": {{Namespace: []string{"analytics", "exports"}, Name: "metrics"}},
		},
	}
	cfg := &config{allNamespaces: true}
	batches, err := selectBatches(context.Background(), cat, cfg)
	if err != nil {
		t.Fatalf("selectBatches: %v", err)
	}
	if len(batches) != 3 {
		t.Fatalf("got %d batches, want 3: %+v", len(batches), batches)
	}
	wantCounts := []int{2, 0, 1}
	for i, b := range batches {
		if len(b.tables) != wantCounts[i] {
			t.Errorf("batch[%d] (%s): %d tables, want %d",
				i, namespaceLabel(b.ns), len(b.tables), wantCounts[i])
		}
	}
}

// captureLog sends the default logger to a buffer for the length of a test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

func TestCheckComplete(t *testing.T) {
	id := func(name string) catalog.Identifier {
		return catalog.Identifier{Namespace: []string{"db"}, Name: name}
	}
	const at, behind = "s3://new/x.metadata.json", "s3://old/x.metadata.json"
	for name, tc := range map[string]struct {
		listed    []catalog.Identifier
		locations map[string]string
		moved     []catalog.Identifier
		names     string // the table an error has to name; "" means complete
	}{
		"everything moved": {
			[]catalog.Identifier{id("a"), id("b")}, map[string]string{"db.a": at, "db.b": at}, []catalog.Identifier{id("a"), id("b")}, "",
		},
		"created at the target meanwhile": {
			[]catalog.Identifier{id("a"), id("b")}, map[string]string{"db.a": at, "db.b": at}, []catalog.Identifier{id("a")}, "",
		},
		"never listed before": {
			[]catalog.Identifier{id("a"), id("b")}, map[string]string{"db.a": at, "db.b": behind}, []catalog.Identifier{id("a")}, "db.b",
		},
		"swapped back after the move": {
			[]catalog.Identifier{id("a")}, map[string]string{"db.a": behind}, []catalog.Identifier{id("a")}, "db.a",
		},
		"gone after the move": {
			[]catalog.Identifier{id("a")}, map[string]string{"db.a": at}, []catalog.Identifier{id("a"), id("b")}, "db.b",
		},
		"cannot be loaded": {
			[]catalog.Identifier{id("a")}, nil, []catalog.Identifier{id("a")}, "db.a",
		},
	} {
		t.Run(name, func(t *testing.T) {
			log := captureLog(t)
			cat := &fakeCatalog{
				children:  map[string][]catalog.Namespace{"": {{"db"}}},
				tables:    map[string][]catalog.Identifier{"db": tc.listed},
				locations: tc.locations,
			}
			err := checkComplete(context.Background(), cat, &config{allNamespaces: true, targetPrefix: "s3://new/"}, tc.moved)
			if tc.names == "" {
				if err != nil {
					t.Fatalf("complete move refused: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "1 tables") || !strings.Contains(log.String(), `"table":"`+tc.names+`"`) {
				t.Fatalf("err = %v, want one table, %s\n%s", err, tc.names, log)
			}
		})
	}
}

func TestWarnViews(t *testing.T) {
	log := captureLog(t)
	cat := &fakeCatalog{
		views: map[string][]catalog.Identifier{
			"a": {{Namespace: []string{"a"}, Name: "v1"}, {Namespace: []string{"a"}, Name: "v2"}},
		},
		viewsErr: map[string]error{"b": errors.New("404 no views here")},
	}
	warnViews(context.Background(), cat, []nsBatch{{ns: []string{"a"}}, {ns: []string{"b"}}, {ns: []string{"c"}}})
	for _, want := range []string{`"count":2,"views":["a.v1","a.v2"]`, `"count":1,"namespaces":["b"]`, "404 no views here"} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("log does not contain %s:\n%s", want, log)
		}
	}
	log.Reset()
	warnViews(context.Background(), cat, []nsBatch{{ns: []string{"c"}}})
	if log.Len() != 0 {
		t.Errorf("warned without views: %s", log)
	}
}
