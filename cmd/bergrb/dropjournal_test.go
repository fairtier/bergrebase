package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/bergrebase/internal/catalog"
	"github.com/fairtier/bergrebase/internal/catalog/rest"
	"github.com/fairtier/bergrebase/internal/rewrite"
	"github.com/fairtier/bergrebase/internal/storage"
)

// memStore is an in-memory object store for both rewrite.Storage and the journal.
type memStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	listErr error
	putErr  error
	// failListOn fails only the n-th ListObjects call (1-based) when set.
	listCalls  int
	failListOn int
}

func newMemStore() *memStore { return &memStore{objects: map[string][]byte{}} }

func (m *memStore) GetObject(_ context.Context, uri string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objects[uri]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return append([]byte(nil), b...), nil
}

func (m *memStore) PutObject(_ context.Context, uri string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.putErr != nil {
		return m.putErr
	}
	m.objects[uri] = append([]byte(nil), body...)
	return nil
}

func (m *memStore) HeadObject(_ context.Context, uri string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objects[uri]
	if !ok {
		return 0, storage.ErrNotFound
	}
	return int64(len(b)), nil
}

func (m *memStore) ListObjects(_ context.Context, prefix string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listCalls++
	if m.listErr != nil || (m.failListOn != 0 && m.listCalls == m.failListOn) {
		return nil, errors.Join(m.listErr, errors.New("list failed"))
	}
	var out []string
	for uri := range m.objects {
		if strings.HasPrefix(uri, prefix) {
			out = append(out, uri)
		}
	}
	sort.Strings(out)
	return out, nil
}

func (m *memStore) DeleteObject(_ context.Context, uri string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, uri)
	return nil
}

const tableUUID = "9c12d441-03fe-4693-9a96-a0705ddf69c1"

// dropRegisterCatalog is a REST catalog that, like Polaris 1.4.0, does not
// honour register-with-overwrite. It holds one table; failRegister makes every
// plain register answer 503, as a catalog does while it restarts.
type dropRegisterCatalog struct {
	mu           sync.Mutex
	location     string // "" while the table is not registered
	failRegister bool
}

func (c *dropRegisterCatalog) set(location string, failRegister bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.location, c.failRegister = location, failRegister
}

func (c *dropRegisterCatalog) serve(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		switch {
		case r.URL.Path == "/v1/config":
			_, _ = io.WriteString(w, `{"defaults":{},"overrides":{"prefix":"wh"}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/wh/namespaces/db/tables/orders":
			if c.location == "" {
				http.Error(w, `{"error":{"type":"NoSuchTableException","code":404}}`, http.StatusNotFound)
				return
			}
			_, _ = io.WriteString(w, `{"metadata-location":"`+c.location+`","metadata":{"table-uuid":"`+tableUUID+`"}}`)
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/wh/namespaces/db/tables/orders":
			c.location = ""
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/wh/namespaces/db/register":
			if c.location != "" {
				http.Error(w, `{"error":{"type":"AlreadyExistsException","code":409}}`, http.StatusConflict)
				return
			}
			if c.failRegister {
				http.Error(w, "service unavailable", http.StatusServiceUnavailable)
				return
			}
			var body struct {
				MetadataLocation string `json:"metadata-location"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			c.location = body.MetadataLocation
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/wh/namespaces/db/tables":
			if c.location == "" {
				_, _ = io.WriteString(w, `{"identifiers":[]}`)
				return
			}
			_, _ = io.WriteString(w, `{"identifiers":[{"namespace":["db"],"name":"orders"}]}`)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/views"):
			_, _ = io.WriteString(w, `{"identifiers":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestMigrate_DroppedTableBlocksRerun is the failure the Job used to hide: the
// drop succeeds, the register and the rollback both fail, and the run exits 1.
// The catalog no longer lists the table, so a rerun used to find nothing to do
// and exit 0. It must fail, name the table and say how to register it again;
// once the table is back the rerun completes the move.
func TestMigrate_DroppedTableBlocksRerun(t *testing.T) {
	const (
		oldLoc = "s3://old/wh/db/orders/metadata/v1.metadata.json"
		newLoc = "s3://new/wh/db/orders/metadata/v1.metadata.json"
	)
	ctx := context.Background()
	store := newMemStore()
	store.objects[oldLoc] = []byte(`{"format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","location":"s3://old/wh/db/orders","snapshots":[]}`)

	cat := &dropRegisterCatalog{}
	cat.set(oldLoc, true)
	srv := cat.serve(t)

	cfg := &config{
		catalogURI: srv.URL, catalogWarehouse: "wh",
		sourcePrefix: "s3://old/", targetPrefix: "s3://new/",
		namespace: "db", allTables: true, noValidate: true,
	}
	clock := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	runOnce := func() (string, error) {
		var out bytes.Buffer
		journal := newDropJournal(store, cfg.targetPrefix, cfg.catalogURI, &out)
		journal.now = func() time.Time { return clock }
		client := rest.New(rest.Config{URI: srv.URL, Warehouse: "wh", Journal: journal})
		engine := &rewrite.Engine{Source: store, Target: store, Opts: rewrite.Options{
			Mapping: rewrite.PrefixMapping{Source: cfg.sourcePrefix, Target: cfg.targetPrefix},
		}}
		err := migrate(ctx, cfg, client, engine, store, journal)
		return out.String(), err
	}

	captureLog(t)
	// Run 1: drop, then register and rollback both fail.
	out, err := runOnce()
	if err == nil || !strings.Contains(err.Error(), "NOT in the catalog") {
		t.Fatalf("run 1: want the failed rollback, got %v", err)
	}
	if !strings.Contains(out, "dropping db.orders") || !strings.Contains(out, oldLoc) {
		t.Errorf("run 1 must say on stdout what it drops, before the drop:\n%s", out)
	}
	cat.set("", false) // the catalog is back up; the table is still gone

	// Run 2: the rerun the Job used to make. It must not exit 0.
	out, err = runOnce()
	if !errors.Is(err, errDroppedTables) {
		t.Fatalf("run 2: want errDroppedTables, got %v", err)
	}
	for _, want := range []string{"db.orders", oldLoc, newLoc, srv.URL + "/v1/<prefix>/namespaces/db/register", `"metadata-location":"` + oldLoc + `"`} {
		if !strings.Contains(out, want) {
			t.Errorf("run 2 stdout lacks %q:\n%s", want, out)
		}
	}
	if cat.location != "" {
		t.Errorf("run 2 must not touch the catalog, table is at %q", cat.location)
	}

	// The operator registers it at its old location; the next run, once the
	// record is no longer recent, clears it and completes the move.
	cat.set(oldLoc, false)
	clock = clock.Add(recentRecord + time.Minute)
	if _, err := runOnce(); err != nil {
		t.Fatalf("run 3: %v", err)
	}
	if cat.location != newLoc {
		t.Errorf("run 3: table at %q, want %q", cat.location, newLoc)
	}
	if uris, _ := store.ListObjects(ctx, cfg.targetPrefix+dropJournalDir); len(uris) != 0 {
		t.Errorf("records left after a complete move: %v", uris)
	}
}

// TestDropJournal_KilledAfterDrop: a process killed between the drop and the
// register leaves only the record. The next run must refuse.
func TestDropJournal_KilledAfterDrop(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	var out bytes.Buffer
	j := newDropJournal(store, "s3://new/", "https://catalog.example.com", &out)
	id := catalog.Identifier{Namespace: []string{"a", "b"}, Name: "t/x"}
	clock := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	j.now = func() time.Time { return clock }
	if err := j.Dropping(ctx, id, tableUUID, "s3://old/t/v1.metadata.json", "s3://new/t/v1.metadata.json"); err != nil {
		t.Fatal(err)
	}
	captureLog(t)
	clock = clock.Add(recentRecord + time.Minute)

	cat := &fakeCatalog{} // the drop went through; nothing loads
	out.Reset()
	if err := j.check(ctx, cat); !errors.Is(err, errDroppedTables) {
		t.Fatalf("want errDroppedTables, got %v", err)
	}
	if !strings.Contains(out.String(), "namespaces/a%1Fb/register") || !strings.Contains(out.String(), `"name":"t/x"`) {
		t.Errorf("instructions:\n%s", out.String())
	}

	// Registered again by hand, at either location: accounted for, record gone.
	cat.locations = map[string]string{"a.b.t/x": "s3://old/t/v1.metadata.json"}
	cat.uuids = map[string]string{"a.b.t/x": tableUUID}
	if err := j.check(ctx, cat); err != nil {
		t.Fatalf("registered table still refused: %v", err)
	}
	if len(store.objects) != 0 {
		t.Errorf("record not removed: %v", store.objects)
	}
}

// TestDropJournal_FailsClosed: a run that cannot read the records cannot know
// that no table is missing.
func TestDropJournal_FailsClosed(t *testing.T) {
	ctx := context.Background()
	captureLog(t)

	store := newMemStore()
	store.listErr = errors.New("access denied")
	if err := newDropJournal(store, "s3://new/", "", io.Discard).check(ctx, &fakeCatalog{}); err == nil {
		t.Error("a list error must fail the check")
	}

	// A missing bucket: no records for a dry run, before the new bucket
	// exists. A live run fails closed: a mistyped endpoint looks the same.
	store = newMemStore()
	store.listErr = fmt.Errorf("list: %w", storage.ErrNoSuchBucket)
	dry := newDropJournal(store, "s3://new/", "", io.Discard)
	dry.dryRun = true
	if err := dry.check(ctx, &fakeCatalog{}); err != nil {
		t.Errorf("dry run: a bucket that does not exist holds no records, got %v", err)
	}
	if err := newDropJournal(store, "s3://new/", "", io.Discard).check(ctx, &fakeCatalog{}); !errors.Is(err, storage.ErrNoSuchBucket) {
		t.Errorf("live run: a missing bucket must fail the check, got %v", err)
	}

	store = newMemStore()
	store.objects["s3://new/"+dropJournalDir+"x.json"] = []byte("not json")
	if err := newDropJournal(store, "s3://new/", "", io.Discard).check(ctx, &fakeCatalog{}); !errors.Is(err, errDroppedTables) {
		t.Errorf("an unreadable record must fail the check, got %v", err)
	}
}

// TestDropJournal_Check covers when a record may go: only for the table it was
// written for, and not while another run may be about to drop it.
func TestDropJournal_Check(t *testing.T) {
	const (
		oldLoc  = "s3://old/db/orders/metadata/v1.metadata.json"
		newLoc  = "s3://new/db/orders/metadata/v1.metadata.json"
		later   = "s3://new/db/orders/metadata/v2.metadata.json"
		otherID = "11111111-2222-3333-4444-555555555555"
	)
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}
	for name, tc := range map[string]struct {
		age      time.Duration
		recUUID  string
		location string // "" means the table does not load
		uuid     string
		wantErr  bool
		wantKept bool
		wantOut  string
		wantLog  string
	}{
		"registered again, then committed to": {age: time.Hour, recUUID: tableUUID, location: later, uuid: tableUUID},
		"registered again without uuids":      {age: time.Hour, location: oldLoc},
		"a new table under the name": {
			age: time.Hour, recUUID: tableUUID, location: later, uuid: otherID,
			wantErr: true, wantKept: true, wantOut: "a different table", wantLog: otherID,
		},
		"a new table, no uuids, elsewhere": {
			age: time.Hour, location: "s3://new/db/orders/metadata/other.metadata.json",
			wantErr: true, wantKept: true, wantOut: "a different table",
		},
		"recent, table loads": {age: time.Minute, recUUID: tableUUID, location: oldLoc, uuid: tableUUID, wantKept: true},
		"recent, table gone": {
			age: time.Minute, recUUID: tableUUID,
			wantErr: true, wantKept: true, wantOut: oldLoc, wantLog: "another run may be swapping it",
		},
	} {
		t.Run(name, func(t *testing.T) {
			log := captureLog(t)
			ctx := context.Background()
			store := newMemStore()
			var out bytes.Buffer
			j := newDropJournal(store, "s3://new/", "https://catalog.example.com", &out)
			clock := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
			j.now = func() time.Time { return clock }
			if err := j.Dropping(ctx, id, tc.recUUID, oldLoc, newLoc); err != nil {
				t.Fatal(err)
			}
			clock = clock.Add(tc.age)
			out.Reset()

			cat := &fakeCatalog{}
			if tc.location != "" {
				cat.locations = map[string]string{"db.orders": tc.location}
				cat.uuids = map[string]string{"db.orders": tc.uuid}
			}
			err := j.check(ctx, cat)
			if tc.wantErr != errors.Is(err, errDroppedTables) {
				t.Errorf("check error = %v, want error %v", err, tc.wantErr)
			}
			if _, kept := store.objects[j.recordURI(id)]; kept != tc.wantKept {
				t.Errorf("record kept = %v, want %v", kept, tc.wantKept)
			}
			if !strings.Contains(out.String(), tc.wantOut) {
				t.Errorf("stdout lacks %q:\n%s", tc.wantOut, out.String())
			}
			if !strings.Contains(log.String(), tc.wantLog) {
				t.Errorf("log lacks %q:\n%s", tc.wantLog, log.String())
			}
		})
	}
}
