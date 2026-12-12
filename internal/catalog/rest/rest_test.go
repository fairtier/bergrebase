package rest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/fairtier/bergrebase/internal/catalog"
)

// fakeServer is a small dispatcher used by the REST tests. Each handler
// writes its own response; the dispatcher records every request so the
// test can assert sequencing (drop-then-register).
type fakeServer struct {
	t      *testing.T
	srv    *httptest.Server
	calls  []recordedCall
	prefix string

	// disableAtomic makes register?overwrite=true respond as if the server
	// doesn't honour the query parameter — i.e. it returns 409
	// AlreadyExistsException, the same shape Iceberg REST servers emit
	// when the table already exists. The Client treats this as the
	// "fall back to drop+register" signature. Set this in tests that
	// want to exercise the legacy drop+register path deterministically.
	disableAtomic bool

	// Per-handler overrides (set by individual tests).
	registerHandler   func(w http.ResponseWriter, r *http.Request)
	dropHandler       func(w http.ResponseWriter, r *http.Request)
	loadHandler       func(w http.ResponseWriter, r *http.Request)
	listHandler       func(w http.ResponseWriter, r *http.Request)
	namespacesHandler func(w http.ResponseWriter, r *http.Request)
}

type recordedCall struct {
	Method string
	Path   string
	Query  string
	Body   string
}

func newFakeServer(t *testing.T) *fakeServer {
	t.Helper()
	f := &fakeServer{t: t, prefix: "ws-001"}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/config", func(w http.ResponseWriter, r *http.Request) {
		f.record(r)
		_ = json.NewEncoder(w).Encode(configResponse{
			Defaults:  map[string]string{},
			Overrides: map[string]string{},
			Prefix:    f.prefix,
		})
	})
	mux.HandleFunc("/v1/"+f.prefix+"/", func(w http.ResponseWriter, r *http.Request) {
		f.record(r)
		switch {
		case strings.HasSuffix(r.URL.Path, "/register") && r.Method == http.MethodPost:
			if f.registerHandler != nil {
				f.registerHandler(w, r)
				return
			}
			if f.disableAtomic && r.URL.Query().Get("overwrite") == "true" {
				http.Error(w, `{"error":{"message":"AlreadyExistsException: table already exists","code":409,"type":"AlreadyExistsException"}}`, http.StatusConflict)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"metadata-location":"s3://new/x.json","metadata":{}}`))
		case strings.HasSuffix(r.URL.Path, "/namespaces") && r.Method == http.MethodGet:
			if f.namespacesHandler != nil {
				f.namespacesHandler(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"namespaces": [][]string{
					{"bronze"},
					{"silver"},
					{"analytics"},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/tables") && r.Method == http.MethodGet:
			if f.listHandler != nil {
				f.listHandler(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"identifiers": []map[string]any{
					{"namespace": []string{"db"}, "name": "orders"},
					{"namespace": []string{"db"}, "name": "customers"},
				},
			})
		case strings.Contains(r.URL.Path, "/tables/") && r.Method == http.MethodGet:
			if f.loadHandler != nil {
				f.loadHandler(w, r)
				return
			}
			_, _ = w.Write([]byte(`{"metadata-location":"s3://old/v1.metadata.json","metadata":{"current-snapshot-id":42}}`))
		case strings.Contains(r.URL.Path, "/tables/") && r.Method == http.MethodDelete:
			if f.dropHandler != nil {
				f.dropHandler(w, r)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	})
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeServer) record(r *http.Request) {
	body := ""
	if r.Body != nil {
		b, _ := io.ReadAll(r.Body)
		body = string(b)
		// Restore body so downstream handlers can read it too.
		r.Body = io.NopCloser(strings.NewReader(body))
	}
	f.calls = append(f.calls, recordedCall{
		Method: r.Method,
		Path:   r.URL.Path,
		Query:  r.URL.RawQuery,
		Body:   body,
	})
}

func TestClient_LoadTable(t *testing.T) {
	f := newFakeServer(t)
	c := New(Config{URI: f.srv.URL, Warehouse: "wh", Token: "test-token"})
	ctx := context.Background()

	tbl, err := c.LoadTable(ctx, catalog.Identifier{Namespace: []string{"db"}, Name: "orders"})
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	if tbl.MetadataLocation != "s3://old/v1.metadata.json" {
		t.Errorf("metadata location: %s", tbl.MetadataLocation)
	}
	if tbl.CurrentSnapshotID == nil || *tbl.CurrentSnapshotID != 42 {
		t.Errorf("current snapshot id: %v", tbl.CurrentSnapshotID)
	}

	// Verify token + prefix made it onto the wire.
	tableCall := lastCallMatching(f.calls, "/tables/orders")
	if tableCall.Path != "/v1/ws-001/namespaces/db/tables/orders" {
		t.Errorf("path = %q", tableCall.Path)
	}
}

func TestClient_ListTables(t *testing.T) {
	f := newFakeServer(t)
	c := New(Config{URI: f.srv.URL, Warehouse: "wh", Token: "tok"})
	out, err := c.ListTables(context.Background(), []string{"db"})
	if err != nil {
		t.Fatalf("ListTables: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("got %d, want 2: %+v", len(out), out)
	}
	want := []string{"orders", "customers"}
	for i, w := range want {
		if out[i].Name != w {
			t.Errorf("[%d] = %q, want %q", i, out[i].Name, w)
		}
	}
}

func TestClient_ListNamespaces_Top(t *testing.T) {
	f := newFakeServer(t)
	c := New(Config{URI: f.srv.URL, Warehouse: "wh", Token: "tok"})
	out, err := c.ListNamespaces(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListNamespaces: %v", err)
	}
	want := [][]string{{"bronze"}, {"silver"}, {"analytics"}}
	if len(out) != len(want) {
		t.Fatalf("got %d, want %d: %+v", len(out), len(want), out)
	}
	for i, w := range want {
		if !sliceEq(out[i], w) {
			t.Errorf("[%d] = %v, want %v", i, out[i], w)
		}
	}
	call := lastCallMatching(f.calls, "/namespaces")
	if call.Path != "/v1/ws-001/namespaces" {
		t.Errorf("path = %q, want /v1/ws-001/namespaces", call.Path)
	}
	if call.Query != "" {
		t.Errorf("top-level call must not carry parent, got query %q", call.Query)
	}
}

// TestClient_ListNamespaces_NestedParent verifies that a multipart parent
// is encoded with the spec-mandated U+001F separator in the parent query
// value.
func TestClient_ListNamespaces_NestedParent(t *testing.T) {
	f := newFakeServer(t)
	f.namespacesHandler = func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"namespaces": [][]string{
				{"analytics", "exports", "eu"},
			},
		})
	}
	c := New(Config{URI: f.srv.URL, Token: "tok"})
	out, err := c.ListNamespaces(context.Background(), []string{"analytics", "exports"})
	if err != nil {
		t.Fatalf("ListNamespaces: %v", err)
	}
	if len(out) != 1 || !sliceEq(out[0], []string{"analytics", "exports", "eu"}) {
		t.Fatalf("unexpected children: %+v", out)
	}
	call := lastCallMatching(f.calls, "/namespaces")
	// url.Values escapes U+001F as %1F in query values.
	if !strings.Contains(strings.ToUpper(call.Query), "PARENT=ANALYTICS%1FEXPORTS") {
		t.Errorf("query must encode multipart parent with U+001F, got %q", call.Query)
	}
}

// TestClient_ListNamespaces_SinglePartParent verifies a single-element
// parent is sent verbatim (no separator) since there is nothing to join.
func TestClient_ListNamespaces_SinglePartParent(t *testing.T) {
	f := newFakeServer(t)
	f.namespacesHandler = func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"namespaces": [][]string{}})
	}
	c := New(Config{URI: f.srv.URL})
	if _, err := c.ListNamespaces(context.Background(), []string{"analytics"}); err != nil {
		t.Fatalf("ListNamespaces: %v", err)
	}
	call := lastCallMatching(f.calls, "/namespaces")
	if call.Query != "parent=analytics" {
		t.Errorf("query = %q, want parent=analytics", call.Query)
	}
}

// pagedServer serves one listing in pages. next maps the pageToken a request
// carries to the token its response hands out; a token missing from it gets a
// 500. Each page holds one entry, named after the token that asked for it.
func pagedServer(t *testing.T, next map[string]string) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/config") {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		asked := r.URL.Query().Get("pageToken")
		token, ok := next[asked]
		if !ok {
			http.Error(w, "page store down", http.StatusInternalServerError)
			return
		}
		// Every page of a nested listing has to name the parent again.
		ns := []string{"p" + asked}
		if parent := r.URL.Query().Get("parent"); parent != "" {
			ns = append(strings.Split(parent, "\x1f"), ns...)
		}
		resp := map[string]any{"next-page-token": token}
		if token == "" {
			resp["next-page-token"] = nil
		}
		if strings.HasSuffix(r.URL.Path, "/namespaces") {
			resp["namespaces"] = [][]string{ns}
		} else {
			resp["identifiers"] = []map[string]any{{"namespace": []string{"db"}, "name": "p" + asked}}
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	t.Cleanup(srv.Close)
	return New(Config{URI: srv.URL})
}

// A catalog may page a listing nobody asked it to page. Each listing has to come
// back whole or as an error: a short one makes bergrb leave tables behind.
func TestClient_ListingsReadEveryPage(t *testing.T) {
	ctx := context.Background()
	identifiers := func(ids []catalog.Identifier, err error) ([]string, error) {
		var names []string
		for _, id := range ids {
			names = append(names, id.Name)
		}
		return names, err
	}
	namespaces := func(nss []catalog.Namespace, err error) ([]string, error) {
		var names []string
		for _, ns := range nss {
			names = append(names, strings.Join(ns, "."))
		}
		return names, err
	}
	listings := map[string]struct {
		list   func(c *Client) ([]string, error)
		prefix string
	}{
		"tables":            {func(c *Client) ([]string, error) { return identifiers(c.ListTables(ctx, []string{"db"})) }, ""},
		"views":             {func(c *Client) ([]string, error) { return identifiers(c.ListViews(ctx, []string{"db"})) }, ""},
		"namespaces":        {func(c *Client) ([]string, error) { return namespaces(c.ListNamespaces(ctx, nil)) }, ""},
		"nested namespaces": {func(c *Client) ([]string, error) { return namespaces(c.ListNamespaces(ctx, []string{"a", "b"})) }, "a.b."},
	}
	for name, l := range listings {
		t.Run(name, func(t *testing.T) {
			got, err := l.list(pagedServer(t, map[string]string{"": "2&x=/+", "2&x=/+": "3", "3": ""}))
			if err != nil {
				t.Fatal(err)
			}
			if want := []string{l.prefix + "p", l.prefix + "p2&x=/+", l.prefix + "p3"}; !sliceEq(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
			for what, next := range map[string]map[string]string{
				"page 2":   {"": "2"},                     // the second page fails
				"repeated": {"": "2", "2": "3", "3": "2"}, // the tokens go in a circle
			} {
				got, err := l.list(pagedServer(t, next))
				if err == nil || !strings.Contains(err.Error(), what) || len(got) != 0 {
					t.Errorf("%s: got %v, %v; want no entries and an error", what, got, err)
				}
			}
		})
	}
}

func TestClient_SwapMetadataLocation_HappyPath(t *testing.T) {
	f := newFakeServer(t)
	// Force the legacy drop+register path: the atomic-vs-fallback flow
	// has its own dedicated tests below; this one asserts the
	// drop+register call sequence specifically.
	f.disableAtomic = true
	c := New(Config{URI: f.srv.URL, Token: "t"})
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}
	if err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json"); err != nil {
		t.Fatalf("Swap: %v", err)
	}

	// Sequence: config, pre-swap reload, atomic-probe (409),
	// drop, register.
	want := []string{
		"GET /v1/config",
		"GET /v1/ws-001/namespaces/db/tables/orders",
		"POST /v1/ws-001/namespaces/db/register", // probe (overwrite=true → 409)
		"DELETE /v1/ws-001/namespaces/db/tables/orders",
		"POST /v1/ws-001/namespaces/db/register", // fallback register
	}
	got := []string{}
	for _, c := range f.calls {
		got = append(got, c.Method+" "+c.Path)
	}
	if !sliceEq(got, want) {
		t.Errorf("call sequence:\n got=%v\nwant=%v", got, want)
	}

	// The fallback register (the second POST /register) must NOT carry
	// the overwrite query — that's the actual legacy path.
	var regCalls []recordedCall
	for _, c := range f.calls {
		if c.Method == http.MethodPost && strings.HasSuffix(c.Path, "/register") {
			regCalls = append(regCalls, c)
		}
	}
	if len(regCalls) != 2 {
		t.Fatalf("want 2 register calls (probe + fallback), got %d", len(regCalls))
	}
	if regCalls[0].Query != "overwrite=true" {
		t.Errorf("probe register should carry overwrite=true, got %q", regCalls[0].Query)
	}
	if regCalls[1].Query != "" {
		t.Errorf("fallback register should not carry query, got %q", regCalls[1].Query)
	}
	if !strings.Contains(regCalls[1].Body, `"name":"orders"`) || !strings.Contains(regCalls[1].Body, `"metadata-location":"s3://new/v2.metadata.json"`) {
		t.Errorf("register body: %s", regCalls[1].Body)
	}
	dropCall := lastCallMatching(f.calls, "/tables/orders")
	if dropCall.Query != "purgeRequested=false" {
		t.Errorf("drop query %q must include purgeRequested=false", dropCall.Query)
	}
}

// TestClient_SwapMetadataLocation_DetectsDrift: if a writer commits a
// new snapshot between the caller's LoadTable and SwapMetadataLocation,
// the catalog's pointer will have moved. The swap must detect this and
// refuse before drop.
func TestClient_SwapMetadataLocation_DetectsDrift(t *testing.T) {
	f := newFakeServer(t)
	// Pre-swap LoadTable returns a different metadata-location than the
	// caller passed as oldLocation — i.e. someone else committed.
	f.loadHandler = func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"metadata-location":"s3://old/v3.metadata.json","metadata":{}}`))
	}
	c := New(Config{URI: f.srv.URL, Token: "t"})
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}
	err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json")
	if !errors.Is(err, ErrCatalogDrift) {
		t.Fatalf("expected ErrCatalogDrift, got %v", err)
	}
	// Drop / register must not have run.
	for _, c := range f.calls {
		if c.Method == http.MethodDelete {
			t.Errorf("DROP fired despite drift: %+v", c)
		}
		if c.Method == http.MethodPost && strings.Contains(c.Path, "/register") {
			t.Errorf("REGISTER fired despite drift: %+v", c)
		}
	}
}

func TestClient_SwapMetadataLocation_RegisterFails_RollsBack(t *testing.T) {
	f := newFakeServer(t)
	var registerCalls atomic.Int32
	f.registerHandler = func(w http.ResponseWriter, r *http.Request) {
		n := registerCalls.Add(1)
		// First call is the atomic probe; respond 409 to force the
		// fallback path so the test exercises drop+register's rollback.
		if n == 1 && r.URL.Query().Get("overwrite") == "true" {
			http.Error(w, `AlreadyExistsException`, http.StatusConflict)
			return
		}
		body, _ := io.ReadAll(r.Body)
		switch {
		case strings.Contains(string(body), "s3://new/v2.metadata.json"):
			http.Error(w, "boom", http.StatusInternalServerError)
		default:
			// Rollback succeeds.
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"metadata-location":"s3://old/v1.metadata.json","metadata":{}}`))
		}
	}

	c := New(Config{URI: f.srv.URL, Token: "t"})
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}
	err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json")
	if err == nil {
		t.Fatal("expected register failure to surface as error")
	}
	if !strings.Contains(err.Error(), "rolled back") {
		t.Errorf("error should mention rollback: %v", err)
	}
	// Probe (1, 409) + initial fallback register (2, 500) + rollback (3, 200).
	if got := registerCalls.Load(); got != 3 {
		t.Errorf("register attempts: got %d, want 3 (probe + initial + rollback)", got)
	}
}

// TestClient_SwapMetadataLocation_AtomicHappyPath verifies that against
// a server that supports register?overwrite=true the swap is a single
// POST — no DELETE, and the Client caches swapMode=atomic for future
// calls. This is the main Polaris / recent-Lakekeeper path.
func TestClient_SwapMetadataLocation_AtomicHappyPath(t *testing.T) {
	f := newFakeServer(t)
	c := New(Config{URI: f.srv.URL, Token: "t"})
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}
	if err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json"); err != nil {
		t.Fatalf("Swap: %v", err)
	}

	// Sequence: config, pre-swap reload, atomic register. NO drop.
	want := []string{
		"GET /v1/config",
		"GET /v1/ws-001/namespaces/db/tables/orders",
		"POST /v1/ws-001/namespaces/db/register",
	}
	got := []string{}
	for _, c := range f.calls {
		got = append(got, c.Method+" "+c.Path)
	}
	if !sliceEq(got, want) {
		t.Errorf("call sequence:\n got=%v\nwant=%v", got, want)
	}
	for _, c := range f.calls {
		if c.Method == http.MethodDelete {
			t.Errorf("atomic path must not DELETE: %+v", c)
		}
	}
	regCall := lastCallMatching(f.calls, "/register")
	if regCall.Query != "overwrite=true" {
		t.Errorf("register query = %q, want overwrite=true", regCall.Query)
	}
	// Lakekeeper reads overwrite from the body only.
	if !strings.Contains(regCall.Body, `"overwrite":true`) {
		t.Errorf("register body = %s, want \"overwrite\":true", regCall.Body)
	}
}

// TestClient_SwapMetadataLocation_FallbackOnAlreadyExists verifies that
// a 409 / AlreadyExistsException on the atomic probe makes the Client
// fall back to drop+register for this swap and cache the decision so
// subsequent swaps skip the probe entirely.
func TestClient_SwapMetadataLocation_FallbackOnAlreadyExists(t *testing.T) {
	f := newFakeServer(t)
	f.disableAtomic = true
	c := New(Config{URI: f.srv.URL, Token: "t"})
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}

	// First swap: probe → 409 → drop + register fallback.
	if err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json"); err != nil {
		t.Fatalf("first swap: %v", err)
	}
	first := append([]string(nil), formatCalls(f.calls)...)
	want := []string{
		"GET /v1/config",
		"GET /v1/ws-001/namespaces/db/tables/orders",
		"POST /v1/ws-001/namespaces/db/register",        // probe
		"DELETE /v1/ws-001/namespaces/db/tables/orders", // drop
		"POST /v1/ws-001/namespaces/db/register",        // fallback register
	}
	if !sliceEq(first, want) {
		t.Errorf("first swap calls:\n got=%v\nwant=%v", first, want)
	}

	// Second swap: cached decision → drop + register, no probe.
	f.calls = nil
	if err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json"); err != nil {
		t.Fatalf("second swap: %v", err)
	}
	second := formatCalls(f.calls)
	wantSecond := []string{
		"GET /v1/ws-001/namespaces/db/tables/orders",
		"DELETE /v1/ws-001/namespaces/db/tables/orders",
		"POST /v1/ws-001/namespaces/db/register",
	}
	if !sliceEq(second, wantSecond) {
		t.Errorf("second swap calls:\n got=%v\nwant=%v", second, wantSecond)
	}
	for _, c := range f.calls {
		if c.Method == http.MethodPost && strings.HasSuffix(c.Path, "/register") && c.Query == "overwrite=true" {
			t.Errorf("second swap must skip atomic probe: %+v", c)
		}
	}
}

// TestClient_SwapMetadataLocation_FallbackOnBadRequest verifies that a
// server rejecting the unknown `overwrite` query parameter with 400
// still gets the drop+register fallback (for this swap only, so the mode
// is not cached).
func TestClient_SwapMetadataLocation_FallbackOnBadRequest(t *testing.T) {
	f := newFakeServer(t)
	f.registerHandler = func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("overwrite") == "true" {
			http.Error(w, `{"error":{"message":"unknown query parameter: overwrite","code":400}}`, http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"metadata-location":"s3://new/x.json","metadata":{}}`))
	}
	c := New(Config{URI: f.srv.URL, Token: "t"})
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}
	if err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json"); err != nil {
		t.Fatalf("Swap: %v", err)
	}
	want := []string{
		"GET /v1/config",
		"GET /v1/ws-001/namespaces/db/tables/orders",
		"POST /v1/ws-001/namespaces/db/register",        // probe → 400
		"DELETE /v1/ws-001/namespaces/db/tables/orders", // drop
		"POST /v1/ws-001/namespaces/db/register",        // fallback register
	}
	if got := formatCalls(f.calls); !sliceEq(got, want) {
		t.Errorf("call sequence:\n got=%v\nwant=%v", got, want)
	}
	if got := c.swapMode.Load(); got != swapModeUnknown {
		t.Errorf("swapMode should stay unknown after a 400 probe, got %d", got)
	}
}

// TestClient_SwapMetadataLocation_BadLocationNeverDrops: a 400 about the new
// location is not a server without overwrite support. Falling back would drop
// the table, and a catalog already switched to the new bucket refuses the old
// location too, so the rollback could not put it back.
func TestClient_SwapMetadataLocation_BadLocationNeverDrops(t *testing.T) {
	for name, message := range map[string]string{
		"unreadable": `IO error at s3://new/v2.metadata.json: Unknown S3 error during head operation: NotFound`,
		"outside":    `Provided location s3://new/v2.metadata.json is not a valid sublocation of the storage profile s3://old`,
		"names only": `Table overwrite_log: cannot read s3://new/overwrite/v2.metadata.json`,
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeServer(t)
			f.registerHandler = func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, message, http.StatusBadRequest)
			}
			c := New(Config{URI: f.srv.URL, Token: "t"})
			id := catalog.Identifier{Namespace: []string{"db"}, Name: "overwrite_log"}
			err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/overwrite/v2.metadata.json")
			if err == nil || !strings.Contains(err.Error(), "atomic register") {
				t.Errorf("want the register error, got %v", err)
			}
			for _, call := range f.calls {
				if call.Method == http.MethodDelete {
					t.Errorf("dropped the table over a bad location: %+v", call)
				}
			}
		})
	}
}

// TestClient_SwapMetadataLocation_AtomicCachedAfterSuccess verifies that
// after a successful atomic swap the second swap on the same Client
// goes straight to register?overwrite=true without re-probing.
func TestClient_SwapMetadataLocation_AtomicCachedAfterSuccess(t *testing.T) {
	f := newFakeServer(t)
	c := New(Config{URI: f.srv.URL, Token: "t"})
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}

	if err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json"); err != nil {
		t.Fatalf("first swap: %v", err)
	}

	f.calls = nil
	if err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json"); err != nil {
		t.Fatalf("second swap: %v", err)
	}
	got := formatCalls(f.calls)
	want := []string{
		"GET /v1/ws-001/namespaces/db/tables/orders",
		"POST /v1/ws-001/namespaces/db/register",
	}
	if !sliceEq(got, want) {
		t.Errorf("second swap calls:\n got=%v\nwant=%v", got, want)
	}
	regCall := lastCallMatching(f.calls, "/register")
	if regCall.Query != "overwrite=true" {
		t.Errorf("cached atomic register should still carry overwrite=true, got %q", regCall.Query)
	}
}

// TestClient_SwapMetadataLocation_AtomicRealErrorPropagates verifies
// that a non-409 error from the atomic probe surfaces directly without
// falling back to drop+register (which would be wrong — the catalog
// pointer never changed) and without poisoning the swapMode cache.
func TestClient_SwapMetadataLocation_AtomicRealErrorPropagates(t *testing.T) {
	f := newFakeServer(t)
	f.registerHandler = func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}
	c := New(Config{URI: f.srv.URL, Token: "t"})
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}
	err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json")
	if err == nil {
		t.Fatal("expected error to surface")
	}
	if !strings.Contains(err.Error(), "atomic register") {
		t.Errorf("error should identify the atomic path: %v", err)
	}
	for _, c := range f.calls {
		if c.Method == http.MethodDelete {
			t.Errorf("must not DELETE on atomic-path real failure: %+v", c)
		}
	}
	if got := c.swapMode.Load(); got != swapModeUnknown {
		t.Errorf("swapMode should remain unknown after transient error, got %d", got)
	}
}

func TestClient_SwapMetadataLocation_NoOpWhenSame(t *testing.T) {
	f := newFakeServer(t)
	c := New(Config{URI: f.srv.URL})
	err := c.SwapMetadataLocation(context.Background(), catalog.Identifier{Namespace: []string{"db"}, Name: "x"},
		"s3://old/v1.metadata.json", "s3://old/v1.metadata.json")
	if err != nil {
		t.Fatalf("expected no-op, got %v", err)
	}
	if len(f.calls) != 0 {
		t.Errorf("no-op swap should not call the server, got %d calls", len(f.calls))
	}
}

func TestClient_LoadTable_PropagatesNotFound(t *testing.T) {
	f := newFakeServer(t)
	f.loadHandler = func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"message":"no such table","code":404}}`, http.StatusNotFound)
	}
	c := New(Config{URI: f.srv.URL})
	_, err := c.LoadTable(context.Background(), catalog.Identifier{Namespace: []string{"db"}, Name: "nope"})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "404") {
		t.Errorf("error should carry 404 status: %v", err)
	}
}

// TestClient_RefusesPathSteppingNames: path escaping leaves ".." alone and
// joining a URL then resolves it, so a table named ".." would aim its DELETE
// at the namespace. Names and the prefix come from the catalog, not from us.
func TestClient_RefusesPathSteppingNames(t *testing.T) {
	ctx := context.Background()
	ns, tbl := catalog.Namespace{"db"}, "t"
	for _, bad := range []string{"..", ".", "", "a/../..", "../x"} {
		calls := map[string]func(c *Client) error{
			"list": func(c *Client) error {
				_, err := c.ListTables(ctx, catalog.Namespace{bad})
				return err
			},
			"load/namespace": func(c *Client) error {
				_, err := c.LoadTable(ctx, catalog.Identifier{Namespace: catalog.Namespace{bad}, Name: tbl})
				return err
			},
			"load/table": func(c *Client) error {
				_, err := c.LoadTable(ctx, catalog.Identifier{Namespace: ns, Name: bad})
				return err
			},
			"drop/namespace": func(c *Client) error {
				return c.dropTable(ctx, catalog.Identifier{Namespace: catalog.Namespace{bad}, Name: tbl})
			},
			"drop/table": func(c *Client) error {
				return c.dropTable(ctx, catalog.Identifier{Namespace: ns, Name: bad})
			},
			"register/namespace": func(c *Client) error {
				return c.registerTable(ctx, catalog.Identifier{Namespace: catalog.Namespace{bad}, Name: tbl}, "s3://b/m.json", false)
			},
		}
		for name, call := range calls {
			t.Run(name+"/"+bad, func(t *testing.T) {
				var sent []string
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/v1/config" {
						sent = append(sent, r.Method+" "+r.URL.Path)
					}
					_, _ = io.WriteString(w, "{}")
				}))
				defer srv.Close()
				if err := call(New(Config{URI: srv.URL}).mustInit(t)); err == nil || !strings.Contains(err.Error(), "unsafe path") {
					t.Errorf("error = %v, want an unsafe path error", err)
				}
				if len(sent) != 0 {
					t.Errorf("sent %v, want no request", sent)
				}
			})
		}
	}
}

func (c *Client) mustInit(t *testing.T) *Client {
	t.Helper()
	if err := c.init(context.Background()); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestClient_RefusesPathSteppingPrefix(t *testing.T) {
	for _, prefix := range []string{"..", "ws/../..", "%2e%2e", "ws/%2E%2E/x", "%zz"} {
		t.Run(prefix, func(t *testing.T) {
			f := newFakeServer(t)
			f.prefix = prefix
			_, err := New(Config{URI: f.srv.URL}).ListNamespaces(context.Background(), nil)
			if err == nil || !strings.Contains(err.Error(), "unsafe path") {
				t.Errorf("error = %v, want an unsafe path error", err)
			}
		})
	}
}

// Names that only look unusual must keep working, each as one path segment.
func TestClient_EscapesOrdinaryNames(t *testing.T) {
	for name, want := range map[string]string{
		"a..b":        "a..b",
		"...":         "...",
		"a/b":         "a%2Fb",
		"a b":         "a%20b",
		"%2e%2e":      "%252e%252e",
		"..\x1fchild": "..%1Fchild",
	} {
		var got string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/catalog/v1/config" {
				_, _ = io.WriteString(w, `{"prefix":"projects/ws-001"}`)
				return
			}
			got = r.URL.EscapedPath()
			_, _ = io.WriteString(w, "{}")
		}))
		_, err := New(Config{URI: srv.URL + "/catalog"}).ListTables(context.Background(), catalog.Namespace{name})
		srv.Close()
		if err != nil {
			t.Errorf("%q: %v", name, err)
		}
		if want := "/catalog/v1/projects/ws-001/namespaces/" + want + "/tables"; got != want {
			t.Errorf("%q: path = %s, want %s", name, got, want)
		}
	}
}

func TestSwap_RejectsEmptyLocations(t *testing.T) {
	c := New(Config{URI: "http://example"})
	cases := []struct{ old, new string }{
		{"", "s3://new"}, {"s3://old", ""},
	}
	for _, tc := range cases {
		err := c.SwapMetadataLocation(context.Background(), catalog.Identifier{Name: "t"}, tc.old, tc.new)
		if err == nil || !strings.Contains(err.Error(), "must not be empty") {
			t.Errorf("old=%q new=%q -> %v", tc.old, tc.new, err)
		}
	}
}

func formatCalls(calls []recordedCall) []string {
	out := make([]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.Method+" "+c.Path)
	}
	return out
}

func lastCallMatching(calls []recordedCall, suffix string) recordedCall {
	for i := len(calls) - 1; i >= 0; i-- {
		if strings.HasSuffix(calls[i].Path, suffix) {
			return calls[i]
		}
	}
	return recordedCall{}
}

func sliceEq(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestClient_SwapMetadataLocation_OtherConflictNeverDrops: a 409 that does
// not name AlreadyExistsException is returned with the catalog untouched. A
// CommitFailedException is a writer that committed while the register was in
// flight; dropping then would lose that commit.
func TestClient_SwapMetadataLocation_OtherConflictNeverDrops(t *testing.T) {
	for name, body := range map[string]string{
		"commit failed": `{"error":{"message":"Requirement failed: current metadata location changed","type":"CommitFailedException","code":409}}`,
		"bare":          `conflict`,
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeServer(t)
			f.registerHandler = func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, body, http.StatusConflict)
			}
			c := New(Config{URI: f.srv.URL, Token: "t"})
			id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}
			err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json")
			if err == nil || !strings.Contains(err.Error(), "atomic register") {
				t.Fatalf("want the register error, got %v", err)
			}
			want := []string{
				"GET /v1/config",
				"GET /v1/ws-001/namespaces/db/tables/orders",
				"POST /v1/ws-001/namespaces/db/register",
			}
			if got := formatCalls(f.calls); !sliceEq(got, want) {
				t.Errorf("call sequence (no drop, no second register):\n got=%v\nwant=%v", got, want)
			}
			if got := c.swapMode.Load(); got != swapModeUnknown {
				t.Errorf("swapMode should stay unknown after a 409 without AlreadyExistsException, got %d", got)
			}
		})
	}
}

func TestIsAlreadyExists(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   bool
	}{
		{http.StatusConflict, `{"error":{"type":"AlreadyExistsException","code":409}}`, true},
		{http.StatusBadRequest, `AlreadyExistsException: table exists`, true},
		{http.StatusConflict, `{"error":{"type":"CommitFailedException","code":409}}`, false},
		{http.StatusConflict, ``, false},
		{http.StatusInternalServerError, `AlreadyExistsException`, false},
	} {
		err := &httpError{Status: tc.status, Body: tc.body}
		if got := isAlreadyExists(err); got != tc.want {
			t.Errorf("isAlreadyExists(%d %q) = %v, want %v", tc.status, tc.body, got, tc.want)
		}
	}
}

// TestRejectsOverwrite_IgnoresQuotedNames: a 400 that says "overwrite" only
// because a quoted name contains it is about the location, not the parameter.
func TestRejectsOverwrite_IgnoresQuotedNames(t *testing.T) {
	id := catalog.Identifier{Namespace: []string{"overwrite_ns", "raw"}, Name: "orders"}
	const loc = "s3://overwrite-bucket/wh/overwrite_ns/raw/orders/metadata/v2.metadata.json"
	for name, tc := range map[string]struct {
		body string
		want bool
	}{
		"namespace":         {`Namespace overwrite_ns.raw: cannot read the location`, false},
		"namespace element": {`no access to overwrite_ns`, false},
		"target prefix":     {`Location s3://overwrite-bucket/wh/ is outside the allowed locations`, false},
		"prefix no slash":   {`Location s3://overwrite-bucket/wh is outside the allowed locations`, false},
		"bucket":            {`bucket overwrite-bucket is not allowed`, false},
		"table location":    {`cannot read s3://overwrite-bucket/wh/overwrite_ns/raw/orders`, false},
		"the parameter":     {`unknown query parameter: overwrite (namespace overwrite_ns)`, true},
	} {
		t.Run(name, func(t *testing.T) {
			err := &httpError{Status: http.StatusBadRequest, Body: tc.body}
			if got := rejectsOverwrite(err, id, loc); got != tc.want {
				t.Errorf("rejectsOverwrite(%q) = %v, want %v", tc.body, got, tc.want)
			}
		})
	}
}

// fakeJournal records the order of journal calls into the same call log as
// the server, so a test can see the record precede the drop.
type fakeJournal struct {
	f          *fakeServer
	failRecord bool
	open       map[string]bool
	uuid       string
}

func (j *fakeJournal) Dropping(_ context.Context, id catalog.Identifier, tableUUID, _, _ string) error {
	j.f.calls = append(j.f.calls, recordedCall{Method: "JOURNAL", Path: "dropping " + id.Name})
	j.uuid = tableUUID
	if j.failRecord {
		return errors.New("bucket unreachable")
	}
	j.open[id.Name] = true
	return nil
}

func (j *fakeJournal) Registered(_ context.Context, id catalog.Identifier) error {
	j.f.calls = append(j.f.calls, recordedCall{Method: "JOURNAL", Path: "registered " + id.Name})
	delete(j.open, id.Name)
	return nil
}

// TestClient_DropRegister_Journal: the record is written before the drop and
// cleared once the table is registered again, at either location. When the
// register and the rollback both fail it stays, because the table is gone.
func TestClient_DropRegister_Journal(t *testing.T) {
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}
	for name, tc := range map[string]struct {
		failNew, failOld bool
		wantOpen         bool
		wantErr          string
	}{
		"register works":     {},
		"rolled back":        {failNew: true, wantErr: "rolled back"},
		"rollback fails too": {failNew: true, failOld: true, wantOpen: true, wantErr: "NOT in the catalog"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeServer(t)
			f.disableAtomic = true
			j := &fakeJournal{f: f, open: map[string]bool{}}
			f.loadHandler = func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"metadata-location":"s3://old/v1.metadata.json","metadata":{"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1"}}`))
			}
			f.registerHandler = func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				switch {
				case r.URL.Query().Get("overwrite") == "true":
					http.Error(w, `{"error":{"type":"AlreadyExistsException","code":409}}`, http.StatusConflict)
				case tc.failNew && strings.Contains(string(body), "s3://new/"),
					tc.failOld && strings.Contains(string(body), "s3://old/"):
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
				default:
					w.WriteHeader(http.StatusOK)
				}
			}
			c := New(Config{URI: f.srv.URL, Token: "t", Journal: j})
			err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json")
			if tc.wantErr == "" && err != nil {
				t.Fatalf("Swap: %v", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("Swap error = %v, want %q", err, tc.wantErr)
			}
			calls := formatCalls(f.calls)
			dropping, drop := slices.Index(calls, "JOURNAL dropping orders"), slices.Index(calls, "DELETE /v1/ws-001/namespaces/db/tables/orders")
			if dropping < 0 || drop < 0 || dropping > drop {
				t.Errorf("the record must precede the drop: %v", calls)
			}
			if j.uuid != "9c12d441-03fe-4693-9a96-a0705ddf69c1" {
				t.Errorf("record carries table-uuid %q, want the one LoadTable returned", j.uuid)
			}
			if j.open["orders"] != tc.wantOpen {
				t.Errorf("record open = %v, want %v; calls %v", j.open["orders"], tc.wantOpen, calls)
			}
		})
	}
}

// TestClient_DropRegister_NoRecordNoDrop: a table whose record cannot be
// written is not dropped.
func TestClient_DropRegister_NoRecordNoDrop(t *testing.T) {
	f := newFakeServer(t)
	f.disableAtomic = true
	j := &fakeJournal{f: f, open: map[string]bool{}, failRecord: true}
	c := New(Config{URI: f.srv.URL, Token: "t", Journal: j})
	id := catalog.Identifier{Namespace: []string{"db"}, Name: "orders"}
	err := c.SwapMetadataLocation(context.Background(), id, "s3://old/v1.metadata.json", "s3://new/v2.metadata.json")
	if err == nil || !strings.Contains(err.Error(), "not dropped") {
		t.Fatalf("want a not-dropped error, got %v", err)
	}
	for _, call := range f.calls {
		if call.Method == http.MethodDelete {
			t.Errorf("dropped a table without a record: %+v", call)
		}
	}
}
