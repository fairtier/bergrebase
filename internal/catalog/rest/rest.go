// Package rest implements the catalog.Catalog interface against the
// Iceberg REST spec.
//
// It works with any compliant REST catalog: Lakekeeper, Apache Polaris,
// Tabular, Snowflake Open Catalog, AWS Glue's REST shim.
//
// Only the endpoints the rewriter actually exercises are implemented:
//
//   - GET    /v1/{prefix}/namespaces                                (ListNamespaces; ?parent=ns for nested)
//   - GET    /v1/{prefix}/namespaces/{ns}/tables                    (ListTables)
//   - GET    /v1/{prefix}/namespaces/{ns}/views                     (ListViews)
//   - GET    /v1/{prefix}/namespaces/{ns}/tables/{table}            (LoadTable)
//   - DELETE /v1/{prefix}/namespaces/{ns}/tables/{table}            (DropTable)
//   - POST   /v1/{prefix}/namespaces/{ns}/register?overwrite=true   (atomic where honoured; auto-detected)
//   - POST   /v1/{prefix}/namespaces/{ns}/register                  (fallback)
//   - GET    /v1/config                                             (warehouse prefix)
//
// Swap strategy: prefer single-call register-with-overwrite, which is
// atomic, when the catalog honours it (Lakekeeper v0.12.4, which reads
// `overwrite` from the body only); auto-detect on the first swap and fall
// back to drop-without-purge + register otherwise (Polaris 1.4.0). The
// fallback is NOT atomic: the table is unregistered between the two
// calls, and Config.Journal records it before the drop so that a later
// run can find a table the fallback left unregistered. iceberg-go's full
// REST catalog ships its own client, but it transitively pulls in
// arrow-go + parquet + substrait + grpc;
// bergrebase keeps its dependency surface small by speaking the REST
// protocol directly.
package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fairtier/bergrebase/internal/catalog"
)

// Config is the REST catalog connection configuration.
type Config struct {
	URI       string // base URI, e.g. https://lakekeeper.example.com/catalog
	Warehouse string // warehouse name or UUID
	Token     string // bearer token; OAuth2 client-credentials handled elsewhere

	// HTTPClient overrides the default *http.Client used for transport.
	// If nil a Client with a 30s timeout is constructed.
	HTTPClient *http.Client

	// Journal, if set, records every table before the drop+register
	// fallback drops it. A table whose record cannot be written is not
	// dropped.
	Journal DropJournal
}

// DropJournal keeps a durable record of the tables the drop+register
// fallback has dropped and not yet registered again. Between the drop and
// the register the catalog has no entry for the table, so after a failed
// register and rollback, or a process killed in between, the catalog cannot
// tell anyone that the table existed. The record must outlive the process.
type DropJournal interface {
	// Dropping records id with its table-uuid (empty if the catalog did
	// not return one) and both metadata locations. It is called before the
	// drop and must return only once the record is durable.
	Dropping(ctx context.Context, id catalog.Identifier, tableUUID, oldLocation, newLocation string) error
	// Registered removes the record once id is registered again, at
	// either location.
	Registered(ctx context.Context, id catalog.Identifier) error
}

// Client implements catalog.Catalog over the Iceberg REST protocol.
type Client struct {
	cfg Config

	once    sync.Once
	baseURI *url.URL
	prefix  string // server-supplied prefix, joined into v1/<prefix>/...
	http    *http.Client
	initErr error

	// swapMode caches whether the catalog supports atomic
	// register?overwrite=true (set on first SwapMetadataLocation call).
	// 0 = unknown, 1 = atomic, 2 = drop+register.
	swapMode atomic.Int32
}

const (
	swapModeUnknown      int32 = 0
	swapModeAtomic       int32 = 1
	swapModeDropRegister int32 = 2
)

// New constructs a Client from cfg. The first method call fetches the
// catalog config endpoint to learn the routing prefix; subsequent calls
// reuse the cached state.
func New(cfg Config) *Client {
	return &Client{cfg: cfg}
}

func (c *Client) init(ctx context.Context) error {
	c.once.Do(func() {
		u, err := url.Parse(strings.TrimRight(c.cfg.URI, "/"))
		if err != nil {
			c.initErr = fmt.Errorf("rest: parse uri %q: %w", c.cfg.URI, err)
			return
		}
		c.baseURI = u
		c.http = c.cfg.HTTPClient
		if c.http == nil {
			c.http = &http.Client{Timeout: 30 * time.Second}
		}
		// Fetch the per-warehouse routing prefix. Servers that don't
		// honour the warehouse query parameter return defaults/overrides
		// without a prefix; that's fine.
		conf, err := c.fetchConfig(ctx)
		if err != nil {
			c.initErr = err
			return
		}
		// The Iceberg REST OpenAPI spec doesn't standardise a top-level
		// `prefix` field; servers expose the warehouse routing prefix
		// inside `overrides` (server-forced) or `defaults` (suggested).
		// Lakekeeper uses defaults; Polaris uses overrides; some forks
		// emit a top-level prefix as a convenience. Try all three.
		switch {
		case conf.Overrides["prefix"] != "":
			c.prefix = conf.Overrides["prefix"]
		case conf.Defaults["prefix"] != "":
			c.prefix = conf.Defaults["prefix"]
		default:
			c.prefix = conf.Prefix
		}
	})
	return c.initErr
}

type configResponse struct {
	Defaults  map[string]string `json:"defaults"`
	Overrides map[string]string `json:"overrides"`
	// Endpoints []string       `json:"endpoints,omitempty"`

	// Prefix is a non-standard top-level field some servers emit as a
	// convenience. The spec-conformant location is overrides.prefix or
	// defaults.prefix; init() reads them in that priority order.
	Prefix string `json:"prefix,omitempty"`
}

func (c *Client) fetchConfig(ctx context.Context) (configResponse, error) {
	q := url.Values{}
	if c.cfg.Warehouse != "" {
		q.Set("warehouse", c.cfg.Warehouse)
	}
	u := c.baseURI.JoinPath("v1", "config")
	u.RawQuery = q.Encode()
	var resp configResponse
	if err := c.do(ctx, http.MethodGet, u, nil, &resp); err != nil {
		return configResponse{}, fmt.Errorf("rest: fetch config: %w", err)
	}
	return resp, nil
}

// errUnsafePath is returned instead of sending a request whose path would not
// be the one its segments spell out.
var errUnsafePath = errors.New("unsafe path in a name from the catalog")

// v1Path joins v1 + prefix + segments into a request URL. Segments are raw,
// one path element each: v1Path escapes them.
//
// Namespace and table names and the prefix all come from the catalog, and
// escaping leaves "." and ".." as they are, for JoinPath or a proxy to resolve:
// a DELETE for a table named ".." would reach the namespace. An empty name
// disappears to the same effect. Such a name cannot be addressed reliably over
// REST, so it is refused.
func (c *Client) v1Path(segments ...string) (*url.URL, error) {
	parts := []string{"v1"}
	if c.prefix != "" {
		// The server supplies the prefix as a ready-made path.
		prefix, err := url.PathUnescape(c.prefix)
		if err != nil || hasDotElement(prefix) {
			return nil, fmt.Errorf("%w: prefix %q", errUnsafePath, c.prefix)
		}
		parts = append(parts, c.prefix)
	}
	for _, segment := range segments {
		if segment == "" || hasDotElement(segment) {
			return nil, fmt.Errorf("%w: %q", errUnsafePath, segment)
		}
		parts = append(parts, url.PathEscape(segment))
	}
	return c.baseURI.JoinPath(parts...), nil //nolint:gosec,nolintlint // G125 (gosec from golangci-lint v2.16): hasDotElement guards this; nolintlint because v2.15 does not report it
}

// hasDotElement reports whether any slash-separated element of p is "." or
// "..". Slashes inside a name count: they are sent as %2F, which some servers
// decode before resolving the path.
func hasDotElement(p string) bool {
	for element := range strings.SplitSeq(p, "/") {
		if element == "." || element == ".." {
			return true
		}
	}
	return false
}

func (c *Client) do(ctx context.Context, method string, u *url.URL, body, out any) error {
	var rdr io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rdr = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), rdr)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		// Drain before close so the underlying connection can be
		// returned to the keep-alive pool. Matters once the rewriter
		// handles many tables in one run.
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return &httpError{
			Method: method,
			Path:   u.Path,
			Status: resp.StatusCode,
			text:   fmt.Sprintf("%s %s: %s: %s", method, u.Path, resp.Status, strings.TrimSpace(string(b))),
			Body:   strings.TrimSpace(string(b)),
		}
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// httpError carries the HTTP status alongside the formatted message so
// callers can branch on the response code (e.g. detect 409 / AlreadyExists).
type httpError struct {
	Method string
	Path   string
	Status int
	Body   string
	text   string
}

func (e *httpError) Error() string { return e.text }

// isAlreadyExists reports whether err is a REST catalog "table already
// exists" rejection: a 4xx whose body names AlreadyExistsException, which
// the Iceberg REST spec defines for it. That is what a register-with-
// overwrite gets from a server that ignores `overwrite` and treats the call
// as a plain register.
//
// A 409 alone is not enough: it is also the answer to a commit conflict
// (CommitFailedException) and to whatever else a server or a proxy in front
// of it maps to Conflict. Such a 409 must not lead to a drop: see
// SwapMetadataLocation.
func isAlreadyExists(err error) bool {
	var herr *httpError
	if !errors.As(err, &herr) {
		return false
	}
	return herr.Status >= 400 && herr.Status < 500 && strings.Contains(herr.Body, "AlreadyExistsException")
}

// rejectsOverwrite reports whether err is an HTTP 400 that names `overwrite`:
// a server that does not know the parameter and refuses it instead of ignoring
// it, so drop+register still works.
//
// Any other 400 is about the new location, and the fallback must not run. With
// a Lakekeeper warehouse already on the new bucket, register answers 400 when
// it cannot read the file there (the endpoint or credentials are still the old
// ones), and it refuses the old location too. Drop, register and rollback then
// all "work" as designed and leave the table unregistered.
//
// The server may repeat the table's name, its namespace and the location in
// its message, and any of them may contain "overwrite". They are taken out
// before searching, and so is every parent of the location, the bucket and the
// target prefix among them.
func rejectsOverwrite(err error, id catalog.Identifier, newLocation string) bool {
	var herr *httpError
	if !errors.As(err, &herr) || herr.Status != http.StatusBadRequest {
		return false
	}
	body := herr.Body
	for _, q := range quotedNames(id, newLocation) {
		body = strings.ReplaceAll(body, q, "") //nolint:forbidigo // an error message, not a URI
	}
	return strings.Contains(strings.ToLower(body), "overwrite")
}

// quotedNames lists what a server may quote of id and location in an error
// message, longest first so a shorter name does not break up a longer one.
func quotedNames(id catalog.Identifier, location string) []string {
	names := []string{location, id.Name, strings.Join(id.Namespace, "."), qualifiedName(id)}
	names = append(names, id.Namespace...)
	// Every parent of the location: s3://b/wh/db/t/metadata/, s3://b/wh/db/t,
	// ..., s3://b/, and the bucket alone.
	scheme, rest, ok := strings.Cut(location, "://")
	if ok {
		elems := strings.Split(rest, "/")
		for i := len(elems) - 1; i >= 1; i-- {
			parent := scheme + "://" + strings.Join(elems[:i], "/")
			names = append(names, parent+"/", parent)
		}
		names = append(names, elems[0])
	}
	var out []string
	for _, n := range names {
		if n != "" {
			out = append(out, n)
		}
	}
	slices.SortStableFunc(out, func(a, b string) int { return len(b) - len(a) })
	return out
}

// ListNamespaces returns the immediate child namespaces of parent. A nil
// or empty parent lists top-level namespaces. The Iceberg REST spec does
// not provide a recursive listing, so callers that want every namespace
// in a warehouse must walk this method themselves.
func (c *Client) ListNamespaces(ctx context.Context, parent catalog.Namespace) ([]catalog.Namespace, error) {
	if err := c.init(ctx); err != nil {
		return nil, err
	}
	u, err := c.v1Path("namespaces")
	if err != nil {
		return nil, fmt.Errorf("rest: list namespaces: %w", err)
	}
	if len(parent) > 0 {
		q := url.Values{}
		// The parent query value uses the same U+001F separator the spec
		// mandates for path segments; url.Values escapes it.
		q.Set("parent", joinNamespace(parent))
		u.RawQuery = q.Encode()
	}
	list, err := c.listPages(ctx, u)
	if err != nil {
		return nil, fmt.Errorf("rest: list namespaces under %q: %w",
			strings.Join(parent, "."), err)
	}
	return list.Namespaces, nil
}

// ListTables returns table identifiers within a namespace.
func (c *Client) ListTables(ctx context.Context, ns catalog.Namespace) ([]catalog.Identifier, error) {
	return c.listIdentifiers(ctx, ns, "tables")
}

// ListViews returns view identifiers within a namespace. Views are optional in
// the REST spec, so a catalog may answer with an error for every namespace.
func (c *Client) ListViews(ctx context.Context, ns catalog.Namespace) ([]catalog.Identifier, error) {
	return c.listIdentifiers(ctx, ns, "views")
}

// listIdentifiers lists what a namespace holds of kind, "tables" or "views".
func (c *Client) listIdentifiers(ctx context.Context, ns catalog.Namespace, kind string) ([]catalog.Identifier, error) {
	if err := c.init(ctx); err != nil {
		return nil, err
	}
	u, err := c.v1Path("namespaces", joinNamespace(ns), kind)
	if err != nil {
		return nil, fmt.Errorf("rest: list %s in %s: %w", kind, strings.Join(ns, "."), err)
	}
	list, err := c.listPages(ctx, u)
	if err != nil {
		return nil, fmt.Errorf("rest: list %s in %s: %w", kind, strings.Join(ns, "."), err)
	}
	out := make([]catalog.Identifier, 0, len(list.Identifiers))
	for _, e := range list.Identifiers {
		out = append(out, catalog.Identifier{Namespace: e.Namespace, Name: e.Name})
	}
	return out, nil
}

// listPage is one page of any listing. A response fills Namespaces or
// Identifiers, depending on the endpoint.
type listPage struct {
	Namespaces  []catalog.Namespace `json:"namespaces"`
	Identifiers []struct {
		Namespace catalog.Namespace `json:"namespace"`
		Name      string            `json:"name"`
	} `json:"identifiers"`
	NextPageToken string `json:"next-page-token"`
}

// listPages reads every page of the listing at u. A catalog may split a listing
// without being asked to: Lakekeeper v0.12.4 returns 1000 entries at a time. A
// listing that cannot be read to its end is an error, never a shorter list,
// because the caller takes it for everything there is to move.
func (c *Client) listPages(ctx context.Context, u *url.URL) (listPage, error) {
	var all listPage
	q := u.Query()
	seen := map[string]bool{}
	for {
		var page listPage
		if err := c.do(ctx, http.MethodGet, u, nil, &page); err != nil {
			return listPage{}, fmt.Errorf("page %d: %w", len(seen)+1, err)
		}
		all.Namespaces = append(all.Namespaces, page.Namespaces...)
		all.Identifiers = append(all.Identifiers, page.Identifiers...)
		token := page.NextPageToken
		if token == "" {
			return all, nil
		}
		if seen[token] {
			return listPage{}, fmt.Errorf("page %d: the catalog repeated next-page-token %q", len(seen)+1, token)
		}
		seen[token] = true
		q.Set("pageToken", token)
		u.RawQuery = q.Encode()
	}
}

// LoadTable returns the current pointer state for a table.
func (c *Client) LoadTable(ctx context.Context, id catalog.Identifier) (*catalog.Table, error) {
	if err := c.init(ctx); err != nil {
		return nil, err
	}
	u, err := c.v1Path("namespaces", joinNamespace(id.Namespace), "tables", id.Name)
	if err != nil {
		return nil, fmt.Errorf("rest: load %s: %w", qualifiedName(id), err)
	}
	type loadResponse struct {
		MetadataLocation string `json:"metadata-location"`
		Metadata         struct {
			CurrentSnapshotID *int64 `json:"current-snapshot-id,omitempty"`
			TableUUID         string `json:"table-uuid"`
		} `json:"metadata"`
	}
	var resp loadResponse
	if err := c.do(ctx, http.MethodGet, u, nil, &resp); err != nil {
		return nil, fmt.Errorf("rest: load %s: %w", qualifiedName(id), err)
	}
	if resp.MetadataLocation == "" {
		return nil, fmt.Errorf("rest: load %s: server returned empty metadata-location", qualifiedName(id))
	}
	return &catalog.Table{
		Identifier:        id,
		MetadataLocation:  resp.MetadataLocation,
		CurrentSnapshotID: resp.Metadata.CurrentSnapshotID,
		TableUUID:         resp.Metadata.TableUUID,
	}, nil
}

// ErrCatalogDrift is returned by SwapMetadataLocation when the catalog's
// current metadata-location no longer matches oldLocation. It signals a
// concurrent writer committed between LoadTable and the swap; proceeding
// with drop+register would lose that writer's snapshot.
//
// The caller can recover by re-running the rebase: a fresh LoadTable
// will pick up the new metadata, walk it, and try the swap again.
var ErrCatalogDrift = errors.New("rest: catalog drifted since LoadTable; concurrent writer committed")

// SwapMetadataLocation re-points id from oldLocation to newLocation.
// It is atomic only on the single-call path. It prefers a single-call register?overwrite=true when the
// catalog supports it (auto-detected on first invocation; cached
// thereafter); otherwise falls back to drop-without-purge + register, in
// which case a register failure best-effort re-registers oldLocation so
// reads keep resolving.
//
// Before destroying the existing pointer, SwapMetadataLocation confirms
// the catalog still resolves the table at oldLocation. If a writer
// committed a snapshot since the caller's LoadTable, the pointer will
// have moved and the swap is refused with ErrCatalogDrift. That check is
// load-then-act, not a compare-and-swap (the REST API offers none for the
// metadata location): a commit landing between the reload and the register
// is replaced. cmd/bergrb's swapGuarded reports one from storage.
func (c *Client) SwapMetadataLocation(ctx context.Context, id catalog.Identifier, oldLocation, newLocation string) error {
	if oldLocation == "" {
		return errors.New("rest: SwapMetadataLocation: oldLocation must not be empty")
	}
	if newLocation == "" {
		return errors.New("rest: SwapMetadataLocation: newLocation must not be empty")
	}
	if oldLocation == newLocation {
		return nil
	}
	if err := c.init(ctx); err != nil {
		return err
	}
	current, err := c.LoadTable(ctx, id)
	if err != nil {
		return fmt.Errorf("rest: pre-swap reload %s: %w", qualifiedName(id), err)
	}
	if current.MetadataLocation != oldLocation {
		return fmt.Errorf("%w: pointer is %q, expected %q",
			ErrCatalogDrift, current.MetadataLocation, oldLocation)
	}

	switch c.swapMode.Load() {
	case swapModeAtomic:
		if err := c.registerTable(ctx, id, newLocation, true); err != nil {
			return fmt.Errorf("rest: atomic register %s -> %s failed: %w",
				qualifiedName(id), newLocation, err)
		}
		return nil
	case swapModeDropRegister:
		return c.swapByDropRegister(ctx, id, oldLocation, newLocation, current.TableUUID)
	default: // swapModeUnknown — probe.
		err := c.registerTable(ctx, id, newLocation, true)
		if err == nil {
			c.swapMode.Store(swapModeAtomic)
			return nil
		}
		switch {
		case isAlreadyExists(err):
			// Server treated overwrite=true as a plain register and
			// rejected the duplicate. Cache that and fall back to
			// drop+register for this swap.
			c.swapMode.Store(swapModeDropRegister)
			return c.swapByDropRegister(ctx, id, oldLocation, newLocation, current.TableUUID)
		case rejectsOverwrite(err, id, newLocation):
			// Fall back for this swap, but don't cache the mode: one
			// message is thinner evidence than AlreadyExistsException.
			return c.swapByDropRegister(ctx, id, oldLocation, newLocation, current.TableUUID)
		default:
			// Real failure (auth, transport, a location the catalog
			// cannot read or does not accept), and any other 409. A
			// 409 CommitFailedException means a writer committed while
			// the register was in flight: dropping now would throw that
			// commit away, and validation, which compares with bergrb's
			// own location, would not notice. Left alone, the catalog
			// keeps the commit and a rerun finds the moved pointer. Leave
			// swapMode at unknown so the next swap can retry detection
			// against a transient blip. Catalog is unchanged because the
			// atomic call is the only write we attempted.
			return fmt.Errorf("rest: atomic register %s -> %s failed: %w",
				qualifiedName(id), newLocation, err)
		}
	}
}

// swapByDropRegister implements the drop-without-purge + register path
// with best-effort rollback if register fails.
//
// The whole critical section runs detached from the caller's
// cancellation (with its own timeout): the caller's ctx is typically
// wired to SIGINT/SIGTERM, and a Ctrl-C landing between a successful
// drop and the register would otherwise cancel both the register AND
// the rollback, stranding the table unregistered until manual repair.
// Once the drop has been issued the swap must run to a terminal state.
func (c *Client) swapByDropRegister(ctx context.Context, id catalog.Identifier, oldLocation, newLocation, tableUUID string) error {
	// Generous bound: three HTTP calls, each capped by the transport's
	// own timeout (30s default).
	swapCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Minute)
	defer cancel()

	slog.Warn("catalog did not honour register-with-overwrite; swapping by drop + register, which is NOT atomic",
		"table", qualifiedName(id), "new", newLocation)

	// Recorded before the drop: from the drop on, the catalog no longer
	// knows the table, and this record is what a later run finds it by.
	if c.cfg.Journal != nil {
		if err := c.cfg.Journal.Dropping(swapCtx, id, tableUUID, oldLocation, newLocation); err != nil {
			return fmt.Errorf("rest: record %s before dropping it (not dropped): %w", qualifiedName(id), err)
		}
	}
	// A failed drop keeps the record: the table may be gone even so (a
	// timeout after the server acted). The next check settles it.
	if err := c.dropTable(swapCtx, id); err != nil {
		return fmt.Errorf("rest: drop %s: %w", qualifiedName(id), err)
	}
	if err := c.registerTable(swapCtx, id, newLocation, false); err != nil {
		// Best-effort rollback. Failure here is reported alongside the
		// original error so the operator knows the table is currently
		// unregistered, and the record stays.
		if rbErr := c.registerTable(swapCtx, id, oldLocation, false); rbErr != nil {
			return fmt.Errorf("rest: register %s -> %s failed: %w; rollback to %s also failed, so %s is NOT in the catalog: %w",
				qualifiedName(id), newLocation, err, oldLocation, qualifiedName(id), rbErr)
		}
		c.registered(swapCtx, id)
		return fmt.Errorf("rest: register %s -> %s failed (rolled back to %s): %w",
			qualifiedName(id), newLocation, oldLocation, err)
	}
	c.registered(swapCtx, id)
	return nil
}

// registered clears the journal record for id. A record that cannot be
// cleared is harmless: the next check finds the table registered and clears
// it then.
func (c *Client) registered(ctx context.Context, id catalog.Identifier) {
	if c.cfg.Journal == nil {
		return
	}
	if err := c.cfg.Journal.Registered(ctx, id); err != nil {
		slog.Warn("table is registered again, but its drop record could not be cleared; the next run clears it",
			"table", qualifiedName(id), "err", err)
	}
}

func (c *Client) dropTable(ctx context.Context, id catalog.Identifier) error {
	u, err := c.v1Path("namespaces", joinNamespace(id.Namespace), "tables", id.Name)
	if err != nil {
		return err
	}
	q := url.Values{}
	q.Set("purgeRequested", "false")
	u.RawQuery = q.Encode()
	return c.do(ctx, http.MethodDelete, u, nil, nil)
}

func (c *Client) registerTable(ctx context.Context, id catalog.Identifier, metadataLoc string, overwrite bool) error {
	u, err := c.v1Path("namespaces", joinNamespace(id.Namespace), "register")
	if err != nil {
		return err
	}
	if overwrite {
		q := url.Values{}
		q.Set("overwrite", "true")
		u.RawQuery = q.Encode()
	}
	// overwrite goes in the body as well as the query: the REST spec's
	// RegisterTableRequest carries it as a field, and Lakekeeper v0.12.4
	// reads only the body, answering 409 to the query parameter alone.
	body := struct {
		Name             string `json:"name"`
		MetadataLocation string `json:"metadata-location"`
		Overwrite        bool   `json:"overwrite,omitempty"`
	}{
		Name:             id.Name,
		MetadataLocation: metadataLoc,
		Overwrite:        overwrite,
	}
	return c.do(ctx, http.MethodPost, u, body, nil)
}

// joinNamespace makes one path segment of a multi-part namespace per the REST
// spec: elements are joined with the unit-separator U+001F. v1Path escapes it.
func joinNamespace(ns catalog.Namespace) string {
	return strings.Join(ns, "\x1f")
}

func qualifiedName(id catalog.Identifier) string {
	return path.Join(append(id.Namespace, id.Name)...)
}

// Compile-time check that *Client satisfies catalog.Catalog.
var _ catalog.Catalog = (*Client)(nil)
