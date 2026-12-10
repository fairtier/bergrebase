package test

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/bergrebase/test/harness"
)

// These tests move a whole warehouse to another storage provider: a different
// bucket, endpoint and credentials at once. They run the order documented in
// docs/migration-recipes.md §5. Readers and writers use the temporary
// credentials Lakekeeper vends, as they do in a workspace, so what they see
// depends on the warehouse's storage profile and not only on the metadata.

const newBucket = "customer-new"

// uploads are the files a workspace keeps next to its tables in the bucket.
var uploads = map[string]string{
	"uploads/11111111/orders.csv":          "id,amount\n1,10\n2,20\n",
	"uploads/11111111/sub dir/ünïcode.csv": "id\n1\n",
	"uploads/22222222/report.pdf":          "%PDF-1.7 not really",
}

// duckWriters is every DuckDB in the matrix by namespace; the reader's is "duck".
// DuckDB 2.0 is the one that writes referenced_data_file.
func duckWriters(t *testing.T, reader harness.DuckDB) map[string]harness.DuckDB {
	t.Helper()
	writers := map[string]harness.DuckDB{"duck": reader}
	for _, d := range harness.DuckDBWriters(t) {
		if d.Version != reader.Version {
			writers["duck"+strings.ReplaceAll(d.Label(), ".", "_")] = d
		}
	}
	return writers
}

// writeWorkspace fills the old provider like a workspace: DuckDB and pyiceberg
// tables and uploaded files. It returns the expected row count of each table.
func writeWorkspace(ctx context.Context, t *testing.T, p *harness.Providers, duck harness.DuckDB, py harness.PyIceberg) map[tableRef]int64 {
	t.Helper()
	want := map[tableRef]int64{}
	for ns, writer := range duckWriters(t, duck) {
		for name, n := range duckDBShapes(t, writer, p.Stack, ns) {
			want[tableRef{ns, name}] = n
		}
		// The same table partitioned two ways, with deletes under each.
		respec := tableRef{ns, "respec"}
		writer.Exec(t, p.Stack,
			fmt.Sprintf("CREATE TABLE lk.%s (%s) PARTITIONED BY (g)", respec, realColumns),
			fmt.Sprintf("INSERT INTO lk.%s %s", respec, realRows(1, 101)),
			fmt.Sprintf("ALTER TABLE lk.%s SET PARTITIONED BY (month(d))", respec),
			fmt.Sprintf("INSERT INTO lk.%s %s", respec, realRows(101, 201)),
			fmt.Sprintf("DELETE FROM lk.%s WHERE id %% 10 = 0", respec),
		)
		want[respec] = 180
	}

	py.Call(t, p.Stack, "py", "write_shapes", nil, nil)
	py.Call(t, p.Stack, "py", "respec", map[string]any{"table": "respec"}, nil)
	maps.Copy(want, map[tableRef]int64{
		{"py", "empty"}: 0, {"py", "inserts"}: 1100, {"py", "deletes"}: 900, {"py", "replace"}: 300, {"py", "upsert"}: 600,
		{"py", "part"}: 600, {"py", "part_xform"}: 200, {"py", "part_del"}: 400, {"py", "respec"}: 179,
	})
	for key, body := range uploads {
		p.Old.Put(ctx, t, key, []byte(body))
	}
	return want
}

func captureAll(ctx context.Context, t *testing.T, s *harness.Stack, duck harness.DuckDB, py *harness.PyIceberg, tables map[tableRef]int64) map[tableRef]tableState {
	t.Helper()
	states := captureStates(ctx, t, s, duck, py, slices.Collect(maps.Keys(tables)))
	for ref, st := range states {
		if brokenInPyIceberg(ref) {
			st.py = nil
			states[ref] = st
		}
	}
	return states
}

// brokenInPyIceberg names the tables DuckDB repartitioned. DuckDB puts the
// deletes for files of both partition specs into one manifest of the newer spec.
// pyiceberg 0.12 does not match those deletes by partition and returns the
// deleted rows, before any move, so only DuckDB's reading is worth comparing.
func brokenInPyIceberg(ref tableRef) bool {
	return strings.HasPrefix(ref.ns, "duck") && ref.name == "respec"
}

// refsAndPairs lists tables in one order for Go and for the pyiceberg driver.
func refsAndPairs(tables map[tableRef]int64) (refs []tableRef, pairs [][2]string) {
	for ref := range tables {
		refs, pairs = append(refs, ref), append(pairs, ref.pair())
	}
	return refs, pairs
}

func compareAll(t *testing.T, pre, post map[tableRef]tableState) {
	t.Helper()
	for ref := range pre {
		compareState(t, ref.String(), pre[ref], post[ref])
	}
}

func TestRealWriters_NewProvider(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping testcontainers test in short mode")
	}
	duck, py := harness.ReaderDuckDB(t), harness.NewPyIceberg(t)
	ctx := context.Background()
	p := harness.StartProviders(ctx, t, newBucket)
	want := writeWorkspace(ctx, t, p, duck, py)
	pre := captureAll(ctx, t, p.Stack, duck, &py, want)
	for ref, n := range want { // Each reader applies the deletes to begin with.
		if got := int64(len(pre[ref].rows)); got != n {
			t.Fatalf("fixture %v: DuckDB reads %d rows, want %d", ref, got, n)
		}
		if st := pre[ref]; st.py != nil && st.py.Count != n {
			t.Fatalf("fixture %v: pyiceberg reads %d rows, want %d", ref, st.py.Count, n)
		}
	}

	if run := p.Move(t, "--dry-run", "--keep-going"); run.ExitCode != 0 {
		t.Fatalf("dry run: exit %d\n%s", run.ExitCode, tail(run.Log))
	}
	p.CopyAll(ctx, t, false)

	// The API changes the endpoint and credentials but never the bucket.
	if code, body := p.SwitchEndpoint(ctx, t, p.New); code != http.StatusBadRequest || !strings.Contains(body, "bucket") {
		t.Fatalf("bucket change through the API: %d %s", code, body)
	}
	p.SwitchBucket(ctx, t, p.New)

	// Rewriting now, with Lakekeeper still on the old endpoint, has to fail
	// without harm: Lakekeeper cannot read the new metadata file.
	early := p.Move(t, "--keep-going")
	if early.ExitCode == 0 {
		t.Fatalf("bergrb succeeded before the endpoint was switched; the recipe's order is out of date:\n%s", tail(early.Log))
	}
	for ref := range want {
		if loc := p.LoadCatalogTable(ctx, t, ref.ns, ref.name).MetadataLocation; !strings.HasPrefix(loc, "s3://workspace-old/") {
			t.Fatalf("%v: refused swap moved the table to %s", ref, loc)
		}
	}

	if code, body := p.SwitchEndpoint(ctx, t, p.New); code != http.StatusOK {
		t.Fatalf("switch endpoint and credentials: %d %s", code, body)
	}
	run := p.Move(t)
	if run.ExitCode != 0 {
		t.Fatalf("bergrb: exit %d\n%s", run.ExitCode, tail(run.Log))
	}
	p.Old.ShutDown(ctx, t)

	compareAll(t, pre, captureAll(ctx, t, p.Stack, duck, &py, want))
	for ns, writer := range duckWriters(t, duck) { // DuckDB 2.0 matches by reference.
		for _, table := range []string{"deletes", "dml", "part_del", "respec"} {
			ref := tableRef{ns, table}
			if n := writer.QueryInt64(t, p.Stack, fmt.Sprintf("SELECT count(*) FROM lk.%s", ref)); n != want[ref] {
				t.Errorf("%v: duckdb %s reads %d rows, want %d", ref, writer.Label(), n, want[ref])
			}
		}
	}
	assertNoOldAddress(ctx, t, p, py, want)
	for key, body := range uploads {
		if got := string(p.New.Get(ctx, t, key)); got != body {
			t.Errorf("%s changed: %q", key, got)
		}
	}
	for _, line := range strings.Split(p.DumpCatalog(ctx, t), "\n") {
		if strings.Contains(line, "workspace-old") || strings.Contains(line, harness.TrimEndpoint(p.Old.Endpoint)) {
			t.Errorf("Lakekeeper's database still names the old provider: %.400s", line)
		}
	}
	assertWritable(ctx, t, p, duck, py, want)
}

// assertNoOldAddress requires that nothing reachable from a table, in any
// snapshot, names the old provider: pyiceberg lists the URIs it can reach, and
// every Avro file among them is searched whole.
func assertNoOldAddress(ctx context.Context, t *testing.T, p *harness.Providers, py harness.PyIceberg, want map[tableRef]int64) {
	t.Helper()
	refs, pairs := refsAndPairs(want)
	var uris [][]string
	py.Call(t, p.Stack, "", "uris", map[string]any{"tables": pairs}, &uris)
	avro := 0
	for i, ref := range refs {
		if len(uris[i]) == 0 {
			t.Errorf("%v: no URIs found", ref)
		}
		for _, uri := range uris[i] {
			key, ok := strings.CutPrefix(uri, "s3://"+newBucket+"/")
			if !ok {
				t.Errorf("%v still references %s", ref, uri)
				continue
			}
			if !strings.HasSuffix(uri, ".avro") {
				continue
			}
			avro++
			for _, value := range harness.AvroStrings(t, p.New.Get(ctx, t, key)) {
				if strings.Contains(value, "workspace-old") {
					t.Errorf("%v: %s still holds %s", ref, key, value)
				}
			}
		}
	}
	if avro < len(refs) {
		t.Errorf("searched only %d Avro files for %d tables", avro, len(refs))
	}
}

// assertWritable requires both writers to change moved tables, and to create
// tables in the moved namespaces and in a new one.
func assertWritable(ctx context.Context, t *testing.T, p *harness.Providers, duck harness.DuckDB, py harness.PyIceberg, want map[tableRef]int64) {
	t.Helper()
	count := func(ns, table string) int64 {
		return duck.QueryInt64(t, p.Stack, fmt.Sprintf("SELECT count(*) FROM lk.%s.%s", ns, table))
	}
	refs, pairs := refsAndPairs(want)
	var writes, counts []string
	for _, ref := range refs {
		writes = append(writes, fmt.Sprintf("INSERT INTO lk.%s %s", ref, realRows(900001, 900011)))
		counts = append(counts, fmt.Sprintf("SELECT count(*) FROM lk.%s", ref))
	}
	duck.Exec(t, p.Stack, append(writes,
		"DELETE FROM lk.duck.dml WHERE id > 900005",
		"UPDATE lk.duck.part_del SET s = 'after' WHERE id > 900005",
		"CREATE TABLE lk.duck.created AS SELECT 1 AS id",
		"CREATE SCHEMA lk.fresh",
		"CREATE TABLE lk.fresh.created AS SELECT 1 AS id",
	)...)
	py.Call(t, p.Stack, "", "append", map[string]any{"tables": pairs, "lo": 910001, "hi": 910011}, nil)
	for i, rows := range duck.QueryAll(t, p.Stack, counts...) {
		ref := refs[i]
		n := want[ref] + 20
		if ref == (tableRef{"duck", "dml"}) {
			n -= 5
		}
		if got := rows[0][0]; got != strconv.FormatInt(n, 10) {
			t.Errorf("%v: %s rows after writing on the new provider, want %d", ref, got, n)
		}
		if loc := p.LoadCatalogTable(ctx, t, ref.ns, ref.name).MetadataLocation; !strings.HasPrefix(loc, "s3://"+newBucket+"/") {
			t.Errorf("%v: commit went to %s", ref, loc)
		}
	}
	py.Call(t, p.Stack, "duck", "create_and_append", map[string]any{"table": "created_py"}, nil)
	py.Call(t, p.Stack, "fresh", "create_and_append", map[string]any{"table": "created_py"}, nil)
	for _, ns := range []string{"duck", "fresh"} {
		if n := count(ns, "created") + count(ns, "created_py"); n != 11 {
			t.Errorf("%s: tables created after the move hold %d rows, want 11", ns, n)
		}
		if loc := p.LoadCatalogTable(ctx, t, ns, "created").Location; !strings.HasPrefix(loc, "s3://"+newBucket+"/") {
			t.Errorf("%s: new table was placed at %s", ns, loc)
		}
	}

	// iceberg-maintenance style: the catalog for metadata, its own S3 keys.
	own := *p.Stack
	own.Vended = false
	py.Call(t, &own, "duck", "compact", map[string]any{"table": "deletes"}, nil)
	if got := count("duck", "deletes"); got != want[tableRef{"duck", "deletes"}]+20 {
		t.Errorf("duck.deletes after compaction: %d rows", got)
	}
}

// switchProvider is the documented sequence between the copy and bergrb.
func switchProvider(ctx context.Context, t *testing.T, p *harness.Providers) {
	t.Helper()
	p.SwitchBucket(ctx, t, p.New)
	if code, body := p.SwitchEndpoint(ctx, t, p.New); code != http.StatusOK {
		t.Fatalf("switch endpoint and credentials: %d %s", code, body)
	}
}

func duckTables(t *testing.T, p *harness.Providers, duck harness.DuckDB) map[tableRef]int64 {
	t.Helper()
	want := map[tableRef]int64{}
	for name, n := range duckDBShapes(t, duck, p.Stack, "duck") {
		want[tableRef{"duck", name}] = n
	}
	return want
}

// TestRealWriters_NewProviderKilled kills bergrb at ever later points and runs
// it again with the same arguments until it finishes.
func TestRealWriters_NewProviderKilled(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping testcontainers test in short mode")
	}
	duck := harness.ReaderDuckDB(t)
	ctx := context.Background()
	p := harness.StartProviders(ctx, t, newBucket)
	want := duckTables(t, p, duck)
	pre := captureAll(ctx, t, p.Stack, duck, nil, want)
	p.CopyAll(ctx, t, false)
	switchProvider(ctx, t, p)

	kills, sawHalf := 0, false
	for nth := int64(1); ; nth += 4 {
		run, killed := p.MoveKilled(t, nth)
		if !killed {
			if run.ExitCode != 0 {
				t.Fatalf("final run: exit %d\n%s", run.ExitCode, tail(run.Log))
			}
			break
		}
		kills++
		moved := 0
		for ref := range want { // LoadCatalogTable fails if the table is gone.
			if strings.HasPrefix(p.LoadCatalogTable(ctx, t, ref.ns, ref.name).MetadataLocation, "s3://"+newBucket+"/") {
				moved++
			}
		}
		sawHalf = sawHalf || (moved > 0 && moved < len(want))
	}
	if kills < 3 || !sawHalf {
		t.Fatalf("%d kills, half-moved warehouse seen: %v; the test no longer interrupts anything", kills, sawHalf)
	}
	p.Old.ShutDown(ctx, t)
	compareAll(t, pre, captureAll(ctx, t, p.Stack, duck, nil, want))
}

// TestRealWriters_NewProviderLateWrites breaks the rule that writers are
// paused, in three ways: one commits after the copy, and two opened their table
// before the switch and commit before and after bergrb moves it.
func TestRealWriters_NewProviderLateWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping testcontainers test in short mode")
	}
	duck, py := harness.ReaderDuckDB(t), harness.NewPyIceberg(t)
	ctx := context.Background()
	p := harness.StartProviders(ctx, t, newBucket)
	want := duckTables(t, p, duck)
	p.CopyAll(ctx, t, false)

	duck.Exec(t, p.Stack, "INSERT INTO lk.duck.inserts "+realRows(5001, 5011))
	want[tableRef{"duck", "inserts"}] += 10
	pre := captureAll(ctx, t, p.Stack, duck, nil, want)
	dump := p.DumpCatalog(ctx, t)
	beforeMove := py.OpenWriter(t, p.Stack, "duck", "part", 6001, 6011)
	afterMove := py.OpenWriter(t, p.Stack, "duck", "deletes", 6001, 6011)
	switchProvider(ctx, t, p)

	// The catalog refuses a commit to a table bergrb has not moved yet.
	if err := beforeMove(); err == nil {
		t.Error("a writer committed to an unmoved table after the switch")
	}

	// The files of the first writer are missing at the new provider. bergrb moves
	// the table and fails its validation; copying what is missing repairs it.
	run := p.Move(t, "--keep-going")
	if run.ExitCode == 0 || !strings.Contains(run.Log, `"table":"duck.inserts"`) {
		t.Fatalf("bergrb did not refuse duck.inserts: exit %d\n%s", run.ExitCode, tail(run.Log))
	}
	p.CopyAll(ctx, t, true)
	if run := p.Move(t); run.ExitCode != 0 {
		t.Fatalf("bergrb after the second copy: exit %d\n%s", run.ExitCode, tail(run.Log))
	}

	// The last writer is the dangerous one. Its commit is accepted, because
	// bergrb keeps snapshot ids, and it leaves the table pointing at the old
	// provider. Running bergrb again finds it, and the dump undoes it.
	if err := afterMove(); err != nil {
		t.Errorf("commit after the move: %v; if catalogs now refuse it, the recipe can say so", err)
	}
	run = p.Move(t, "--keep-going")
	if run.ExitCode == 0 || !strings.Contains(run.Log, `"table":"duck.deletes"`) || !strings.Contains(run.Log, "still points at source prefix") {
		t.Fatalf("bergrb did not report duck.deletes: exit %d\n%s", run.ExitCode, tail(run.Log))
	}
	p.RestoreCatalog(ctx, t, dump)
	p.CopyAll(ctx, t, true)
	switchProvider(ctx, t, p)
	if run := p.Move(t); run.ExitCode != 0 {
		t.Fatalf("bergrb after starting over: exit %d\n%s", run.ExitCode, tail(run.Log))
	}
	p.Old.ShutDown(ctx, t)
	compareAll(t, pre, captureAll(ctx, t, p.Stack, duck, nil, want))
}

// TestRealWriters_NewProviderUnsupportedTable has a table bergrb cannot rewrite
// in the warehouse. The dry run names it. Going ahead anyway strands it, and
// restoring the catalog dump undoes the whole move.
func TestRealWriters_NewProviderUnsupportedTable(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping testcontainers test in short mode")
	}
	duck := harness.ReaderDuckDB(t)
	ctx := context.Background()
	p := harness.StartProviders(ctx, t, newBucket)
	duck.Exec(t, p.Stack,
		"CREATE SCHEMA lk.duck",
		fmt.Sprintf("CREATE TABLE lk.duck.plain (%s)", realColumns),
		"INSERT INTO lk.duck.plain "+realRows(1, 101),
		fmt.Sprintf("CREATE TABLE lk.duck.vectors (%s) WITH ('format-version'='3')", realColumns),
		"INSERT INTO lk.duck.vectors "+realRows(1, 101),
		"DELETE FROM lk.duck.vectors WHERE id % 10 = 0",
		fmt.Sprintf("CREATE TABLE lk.duck.zlast (%s)", realColumns),
		"INSERT INTO lk.duck.zlast "+realRows(1, 101),
	)
	want := map[tableRef]int64{{"duck", "plain"}: 100, {"duck", "vectors"}: 90, {"duck", "zlast"}: 100}
	pre := captureAll(ctx, t, p.Stack, duck, nil, want)

	dry := p.Move(t, "--dry-run", "--keep-going")
	if dry.ExitCode == 0 || !strings.Contains(dry.Log, `"table":"duck.vectors"`) || !strings.Contains(dry.Log, "V3 deletion vector") {
		t.Fatalf("dry run does not refuse duck.vectors: exit %d\n%s", dry.ExitCode, tail(dry.Log))
	}

	dump := p.DumpCatalog(ctx, t)
	p.CopyAll(ctx, t, false)
	switchProvider(ctx, t, p)
	run := p.Move(t, "--keep-going")
	if run.ExitCode == 0 {
		t.Fatalf("bergrb reported success with an unsupported table:\n%s", tail(run.Log))
	}
	for ref, prefix := range map[tableRef]string{
		{"duck", "plain"}: "s3://customer-new/", {"duck", "zlast"}: "s3://customer-new/", {"duck", "vectors"}: "s3://workspace-old/",
	} {
		if loc := p.LoadCatalogTable(ctx, t, ref.ns, ref.name).MetadataLocation; !strings.HasPrefix(loc, prefix) {
			t.Errorf("%v is at %s, want %s", ref, loc, prefix)
		}
	}

	// Back to the old provider, which bergrb only ever read.
	p.RestoreCatalog(ctx, t, dump)
	p.MinIO = p.Old
	compareAll(t, pre, captureAll(ctx, t, p.Stack, duck, nil, want))

	// A V2 copy of the table can move; its snapshots are lost.
	duck.Exec(t, p.Stack,
		"CREATE TABLE lk.duck.vectors_v2 AS SELECT * FROM lk.duck.vectors",
		"DROP TABLE lk.duck.vectors",
	)
	delete(want, tableRef{"duck", "vectors"})
	want[tableRef{"duck", "vectors_v2"}] = 90
	pre = captureAll(ctx, t, p.Stack, duck, nil, want)
	if dry := p.Move(t, "--dry-run", "--keep-going"); dry.ExitCode != 0 {
		t.Fatalf("dry run after the conversion: exit %d\n%s", dry.ExitCode, tail(dry.Log))
	}
	p.CopyAll(ctx, t, true)
	switchProvider(ctx, t, p)
	if run := p.Move(t); run.ExitCode != 0 {
		t.Fatalf("bergrb after the conversion: exit %d\n%s", run.ExitCode, tail(run.Log))
	}
	p.Old.ShutDown(ctx, t)
	compareAll(t, pre, captureAll(ctx, t, p.Stack, duck, nil, want))
}

// TestRealWriters_NewProviderSameBucketName is why the recipe wants a new bucket
// name. With the old name every URI stays right, so a writer that still holds
// the old provider's address commits a table whose files are not where the
// catalog looks, and no URI shows it.
func TestRealWriters_NewProviderSameBucketName(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping testcontainers test in short mode")
	}
	duck, py := harness.ReaderDuckDB(t), harness.NewPyIceberg(t)
	ctx := context.Background()
	p := harness.StartProviders(ctx, t, "workspace-old")
	want := duckTables(t, p, duck)
	p.CopyAll(ctx, t, false)
	late := py.OpenWriter(t, p.Stack, "duck", "part", 6001, 6011)
	if code, body := p.SwitchEndpoint(ctx, t, p.New); code != http.StatusOK {
		t.Fatalf("switch endpoint and credentials: %d %s", code, body)
	}
	if err := late(); err != nil {
		t.Fatalf("late commit: %v; if catalogs now refuse it, the recipe can allow the old name", err)
	}
	if p.CopyAll(ctx, t, true) == 0 {
		t.Fatal("the late commit left no file at the old provider only; the recipe can allow the old name")
	}
	// Only now, with what was missing copied, is the commit readable.
	part := tableRef{"duck", "part"}
	if n := duck.QueryInt64(t, p.Stack, fmt.Sprintf("SELECT count(*) FROM lk.%s", part)); n != want[part]+10 {
		t.Errorf("%d rows, want %d", n, want[part]+10)
	}
}

// TestNewProvider_MoreThanOnePage has more tables, and more nested namespaces,
// than Lakekeeper lists in one response. bergrb used to move the first 1000 and
// report success. A view is in the warehouse too, which bergrb has to name.
func TestNewProvider_MoreThanOnePage(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping testcontainers test in short mode")
	}
	const n = 1010
	ctx := context.Background()
	p := harness.StartProviders(ctx, t, newBucket)
	schema := map[string]any{"type": "struct", "fields": []any{
		map[string]any{"id": 1, "name": "id", "type": "long", "required": false},
	}}
	createTable := func(ns, name string) {
		p.CatalogRequest(ctx, t, http.MethodPost, "namespaces/"+url.PathEscape(ns)+"/tables", map[string]any{"name": name, "schema": schema})
	}
	p.CreateNamespace(ctx, t, []string{"many"})
	p.CreateNamespace(ctx, t, []string{"parent"})
	for i := range n {
		createTable("many", fmt.Sprintf("t%04d", i))
		p.CreateNamespace(ctx, t, []string{"parent", fmt.Sprintf("n%04d", i)})
	}
	// Whichever end the catalog lists first, one of these is on the second page.
	createTable("parent\x1fn0000", "first")
	createTable(fmt.Sprintf("parent\x1fn%04d", n-1), "last")
	p.CatalogRequest(ctx, t, http.MethodPost, "namespaces/many/views", map[string]any{
		"name": "report", "schema": schema, "properties": map[string]string{},
		"view-version": map[string]any{
			"version-id": 1, "timestamp-ms": time.Now().UnixMilli(), "schema-id": 0,
			"summary": map[string]string{}, "default-namespace": []string{"many"},
			"representations": []any{map[string]string{"type": "sql", "sql": "SELECT 1 AS id", "dialect": "duckdb"}},
		},
	})
	for _, path := range []string{"namespaces/many/tables", "namespaces?parent=parent"} {
		if body := p.CatalogRequest(ctx, t, http.MethodGet, path, nil); !strings.Contains(string(body), `"next-page-token":"`) {
			t.Fatalf("%s fits one page; this test needs more entries", path)
		}
	}

	p.CopyAll(ctx, t, false)
	switchProvider(ctx, t, p)
	run := p.Move(t)
	if run.ExitCode != 0 {
		t.Fatalf("bergrb: exit %d\n%s", run.ExitCode, tail(run.Log))
	}
	if moved := strings.Count(run.Log, `"msg":"table migrated"`); moved != n+2 {
		t.Errorf("bergrb moved %d tables, want %d", moved, n+2)
	}
	if !strings.Contains(run.Log, `"count":1,"views":["many.report"]`) {
		t.Errorf("bergrb did not name the view it left:\n%s", tail(run.Log))
	}
	for _, line := range strings.Split(p.DumpCatalog(ctx, t), "\n") {
		if strings.Contains(line, "s3://workspace-old/") && !strings.Contains(line, "report") {
			t.Errorf("still at the old provider: %.300s", line)
		}
	}
}
