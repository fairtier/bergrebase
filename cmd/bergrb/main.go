// Command bergrebase rewrites absolute object-storage URIs
// inside Apache Iceberg metadata after a bulk byte copy from one
// S3-compatible bucket to another, then re-points the catalog at the
// rewritten metadata.
//
// See ../../README.md for usage.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/fairtier/bergrebase/internal/catalog"
	"github.com/fairtier/bergrebase/internal/catalog/rest"
	"github.com/fairtier/bergrebase/internal/rewrite"
	"github.com/fairtier/bergrebase/internal/storage"
)

type config struct {
	catalogURI       string
	catalogWarehouse string
	catalogTokenEnv  string

	sourcePrefix    string
	sourceEndpoint  string
	sourceRegion    string
	sourcePathStyle bool

	targetPrefix    string
	targetEndpoint  string
	targetRegion    string
	targetPathStyle bool

	namespace     string
	table         string
	allTables     bool
	allNamespaces bool
	dryRun        bool
	currentOnly   bool
	keepGoing     bool
	noValidate    bool

	maxObjectSize int64
}

func parseFlags() (*config, error) {
	c := &config{}

	flag.StringVar(&c.catalogURI, "catalog-uri", "", "Iceberg REST catalog base URI (required)")
	flag.StringVar(&c.catalogWarehouse, "catalog-warehouse", "", "warehouse name or UUID (required)")
	flag.StringVar(&c.catalogTokenEnv, "catalog-token-from-env", "LAKEKEEPER_TOKEN", "env var holding the bearer token (leave empty for unauthenticated catalogs)")

	flag.StringVar(&c.sourcePrefix, "source-prefix", "", "source URI prefix, e.g. s3://old-bucket/iceberg/ (required)")
	flag.StringVar(&c.sourceEndpoint, "source-endpoint", "", "S3 endpoint for source (omit for AWS S3)")
	flag.StringVar(&c.sourceRegion, "source-region", "", "S3 region for source")
	flag.BoolVar(&c.sourcePathStyle, "source-path-style", false, "use path-style addressing for source")

	flag.StringVar(&c.targetPrefix, "target-prefix", "", "target URI prefix, e.g. s3://new-bucket/iceberg/ (required)")
	flag.StringVar(&c.targetEndpoint, "target-endpoint", "", "S3 endpoint for target (omit for AWS S3)")
	flag.StringVar(&c.targetRegion, "target-region", "", "S3 region for target")
	flag.BoolVar(&c.targetPathStyle, "target-path-style", false, "use path-style addressing for target")

	flag.StringVar(&c.namespace, "namespace", "", "Iceberg namespace (dot-separated; required unless --all-namespaces)")
	flag.StringVar(&c.table, "table", "", "single table to migrate (mutually exclusive with --all-tables)")
	flag.BoolVar(&c.allTables, "all-tables", false, "migrate every table in the namespace")
	flag.BoolVar(&c.allNamespaces, "all-namespaces", false, "rebase every table in every namespace in the warehouse (mutually exclusive with --namespace, --table, --all-tables)")

	flag.Int64Var(&c.maxObjectSize, "max-object-size", 0, "cap in bytes on any single object read; 0 uses the default (256 MiB). Raise for very large metadata.json or position-delete files")

	flag.BoolVar(&c.dryRun, "dry-run", false, "walk the metadata graph and report planned changes; no writes")
	flag.BoolVar(&c.currentOnly, "current-snapshot-only", false, "rewrite only the current snapshot: faster, but time travel, and branches or tags on older snapshots, keep reading the source bucket")
	flag.BoolVar(&c.keepGoing, "keep-going", false, "continue past per-table failures")
	flag.BoolVar(&c.noValidate, "no-validate", false, "skip post-migration LoadTable + HEAD validation")

	flag.Parse()

	if err := c.validate(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *config) validate() error {
	missing := []string{}
	if c.catalogURI == "" {
		missing = append(missing, "--catalog-uri")
	}
	if c.catalogWarehouse == "" {
		missing = append(missing, "--catalog-warehouse")
	}
	if c.sourcePrefix == "" {
		missing = append(missing, "--source-prefix")
	}
	if c.targetPrefix == "" {
		missing = append(missing, "--target-prefix")
	}
	if !c.allNamespaces && c.namespace == "" {
		missing = append(missing, "--namespace")
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required flags: %s", strings.Join(missing, ", "))
	}
	if c.allNamespaces {
		conflicts := []string{}
		if c.namespace != "" {
			conflicts = append(conflicts, "--namespace")
		}
		if c.table != "" {
			conflicts = append(conflicts, "--table")
		}
		if c.allTables {
			conflicts = append(conflicts, "--all-tables")
		}
		if len(conflicts) > 0 {
			return fmt.Errorf("--all-namespaces is mutually exclusive with: %s",
				strings.Join(conflicts, ", "))
		}
	} else {
		hasTable := c.table != ""
		if hasTable == c.allTables {
			return errors.New("exactly one of --table or --all-tables is required")
		}
	}
	// bergrb reads and writes S3 only. s3a:// and s3n:// are the same
	// locations as s3:// (rewrite.PrefixMapping), so the checks below
	// compare by location, not by spelling.
	for _, f := range [][2]string{{"--source-prefix", c.sourcePrefix}, {"--target-prefix", c.targetPrefix}} {
		if scheme, _ := rewrite.SplitScheme(f[1]); !rewrite.IsS3Scheme(scheme) {
			return fmt.Errorf("%s %q must start with s3://, s3a:// or s3n://", f[0], f[1])
		}
	}
	if rewrite.SameLocation(c.sourcePrefix, c.targetPrefix) {
		return errors.New("--source-prefix and --target-prefix must differ")
	}
	// A slash-less prefix also matches sibling paths ("s3://b/warehouse"
	// matches "s3://b/warehouse2/…"), silently rebasing tables the bulk
	// copy never covered.
	if !strings.HasSuffix(c.sourcePrefix, "/") {
		return fmt.Errorf("--source-prefix %q must end with '/'", c.sourcePrefix)
	}
	if !strings.HasSuffix(c.targetPrefix, "/") {
		return fmt.Errorf("--target-prefix %q must end with '/'", c.targetPrefix)
	}
	// Nested prefixes break idempotency: with the target under the
	// source, every rewritten path still matches the source prefix and a
	// re-run rewrites it again (s3://b/x/deep/deep/…).
	if rewrite.HasLocationPrefix(c.targetPrefix, c.sourcePrefix) || rewrite.HasLocationPrefix(c.sourcePrefix, c.targetPrefix) {
		return errors.New("--source-prefix and --target-prefix must not be nested one under the other")
	}
	if c.maxObjectSize < 0 {
		return errors.New("--max-object-size must be >= 0")
	}
	return nil
}

func main() {
	os.Exit(realMain())
}

func realMain() int {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := parseFlags()
	if err != nil {
		logger.Error("flag error", "err", err)
		return 2
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if err := run(ctx, cfg); err != nil {
		logger.Error("rewrite failed", "err", err)
		return 1
	}
	return 0
}

func run(ctx context.Context, cfg *config) error {
	// An empty token is fine if and only if the catalog runs
	// unauthenticated (typical for dev/test stacks). We don't gate on
	// it here — production catalogs will return their own 401, which
	// is a clearer error than a synthetic "no token" message that
	// can't tell which catalogs need one. cfg.dryRun has no bearing on
	// auth: dry-run still calls LoadTable / ListTables.
	token := os.Getenv(cfg.catalogTokenEnv)
	if token != "" && strings.HasPrefix(cfg.catalogURI, "http://") {
		slog.Warn("catalog URI uses plain http with a bearer token; the token travels in cleartext",
			"catalog_uri", cfg.catalogURI)
	}

	sourceCreds, err := sideCredentials("SOURCE")
	if err != nil {
		return err
	}
	targetCreds, err := sideCredentials("TARGET")
	if err != nil {
		return err
	}

	source := storage.New(storage.Config{
		Region:          cfg.sourceRegion,
		Endpoint:        cfg.sourceEndpoint,
		PathStyle:       cfg.sourcePathStyle,
		AccessKeyID:     sourceCreds.accessKeyID,
		SecretAccessKey: sourceCreds.secretAccessKey,
		SessionToken:    sourceCreds.sessionToken,
		MaxObjectSize:   cfg.maxObjectSize,
	})

	target := storage.New(storage.Config{
		Region:          cfg.targetRegion,
		Endpoint:        cfg.targetEndpoint,
		PathStyle:       cfg.targetPathStyle,
		AccessKeyID:     targetCreds.accessKeyID,
		SecretAccessKey: targetCreds.secretAccessKey,
		SessionToken:    targetCreds.sessionToken,
		MaxObjectSize:   cfg.maxObjectSize,
	})

	journal := newDropJournal(target, cfg.targetPrefix, cfg.catalogURI, os.Stdout)
	journal.dryRun = cfg.dryRun
	cat := rest.New(rest.Config{
		URI:       cfg.catalogURI,
		Warehouse: cfg.catalogWarehouse,
		Token:     token,
		Journal:   journal,
	})

	engine := &rewrite.Engine{
		Source: source,
		Target: target,
		Opts: rewrite.Options{
			Mapping: rewrite.PrefixMapping{
				Source: cfg.sourcePrefix,
				Target: cfg.targetPrefix,
			},
			CurrentSnapshotOnly: cfg.currentOnly,
			DryRun:              cfg.dryRun,
		},
	}

	return migrate(ctx, cfg, cat, engine, target, journal)
}

// migrate moves the selected tables. It refuses to start while a table an
// earlier run dropped is missing from the catalog: that run may have exited 1,
// but a rerun would otherwise find nothing wrong, since the catalog no longer
// lists the table, and exit 0.
func migrate(ctx context.Context, cfg *config, cat catalog.Catalog, engine *rewrite.Engine, target rewrite.Storage, journal *dropJournal) error {
	// A race record means an earlier swap may have overwritten a commit; a
	// rerun would find the table at the target and exit 0.
	src, _ := engine.Source.(lister)
	if err := errors.Join(journal.check(ctx, cat), journal.checkRaces(ctx, src)); err != nil {
		return err
	}

	batches, err := selectBatches(ctx, cat, cfg)
	if err != nil {
		return fmt.Errorf("select tables: %w", err)
	}

	var (
		firstErr     error
		totalOK      int
		totalFailed  int
		nsCount      int
		multiSummary = cfg.allNamespaces
		moved        []catalog.Identifier
	)
	for _, batch := range batches {
		nsCount++
		var nsOK, nsFailed int
		for _, id := range batch.tables {
			if err := migrateOne(ctx, cat, engine, target, journal, id, cfg); err != nil {
				slog.Error("table migration failed", "table", qualifiedName(id), "err", err)
				nsFailed++
				if firstErr == nil {
					firstErr = err
				}
				if !cfg.keepGoing {
					if multiSummary {
						slog.Info(
							"namespace summary",
							"namespace", namespaceLabel(batch.ns),
							"rebased", nsOK,
							"failed", nsFailed,
						)
					}
					return err
				}
				continue
			}
			nsOK++
			moved = append(moved, id)
			slog.Info("table migrated", "table", qualifiedName(id))
		}
		totalOK += nsOK
		totalFailed += nsFailed
		if multiSummary {
			slog.Info(
				"namespace summary",
				"namespace", namespaceLabel(batch.ns),
				"rebased", nsOK,
				"failed", nsFailed,
			)
		}
	}
	if multiSummary {
		slog.Info(
			"warehouse summary",
			"namespaces", nsCount,
			"rebased", totalOK,
			"failed", totalFailed,
		)
	}
	if cfg.table == "" {
		warnViews(ctx, cat, batches)
	}
	if cfg.dryRun {
		return firstErr
	}
	return errors.Join(firstErr, checkComplete(ctx, cat, cfg, moved), journal.check(ctx, cat), journal.checkRaces(ctx, src))
}

// warnViews names the views in batches' namespaces, which bergrb leaves at the
// source, and the namespaces whose views the catalog would not list.
func warnViews(ctx context.Context, cat catalog.Catalog, batches []nsBatch) {
	var names, unknown []string
	var firstErr error
	for _, batch := range batches {
		views, err := cat.ListViews(ctx, batch.ns)
		if err != nil {
			unknown = append(unknown, namespaceLabel(batch.ns))
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		for _, id := range views {
			names = append(names, qualifiedName(id))
		}
	}
	if len(names) > 0 {
		slog.Warn("bergrb does not move views; these stay at the source and stop working when it is gone",
			"count", len(names), "views", names)
	}
	if len(unknown) > 0 {
		slog.Warn("could not list views; bergrb does not move views, so check these namespaces for them yourself",
			"count", len(unknown), "namespaces", unknown, "first_err", firstErr)
	}
}

// checkComplete lists the selected tables again after the move. Every one has to
// be at the target, and every table this run moved has to be there still. It
// catches a table the first listing left out, one created at the source
// meanwhile, and one that was moved and then lost. It cannot see a table the
// catalog hides from this identity.
func checkComplete(ctx context.Context, cat catalog.Catalog, cfg *config, moved []catalog.Identifier) error {
	batches, err := selectBatches(ctx, cat, cfg)
	if err != nil {
		return fmt.Errorf("final check: list tables again: %w", err)
	}
	key := func(id catalog.Identifier) string {
		return strings.Join(id.Namespace, "\x1f") + "\x1f" + id.Name
	}
	listed := map[string]bool{}
	bad := 0
	for _, batch := range batches {
		for _, id := range batch.tables {
			listed[key(id)] = true
			tbl, err := cat.LoadTable(ctx, id)
			switch {
			case err != nil:
				slog.Error("final check: cannot load table", "table", qualifiedName(id), "err", err)
				bad++
			case !rewrite.HasLocationPrefix(tbl.MetadataLocation, cfg.targetPrefix):
				slog.Error("final check: table is not at the target",
					"table", qualifiedName(id), "metadata_location", tbl.MetadataLocation)
				bad++
			}
		}
	}
	for _, id := range moved {
		if !listed[key(id)] {
			slog.Error("final check: moved table is no longer in the catalog", "table", qualifiedName(id))
			bad++
		}
	}
	if bad > 0 {
		return fmt.Errorf("final check: the move is incomplete: %d tables are missing or not at the target", bad)
	}
	slog.Info("final check passed: every listed table is at the target", "tables", len(listed))
	return nil
}

// awsCredentials is one side's static credential triple.
type awsCredentials struct {
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
}

// sideCredentials reads the <SIDE>_AWS_* env triple for one side of the
// migration and logs which credential source that side will use. In a
// two-account migration tool a silent fall-through to the SDK default
// chain (env AWS_*, shared config, IMDS) can sign writes with the wrong
// identity, so the fallback is loud, and a half-set key pair — almost
// always a typo in one of the variable names — is an error rather than
// a silent fallback.
func sideCredentials(side string) (awsCredentials, error) {
	creds := awsCredentials{
		accessKeyID:     os.Getenv(side + "_AWS_ACCESS_KEY_ID"),
		secretAccessKey: os.Getenv(side + "_AWS_SECRET_ACCESS_KEY"),
		sessionToken:    os.Getenv(side + "_AWS_SESSION_TOKEN"),
	}
	if (creds.accessKeyID == "") != (creds.secretAccessKey == "") {
		return awsCredentials{}, fmt.Errorf(
			"%s_AWS_ACCESS_KEY_ID and %s_AWS_SECRET_ACCESS_KEY must be set together (exactly one is set — typo in the variable name?)",
			side, side,
		)
	}
	if creds.accessKeyID == "" {
		slog.Warn("no static credentials in env; using the AWS SDK default chain (env AWS_*, shared config, IMDS)",
			"side", strings.ToLower(side), "env_vars", side+"_AWS_ACCESS_KEY_ID/"+side+"_AWS_SECRET_ACCESS_KEY")
	} else {
		slog.Info("using static credentials from env",
			"side", strings.ToLower(side), "access_key_id_env", side+"_AWS_ACCESS_KEY_ID")
	}
	return creds, nil
}

// nsBatch groups the tables to rebase in a single namespace.
type nsBatch struct {
	ns     catalog.Namespace
	tables []catalog.Identifier
}

func selectBatches(ctx context.Context, cat catalog.Catalog, cfg *config) ([]nsBatch, error) {
	if cfg.allNamespaces {
		all, err := listAllNamespaces(ctx, cat)
		if err != nil {
			return nil, err
		}
		batches := make([]nsBatch, 0, len(all))
		for _, ns := range all {
			tables, err := cat.ListTables(ctx, ns)
			if err != nil {
				return nil, fmt.Errorf("list tables in %s: %w", namespaceLabel(ns), err)
			}
			batches = append(batches, nsBatch{ns: ns, tables: tables})
		}
		return batches, nil
	}
	ns := strings.Split(cfg.namespace, ".")
	if cfg.allTables {
		tables, err := cat.ListTables(ctx, ns)
		if err != nil {
			return nil, err
		}
		return []nsBatch{{ns: ns, tables: tables}}, nil
	}
	return []nsBatch{{
		ns:     ns,
		tables: []catalog.Identifier{{Namespace: ns, Name: cfg.table}},
	}}, nil
}

// listAllNamespaces walks the warehouse breadth-first, returning every
// namespace (root and nested). Tables can live at any level so the caller
// must call ListTables on each namespace returned, not only on leaves.
//
// The visited set guards against a buggy catalog listing a namespace
// under itself (or any other cycle), which would otherwise loop forever
// and grow the queue unboundedly.
func listAllNamespaces(ctx context.Context, cat catalog.Catalog) ([]catalog.Namespace, error) {
	roots, err := cat.ListNamespaces(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("list root namespaces: %w", err)
	}
	all := make([]catalog.Namespace, 0, len(roots))
	visited := make(map[string]bool, len(roots))
	queue := append([]catalog.Namespace(nil), roots...)
	for len(queue) > 0 {
		ns := queue[0]
		queue = queue[1:]
		// Join with the same U+001F separator the REST spec uses for
		// path segments — it cannot appear inside a namespace element,
		// so the key is collision-free (unlike ".").
		key := strings.Join(ns, "\x1f")
		if visited[key] {
			continue
		}
		visited[key] = true
		all = append(all, ns)
		children, err := cat.ListNamespaces(ctx, ns)
		if err != nil {
			return nil, fmt.Errorf("list child namespaces of %s: %w", namespaceLabel(ns), err)
		}
		queue = append(queue, children...)
	}
	return all, nil
}

func namespaceLabel(ns catalog.Namespace) string {
	if len(ns) == 0 {
		return "<root>"
	}
	return strings.Join(ns, ".")
}

func migrateOne(ctx context.Context, cat catalog.Catalog, engine *rewrite.Engine, target rewrite.Storage, journal *dropJournal, id catalog.Identifier, cfg *config) error {
	tbl, err := cat.LoadTable(ctx, id)
	if err != nil {
		return fmt.Errorf("load table: %w", err)
	}

	// After a successful swap the pointer starts with the target prefix.
	// Treat that as "already migrated" rather than failing the
	// source-prefix check inside RewriteTable, so a re-run over a
	// partially migrated namespace converges instead of erroring on the
	// tables that already made it across. It still validates: an earlier run
	// that swapped and then failed validation must not turn into exit 0 here,
	// or an operator deletes the source with data files missing from the target.
	if rewrite.HasLocationPrefix(tbl.MetadataLocation, cfg.targetPrefix) {
		slog.Info("table already migrated; nothing to rewrite",
			"table", qualifiedName(id), "metadata_location", tbl.MetadataLocation)
		if cfg.noValidate {
			return nil
		}
		if err := validateAfterSwap(ctx, cat, target, engine.Opts.Mapping, id, tbl.MetadataLocation, tbl.CurrentSnapshotID); err != nil {
			return fmt.Errorf("already-migrated table failed validation: %w", err)
		}
		return nil
	}

	res, err := engine.RewriteTable(ctx, tbl.MetadataLocation)
	if err != nil {
		return fmt.Errorf("rewrite metadata: %w", err)
	}
	slog.Info(
		"metadata rewritten",
		"old", res.OldMetadataLocation,
		"new", res.NewMetadataLocation,
		"manifest_lists", res.ManifestListsRewritten,
		"manifests", res.ManifestsRewritten,
		"stats_files", res.StatsFilesRewritten,
	)

	if cfg.dryRun {
		return nil
	}

	src, ok := engine.Source.(lister)
	if !ok {
		return fmt.Errorf("swap catalog pointer: source storage %T cannot list objects, so a concurrent commit would go unnoticed; not swapped", engine.Source)
	}
	if err := swapGuarded(ctx, cat, src, journal, id, tbl.MetadataLocation, res.NewMetadataLocation); err != nil {
		return fmt.Errorf("swap catalog pointer: %w", err)
	}

	if cfg.noValidate {
		return nil
	}
	if err := validateAfterSwap(ctx, cat, target, engine.Opts.Mapping, id, res.NewMetadataLocation, tbl.CurrentSnapshotID); err != nil {
		return fmt.Errorf("post-swap validation: %w", err)
	}
	return nil
}

// validateAfterSwap performs the catalog-side and storage-side halves
// of the post-rebase validation: the catalog resolves expectedLoc, and
// every live data/delete file of the current snapshot exists on target
// at its declared size, with no metadata URI or position-delete row left
// under the source prefix. Data-file contents are not read.
func validateAfterSwap(ctx context.Context, cat catalog.Catalog, target rewrite.Storage, mapping rewrite.PrefixMapping, id catalog.Identifier, expectedLoc string, expectedSnap *int64) error {
	reloaded, err := cat.LoadTable(ctx, id)
	if err != nil {
		return fmt.Errorf("reload after swap: %w", err)
	}
	if reloaded.MetadataLocation != expectedLoc {
		return fmt.Errorf("catalog pointer drifted: have %q, expected %q",
			reloaded.MetadataLocation, expectedLoc)
	}
	if !snapshotIDsEqual(reloaded.CurrentSnapshotID, expectedSnap) {
		return fmt.Errorf("current-snapshot-id drifted: have %v, expected %v",
			snapshotID(reloaded.CurrentSnapshotID), snapshotID(expectedSnap))
	}
	return rewrite.ValidateAfterSwap(ctx, target, expectedLoc, mapping)
}

func snapshotIDsEqual(a, b *int64) bool {
	switch {
	case a == nil && b == nil:
		return true
	case a == nil || b == nil:
		return false
	default:
		return *a == *b
	}
}

func snapshotID(p *int64) string {
	if p == nil {
		return "<nil>"
	}
	return strconv.FormatInt(*p, 10)
}

func qualifiedName(id catalog.Identifier) string {
	return strings.Join(append(id.Namespace, id.Name), ".")
}
