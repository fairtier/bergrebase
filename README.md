# bergrebase

Rebase an Apache Iceberg table onto a new object-storage backing.

`bergrebase` (binary: `bergrb`) is a small standalone tool that moves an
Iceberg table's data and metadata from one S3-compatible bucket to another
and re-points the catalog at the new location. The table identity, history,
and schema are unchanged — like `git rebase`, the table keeps its commits but
sits on a new base.

## Why

Iceberg metadata stores **absolute URIs** for every data file, manifest,
manifest list, statistics file, and historical metadata pointer. If you copy
the bytes from `s3://old/...` to `s3://new/...` and just swap the catalog,
every metadata read still points at the old bucket — reads, writes, and time
travel all break.

The closest existing options are:

- Apache Iceberg's Spark `RewriteTablePath` action — requires Spark.
- Internal Python scripts at various vendors — not packaged.
- [`apache/iceberg-python#2014`](https://github.com/apache/iceberg-python/issues/2014),
  [`trinodb/trino#25499`](https://github.com/trinodb/trino/issues/25499) —
  open requests.

`bergrebase` fills that gap. Single static Go binary, Apache-2.0.

## Coverage

### Iceberg versions

| Version                         | Read | Rewrite | Status                                                                 |
|---------------------------------|------|---------|------------------------------------------------------------------------|
| V1                              | ✅    | ✅       | supported                                                              |
| V2 — append-only                | ✅    | ✅       | supported                                                              |
| V2 — with position-delete files | ✅    | ✅       | supported (file_path column rewritten in-place)                        |
| V2 — with equality-delete files | ✅    | ✅       | supported (file body has no embedded URIs; byte-copy is sufficient)    |
| V3 — without deletion vectors   | ✅    | ✅       | supported                                                              |
| V3 — with deletion vectors      | ✅    | ⛔       | refused with `ErrUnsupportedFeature`; deferred (Puffin footer rewrite) |

V3 deletion vectors live in Puffin files; rewriting them needs a Go
Puffin reader/writer (work item; vendored locally for an upcoming
release). bergrebase detects them up front and aborts the table with a
clear error rather than producing a half-rebased table.

### Catalogs

| Catalog                                 | Status                                          |
|-----------------------------------------|-------------------------------------------------|
| Lakekeeper (REST)                       | ✅ tested in CI, with real writers (v0.12.4)     |
| Apache Polaris (REST)                   | ✅ tested in CI, with hand-built fixtures only   |
| Tabular / Snowflake Open Catalog (REST) | speaks the same REST API; untested              |
| AWS Glue REST shim                      | speaks the same REST API; untested              |
| Nessie (REST)                           | best-effort, untested in CI                     |
| Hive Metastore (Thrift)                 | 🚧 v1.2 — native client     |
| AWS Glue (native)                       | 🚧 v1.2                     |
| JDBC catalog                            | 🚧 v1.2                     |

The REST client first tries a single-call `register` with `overwrite`
(sent in both the query and the body), which swaps the pointer atomically on
catalogs that honour it; Lakekeeper v0.12.4 does. Otherwise it falls back to
`DropTable(purge=false)` + `RegisterTable`, which is **not atomic**: for one
round-trip the table is unregistered, and a process death in between leaves it
so. Polaris 1.4.0 takes this fallback. `bergrb` logs a warning when it does,
and records the table before dropping it so a later run can find it (see
[Known limits](#known-limits)).

### Writers

CI writes real tables through a real Lakekeeper with these, rebases them with
the real binary, deletes the originals, and compares every row, snapshot ID and
time-travel count through DuckDB and pyiceberg:

| Writer                      | Empty | Inserts | Deletes, updates, merges | Partitioned | V3 without deletes | V3 with deletes |
|-----------------------------|-------|---------|--------------------------|-------------|--------------------|-----------------|
| DuckDB 1.5.4, 1.5.6, 2.0.0  | ✅     | ✅       | ✅                        | ✅           | ✅                  | ⛔ refused       |
| pyiceberg 0.12.0            | ✅     | ✅       | ✅                        | ✅           | not tested         | not tested      |

Tables from other writers, Spark and Trino among them, are expected to work but
are not tested here. Rehearse on a copy and compare the results.

### Storage

Anything S3-compatible via `aws-sdk-go-v2` with endpoint override should work:
AWS S3, Cloudflare R2, MinIO, Backblaze B2, Wasabi, DigitalOcean Spaces, Linode
Object Storage, Scaleway, OVHcloud. Only a MinIO-compatible server (Silo) is
exercised by the test suite. GCS and Azure Blob are out of scope for v1.0.

## Usage

```
bergrb \
    --catalog-uri https://lakekeeper.example.com/catalog \
    --catalog-warehouse my-warehouse \
    --catalog-token-from-env LAKEKEEPER_TOKEN \
    --source-prefix s3://old-bucket/iceberg/ \
    --target-prefix s3://new-bucket/iceberg/ \
    --target-endpoint https://<account>.r2.cloudflarestorage.com \
    --target-region auto \
    --namespace analytics \
    --all-tables \
    --dry-run
```

Other flags worth knowing: `--table` (single-table instead of
`--all-tables`), `--all-namespaces` (rebase every table in every
namespace in the warehouse — mutually exclusive with `--namespace`,
`--table`, and `--all-tables`), `--keep-going` (continue past per-table
failures rather than aborting the run), `--current-snapshot-only` (skip
historical snapshots — faster, but breaks time travel; see below), `--no-validate`
(skip the post-migration check), `--source-path-style` /
`--target-path-style` (for MinIO and other servers that need path-style
addressing), `--max-object-size` (raise the per-object read cap —
default 256 MiB — for very large metadata.json or position-delete
files), and matching `--source-endpoint` / `--source-region` for
source-side overrides.

Both prefixes must end with `/` and must not be nested one under the
other — a slash-less prefix would also match sibling paths
(`s3://b/warehouse` matches `s3://b/warehouse2/…`), and a nested pair
breaks idempotent re-runs.

`--current-snapshot-only` rewrites only the current snapshot's manifest list and
manifests. The other snapshots stay in `metadata.json`, their manifest-list URIs
rewritten to the target, but the copies of those files in the target bucket
still name the source. A branch or tag that points at an older snapshot
therefore still reads from the old bucket, and so does anything that opens an
old `metadata.json` from `metadata-log` (`bergrb` never rewrites those files,
with or without the flag). Once the old bucket is gone those reads fail.
Leave the flag off if a branch or tag points at an older snapshot.

Credentials for object storage are read from environment variables, with
`SOURCE_*` and `TARGET_*` prefixes:

```
SOURCE_AWS_ACCESS_KEY_ID, SOURCE_AWS_SECRET_ACCESS_KEY
TARGET_AWS_ACCESS_KEY_ID, TARGET_AWS_SECRET_ACCESS_KEY
```

The target credentials need to read, write, list and delete: `bergrb` keeps a
record of each table it drops under `<target-prefix>_bergrb/dropped-tables/`
(see [Known limits](#known-limits)), and every run lists that place first. The
source credentials need to read and list: `bergrb` lists each table's metadata
directory on the source around the catalog swap, to notice a writer that
committed during it (see [Concurrent writers](#concurrent-writers-must-be-paused)),
and does not swap without that listing.

Prefixes are `s3://`, `s3a://` or `s3n://`. The three name the same S3
objects, and `bergrb` treats them so: a path that Spark wrote as
`s3a://old-bucket/...` is rebased under `--source-prefix s3://old-bucket/` as
well, keeping its own spelling (`s3a://new-bucket/...`), and validation flags
a path left at the source whatever its spelling. The scheme is compared without
regard to case; bucket and key are compared byte for byte.

For full operational recipes — same-catalog bucket move, catalog swap
with data in place (where you don't need `bergrebase`), catalog swap
with bucket move, disaster-recovery clone, and a move to another storage
provider — see
[`docs/migration-recipes.md`](./docs/migration-recipes.md).

## How it works

### The problem in one paragraph

Iceberg metadata embeds absolute URIs at every layer: data file paths
inside manifests, manifest paths inside manifest lists, snapshot paths and
metadata-log entries and statistics-file paths inside `metadata.json`, and
future-write hints inside `properties["write.*.path"]`. A bulk byte copy
preserves none of those references. To move a table to a new bucket you
have to rewrite all of them, in the right order, without touching anything
that *isn't* a path.

### Algorithm

1. **Load the table** from the catalog and resolve the current
   `metadata.json` URI. If it already begins with the target prefix, the
   table is already rebased — exit cleanly (idempotent).
2. **Walk the metadata graph bottom-up**: for each snapshot, read its
   manifest list, then each manifest it points to, then the data file
   entries inside each manifest. Path-bearing fields are mutated in
   memory.
3. **Rewrite paths via strict prefix substitution.** Only strings that
   begin with `--source-prefix` are rewritten, and only on the documented
   path-bearing fields. Nothing else is touched.
4. **Write rewritten manifests first**, then update each manifest list
   entry's `manifest_length` (Avro field id 501) to match the actual
   on-disk byte length of the new manifest. Mismatches are rejected by
   readers, so this has to be exact.
5. **Write rewritten manifest lists**, then rewrite `metadata.json` with
   updated `location`, `snapshots[].manifest-list`, `metadata-log[]`,
   `statistics`, `partition-statistics`, and the `write.*.path` property
   keys.
6. **Every file is written at the same key it had in the source bucket**
   (just under the new prefix). Re-running the same command is a no-op for
   files already present, which means partial runs and SIGKILLs before the
   catalog swap resume cleanly.
7. **Catalog swap.** Prefer a single `register` with `overwrite` (atomic
   where the catalog honours it); otherwise `DropTable(purge=false)` +
   `RegisterTable`, which is not atomic. Before the drop, record the table
   and its old metadata location on stdout and in the target bucket. On
   register failure, roll the catalog pointer back to the old metadata
   location so reads keep working. Around the swap, list the table's
   metadata directory on the source; a metadata file that appeared in
   between fails the table (see [Concurrent writers](#concurrent-writers-must-be-paused)).
8. **Validate.** `LoadTable` post-swap, confirm the snapshot ID matches,
   `HEAD` every live data and delete file of the current snapshot on the
   target and compare its size with the manifest, read every live
   position-delete file and refuse if a row still names the source, and refuse if any metadata, manifest-list or manifest URI reachable
   from the new `metadata.json` still names the source prefix (the sign of a
   source re-copied over the rewritten files). `--no-validate` skips this.
9. **Check that nothing was left out.** After the last table, list the selected
   tables again and exit non-zero, naming them, if any is not at the target or
   has disappeared. Always on. It covers the tables the catalog shows to the
   identity `bergrb` runs as.

### Footguns we avoid

- **No global string replace.** A `strings.ReplaceAll` over the source
  bucket name would corrupt user data — Avro `lower_bounds` and
  `upper_bounds` are raw bytes, and a column whose values happen to start
  with the bucket name would be silently mangled. Only documented
  path-bearing fields are touched.
- **Future-write hints are rewritten too.** The properties
  `write.object-storage.path`, `write.data.path`, `write.metadata.path`,
  and `write.folder-storage.path` tell engines where to put new files.
  Skip them and the next write after migration lands in the old bucket.
- **Bottom-up order is required.** `manifest_length` references the
  rewritten manifest's actual byte size, so the inner file has to exist
  before the outer file can record its length.

### Validation is best-effort

The post-rebase check confirms the catalog now serves the new
`metadata.json` (matching snapshot ID), that every live data and delete file
of the current snapshot exists in the target bucket, and that no metadata URI
reachable from it still points at the source prefix. Each of those files must
also have the size its manifest declares, and every live position-delete file's
`file_path` rows must name the target: an original delete file restored over
the rewritten one would otherwise stop applying, silently bringing deleted
rows back. Data-file contents are not read. It runs after the swap; see
[what to do if it fails](./docs/migration-recipes.md#if-validation-fails-after-the-swap). It does **not** re-read
every data file footer or compare per-column statistics. Full
correctness verification belongs to your data pipeline (e.g.
`SELECT count(*)` and checksum comparisons against the pre-rebase table);
the test harness in this repo does that against DuckDB and pyiceberg, but it
can only speak for the writers and catalogs it runs.

### Concurrent writers must be paused

Writers committing during a rebase create new snapshots that point at the
old bucket and are missed by the rewriter. Pausing writers is the
caller's responsibility — bergrebase doesn't take catalog locks.

What `bergrb` does about a writer that was not paused:

- A commit between `LoadTable` and the swap moves the pointer; the swap
  reloads the table first and refuses (`ErrCatalogDrift`), changing nothing.
- A commit that lands after that reload and before the register cannot be
  refused: the REST `register` call has no precondition, and the commit
  endpoint, which has, cannot set a metadata location. The register replaces
  the commit and the catalog keeps no trace of it. The commit's metadata file
  stays in storage, next to the one it replaced, so `bergrb` lists that
  directory on the source before the swap and again after it. A metadata file
  that appeared in between fails the table and the run (exit 1), naming the
  file; the catalog is left at the new location. It may be a commit or what a
  failed commit left behind, which `bergrb` cannot tell apart. The check is
  recorded under `<target-prefix>_bergrb/concurrent-commits/` before the swap
  (no record, no swap) and the record goes only once the check finds nothing:
  a run that is killed or cannot list after the swap leaves it, and a run
  started ten minutes or more later finishes the check (one started sooner
  refuses, since another run may still be swapping). A record naming a file makes every later run with
  the same `--target-prefix`, dry runs included, exit non-zero until you delete
  it. Leave `_bergrb/` out of any bulk copy of the target onward. If the file is a
  commit, register the table at it first (with overwrite, or drop without
  purge and register), then delete the record and run `bergrb` again with
  writers paused.
- Not seen: a commit whose metadata file was written before the first listing
  but reached the catalog after the reload (one catalog request wide), and one
  that wrote its metadata somewhere else (a commit that also changes
  `write.metadata.path`).
- A writer that opened the table before the swap and commits after it is
  accepted (bergrb keeps snapshot ids), and its snapshot points at the source.
  Validation catches it when it lands before the post-swap reload; after that,
  only the next run's validation of the table does. See the late-writes table
  in [`docs/migration-recipes.md`](./docs/migration-recipes.md).

## Implemented in v1.0

- Rewrite engine for V1, V2 (append-only, position-deletes,
  equality-deletes), and V3 without deletion vectors.
- V2 position-delete Parquet bodies rewritten in-place
  (`file_path` column substituted via `arrow-go`); equality-delete
  bodies pass through unchanged because they hold no embedded URIs.
- REST catalog client with single-call register-with-overwrite (atomic;
  Lakekeeper) and a non-atomic `DropTable + RegisterTable` fallback
  (Polaris 1.4.0). Auto-detects which the server supports; rolls back on
  register failure.
- S3-compatible storage via `aws-sdk-go-v2` with endpoint, region, and
  path-style overrides (works against AWS S3, R2, MinIO, etc.).
- CLI with `--dry-run`, `--all-tables` / `--table`,
  `--all-namespaces` for warehouse-wide rebases, `--keep-going`,
  `--current-snapshot-only`, `--no-validate`, and matching
  `--source-*` / `--target-*` storage flags.
- Explicit refusal (`ErrUnsupportedFeature`) for V3 deletion vectors
  — never produces a half-rebased table.
- Testcontainers harness covering merge-gate scenarios across
  Lakekeeper + Polaris + an S3-compatible server, with real DuckDB and
  pyiceberg writers against Lakekeeper.

## Deferred to v1.1

- **V3 deletion-vector rewrite** — Puffin footer rewrite. Blocked on
  there being no Go Puffin library; vendored locally, upstreaming in
  progress.
- **Iceberg view migration** — separate metadata shape, not handled by
  the table-rewrite path. `bergrb` warns with the names of the views it leaves
  behind, or says that the catalog would not list them.

## Planned for v1.2

- Native Hive Metastore (Thrift) catalog client.
- Native AWS Glue catalog client.
- JDBC catalog client.
- Nessie compatibility test (REST should work today; not yet covered in
  CI).

## Known limits

- `iceberg-go` is at v0.x; minor-version bumps may require coordinated
  updates here.
- Lakekeeper will not change a warehouse's bucket over its API, so a bucket
  move means editing its Postgres row first; see
  [`docs/migration-recipes.md`](./docs/migration-recipes.md).
- Register-with-overwrite auto-detection is heuristic (capability
  advertisement varies across servers and versions).
- On the drop+register fallback (Polaris 1.4.0, and any catalog that does
  not honour `overwrite`) the swap is not atomic. A SIGKILL or OOM between
  `DropTable` and `RegisterTable`, or a register and rollback that both fail
  (a catalog restarting, allowed locations already narrowed), leaves the
  catalog with no entry for the table, and the table is in no listing. The
  data files and both `metadata.json` files survive; the table has to be
  registered again by hand. "Run it again" is not the recovery: **read the
  failure first.** To make that hard to miss, `bergrb` prints the table and
  both metadata locations to stdout before each drop and writes them to
  `<target-prefix>_bergrb/dropped-tables/`, with its `table-uuid`. Every run
  checks those records first and, while a recorded table does not load or a
  different table has taken its name, exits non-zero without doing anything
  else and prints how to register it again. Rerun with the same
  `--target-prefix` until no record is left. The shipped
  Kubernetes Jobs do not retry (`backoffLimit: 0`). The single-call path is
  unaffected.

## Building

```bash
go build -o bergrb ./cmd/bergrb
```

A multi-stage Dockerfile produces a static distroless image:

```bash
docker build -t bergrebase:dev .
```

Go 1.26. The Docker build uses `CGO_ENABLED=0`, `GOAMD64=v3`, and a
distroless nonroot final stage.
Releases publish it for amd64 and arm64 as `ghcr.io/fairtier/bergrebase:<version>`
and `:<major>.<minor>`, without a `v` (`1.3.0`, `1.3`), and moves `:latest`. Releases before 1.3.0
are amd64 only.

## Running on Kubernetes

See [`k8s/README.md`](./k8s/README.md) for running `bergrb` as a
`batch/v1` Job.

## License

Apache 2.0. See [`LICENSE`](./LICENSE).
