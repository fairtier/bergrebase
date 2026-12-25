# Design

`bergrebase` rebases an Apache Iceberg table onto a new object-storage
backing: data is copied byte-for-byte to the new bucket, every metadata
file is rewritten so its absolute URIs reference the new location, and
the catalog pointer is swapped (atomically where the catalog supports
register-with-overwrite; see D2). The table identity, history,
schema, and snapshot IDs are preserved.

This document covers the architecture: what gets rewritten, the design
decisions behind the rewrite + swap, the algorithm, operational ordering,
and edge cases.

For acceptance criteria and scenarios see
[`testing.md`](./testing.md). For coverage matrices and the roll-out plan
see [`roadmap.md`](./roadmap.md). For the Puffin sub-project plan see
[`puffin.md`](./puffin.md).

## What gets rewritten

Drawn from the Iceberg [table spec](https://iceberg.apache.org/spec/) and
[manifest spec](https://github.com/apache/iceberg/blob/main/format/spec.md).

### `metadata.json` (table metadata, JSON)

| Field                                                | Path?                                                                                                                    |
|------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------|
| `location`                                           | YES — table base URI                                                                                                     |
| `metadata-log[].metadata-file`                       | YES — past `vN.metadata.json` URIs                                                                                       |
| `snapshots[].manifest-list`                          | YES — manifest-list `.avro` URI                                                                                          |
| `snapshots[].manifests` (V1 only)                    | YES — flat list of manifest URIs                                                                                         |
| `statistics[].statistics-path`                       | YES — Puffin stats file URI                                                                                              |
| `partition-statistics[].statistics-path`             | YES                                                                                                                      |
| `properties["write.object-storage.path"]`            | YES (and `write.metadata.path`, `write.data.path`, `write.folder-storage.path`) — **future-write hints, easy to forget** |
| `refs.<name>.snapshot-id`                            | NO                                                                                                                       |
| `encryption-keys[].kms-key-id`                       | NO (KMS, not S3)                                                                                                         |
| `next-row-id` (V3)                                   | NO                                                                                                                       |

### Manifest list — Avro

| Field                      | Path?                                                                                                   |
|----------------------------|---------------------------------------------------------------------------------------------------------|
| `manifest_path` (id 500)   | YES                                                                                                     |
| `manifest_length` (id 501) | NO, but **must be re-computed** because the manifest's byte length changes when its path strings change |
| everything else            | NO                                                                                                      |

### Manifest — Avro

| Field                                                                                  | Path?                                                                                                                                                                                                                                                                        |
|----------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `data_file.file_path` (id 100)                                                         | YES                                                                                                                                                                                                                                                                          |
| `data_file.referenced_data_file` (id 143, V2+ for delete files, V3 mandatory for DVs)  | YES                                                                                                                                                                                                                                                                          |
| `data_file.lower_bounds` / `upper_bounds` (ids 125/128)                                | NO for data and equality-delete entries, even if a data column literally holds bucket strings — bounds describe data, not paths. **YES for position-delete entries, field ids 2147483546 (`file_path`) and 2147483646 (`_file`, where DuckDB up to 1.5.6 puts the same bounds)**: they hold absolute data-file URIs and engines match delete files by them. A bound that is not under the target prefix afterwards (truncated by its writer) is removed: kept, it would exclude the moved data files |
| `data_file.file_size_in_bytes` (id 104)                                                | NO for byte-copied files. **YES for position-delete entries**: the body re-encode can change the byte length, and readers open the file at the declared length. `split_offsets` / `column_sizes` describe the old layout and are cleared on those entries                        |
| `data_file.content_offset`, `content_size_in_bytes` (V3 DV)                            | NO — offsets inside the Puffin, unaffected by metadata-only rewrites                                                                                                                                                                                                         |

`referenced_data_file` must be rewritten, not only kept: a reader that matches
delete files by it ignores a delete file whose reference names no data file in the
table. Releases up to v1.2.1 dropped the field from V2 manifests instead, which is
safe, because readers then fall back to the delete file's own `file_path` column.

### Position delete files (V2)

Parquet files with a `file_path` column whose **values are absolute URIs of
data files being deleted from**. Must rewrite the column. Only present in
V2 tables that use position deletes; V3 supersedes with deletion vectors.

### Deletion vector files (V3, Puffin)

Each blob's `properties["referenced-data-file"]` must equal the data file
URI. Spec requires it to match the manifest's `referenced_data_file`, so
when we change one we must change the other. See
[`puffin.md`](./puffin.md).

### Statistics & partition-statistics files (Puffin / Avro)

Their **path** is in `metadata.json`. Their **content** has no internal
paths unless they include a deletion-vector blob (rare for stats files).

### Things that look like they need rewriting but don't

- Parquet / ORC data file footers — Iceberg writers don't stamp a self-URI.
- Avro OCF header schema JSON — describes columns, not locations.
- `snapshot.summary` map — counters and stats, no paths in spec-defined
  keys. Custom keys are possible — the rewriter is conservative and
  rewrites any summary value that begins with the source prefix
  (strict prefix substitution; everything else passes through).

## Design decisions

### D1. Approach A: in-place overwrite at the same key

Every metadata file is rewritten at its **same key in the new bucket**, in
place. The alternative (write fresh files at new key prefixes and re-point
the metadata chain) was rejected because:

- The byte copy preserved keys, so the target objects already exist (we
  overwrite).
- Inter-file references stay consistent: a manifest entry's `manifest_path`
  equals the manifest's actual location after we rewrite both.
- Re-runs are idempotent: a second run with the same prefix mapping is a
  no-op for already-rewritten files.

The trade-off: we lose the audit trail of "old metadata.json untouched, new
one written next to it". Mitigation: the source bucket is preserved during
the migration window, so the originals stay intact in the source until the
operator finalizes.

### D2. Catalog swap: register-with-overwrite, falling back to Drop+Register

The preferred swap is a single atomic call:

1. `POST /v1/{prefix}/namespaces/{ns}/register?overwrite=true` with the
   new `metadata-location` and `"overwrite": true` in the body. The spec's
   `RegisterTableRequest` carries `overwrite` as a body field; Lakekeeper
   v0.12.4 reads only the body and answers 409 to the query parameter alone.

When the catalog doesn't honour that, fall back to two-step, which is
**not atomic**:

1. `DELETE /v1/{prefix}/namespaces/{ns}/tables/{table}?purgeRequested=false`
   — frees the identifier, **leaves files alone**.
2. `POST /v1/{prefix}/namespaces/{ns}/register` with the new
   `metadata-location`.

The Iceberg REST OpenAPI doesn't encode query-string capabilities in
`/v1/config`'s `endpoints` list, so the rest client (`internal/catalog/rest`)
auto-detects on the first swap: try `register?overwrite=true`; on 2xx
cache `swapMode=atomic`; on a 4xx whose body names `AlreadyExistsException`
cache `swapMode=drop+register` (a server that ignores the query parameter
treats the call as a duplicate registration); on a 400 that names
`overwrite` once the table's name, namespace and the new location with its
parents (the target prefix among them) are taken out of the message, fall
back for that swap only; on any other error, including any other 400 and
any 409 that does not name `AlreadyExistsException`, propagate with the
catalog untouched and without poisoning the cache (transient errors retry
detection on the next swap). A 409 `CommitFailedException` is a writer that
committed while the register was in flight: a drop then would throw that
commit away, and validation, which compares against bergrb's own location,
would pass. Left alone, the catalog keeps the commit and a rerun sees the
moved pointer. A 400 about the
new location must never reach the fallback: when the catalog already stands
on the new bucket it refuses the old location as well, so the drop could not
be rolled back. The pre-swap `LoadTable` drift check runs before
either path.

Neither path is conditional on the metadata bergrb read. `register` has
no precondition, and the commit endpoint (`POST .../tables/{table}`),
which has requirements, has none on the metadata location and no update
that sets it, so the drift check is a load-then-act: a commit that lands
between the reload and the register is replaced, and the catalog keeps no
trace of it. Its metadata file stays in storage next to the one it
replaced, so `cmd/bergrb` (`swapGuarded`) lists the source directory of
the old metadata location before the swap and after it. A metadata file
that appeared in between fails the table, naming the file, with the
catalog left at the new location: the file may be a commit the swap
replaced or the remains of a failed one, and only the operator can say
which. The check is recorded under `<target-prefix>_bergrb/concurrent-commits/`
before the swap, with the first listing, and removed only when the second
listing shows nothing new; a run that dies or cannot list in between leaves
it, and the next run finishes the check from the stored listing once the
record is ten minutes old (younger, it may belong to a run still swapping:
left alone, and counted as unresolved). A swap the catalog refused with the
pointer at another commit in the source directory (drift, a 409) overwrote
nothing and removes its record; any other failed swap is checked like a
successful one, since a register may be applied and its answer lost. Dry runs report records and change none. A record
naming files makes every run with that target prefix refuse until the
operator deletes it: a rerun would
otherwise find the table at the target, validate bergrb's own metadata and
exit 0, and the commit would go with the source bucket. A listing that fails before the swap stops it. Not covered: a
commit whose file was written before the first listing and that reached
the catalog after the reload, and one that writes its metadata to another
directory. `TestMigrate_E2E_CommitDuringTheSwapIsReported` commits through
Lakekeeper while bergrb's register is in flight.

Tested behaviour: Lakekeeper v0.12.4 takes the single-call path
(`TestMigrateOne_E2E_Lakekeeper` asserts no DELETE); Polaris 1.4.0 does
not honour `overwrite` and takes the fallback (`TestMigrateOne_E2E_Polaris`
pins that). Other catalogs are untested. The brief unavailability between drop and register
in the fallback path is bounded to one HTTP round-trip, and writers
should be paused for the entire migration window anyway (see
[§ Example operational pattern](#example-operational-pattern)). The
atomic path eliminates that window entirely.

**Process-death window on the fallback path.** If `bergrb` is killed
(SIGKILL, OOM, Pod evict) *between* the `DropTable` succeeding and the
`RegisterTable` issuing, the catalog is left with no entry for the
table. The data files are intact (`purgeRequested=false`) and the new
metadata.json is intact in object storage, but the catalog entry must
be re-registered manually — `bergrb` cannot resume because it no
longer has a `LoadTable` source of truth to compare against. A register
and a rollback that both fail (two 5xx while the catalog restarts, or
Polaris allowed-locations already trimmed to the new bucket) end the same
way. The atomic register-with-overwrite path **does not** have this
window; prefer catalogs that support `register?overwrite=true`.

The table is then in no listing, so a rerun's selection and its final
check cannot see it, and used to exit 0. Before each drop `bergrb`
therefore prints the table and both metadata locations to stdout and
writes them to `<target-prefix>_bergrb/dropped-tables/` (one object per
table), with the table's `table-uuid` from the pre-swap `LoadTable`. It
deletes the record once the table is registered again, at either
location. Every run, dry runs included, reads the records first:

- The recorded table loads under its name, told by its `table-uuid` (by
  the two recorded locations only if either side has no uuid; a commit
  after it was registered again moves the location): accounted for, and
  the record is removed — unless it is younger than ten minutes. A
  concurrent run may have written it a moment before its own drop, and
  removing it then would leave that drop unrecorded. A swap ends within
  three minutes, so an older record belongs to no running swap.
- A different table under the name (a writer's create-if-missing after
  the drop): the dropped table is still in no catalog. Reported, and the
  run fails.
- Nothing loads: reported, and the run fails, recent or not.

A failing check makes the run exit non-zero before it does anything
else, with the `register` call to put the table back on stdout. The same
check runs again after the last table. A record that cannot be written
means no drop. A dry run counts a target bucket that does not exist as
holding no records (the dry run before a move to a new bucket); a live run
fails, because a mistyped `--target-endpoint` answers the same and would
hide a dropped table. Records are only found under the
target prefix they were written to, so a rerun has to use the same
`--target-prefix` until none is left. The record lives in the target bucket because nothing else is
both writable by every run and outlives the pod: the Kubernetes Jobs
start a fresh pod per attempt, and a catalog-side marker would need
namespace-property grants the swap does not otherwise need. The Jobs do
not retry on their own (`backoffLimit: 0`): a failure on this path has to
be read before anything runs again.

### D3. Process bottom-up

Always rewrite a file **before** the file that references its byte length:
manifest → manifest list → metadata.json. Statistics and partition-stats
files have no length-references and can be rewritten in any order.

### D4. Strict prefix substitution, not byte replacement

`PrefixMapping.Apply(p)` only acts on strings that **start with** Source.
A naïve `strings.ReplaceAll` would corrupt user data — for example, a
column named `source_url` whose values literally contain the source bucket
string would be modified inside the Avro `lower_bounds`/`upper_bounds` byte
arrays. We restrict mutation to known path-bearing fields by name and apply
strict prefix substitution to those fields only.

### D5. Idempotent re-runs

Running `bergrebase` twice with the same `--source-prefix` and
`--target-prefix` is safe: the second pass finds paths that already begin
with `target-prefix` and leaves them alone. This is the recovery story for
"process died mid-table".

### D6. No caller-specific coupling

`bergrebase` has no caller-specific imports. It is a stateless
one-shot binary intended to be invoked from any orchestrator — a
Kubernetes `batch/v1` Job, a CI workflow, an ad-hoc shell session —
that has finished a bulk byte copy and now wants the catalog
re-pointed.

### D7. Language: Go

- `github.com/apache/iceberg-go/manifest` — Avro manifest read/write,
  V1+V2, partial V3.
- `github.com/apache/iceberg-go/catalog/rest` — REST catalog client with
  `LoadTable`, `DropTable(purge=false)`, `RegisterTable`.
- `github.com/aws/aws-sdk-go-v2/service/s3` — object storage R/W with
  endpoint override (R2, MinIO, B2 all work).
- A hand-rolled (~200 LOC) Puffin reader/writer for V3 deletion-vector
  files; see [`puffin.md`](./puffin.md).

Python (PyIceberg) was the only viable alternative; rejected for binary
size and ops fit. Java/Spark rejected for JVM weight.

## Algorithm

```
For each table in scope:
  1. catalog.LoadTable -> oldMetadataLocation, *table.Metadata
  2. Walk the metadata graph:
     a. For each snapshot:
          For each manifest_list entry:
            Read manifest. Detect unsupported features (V3 DVs); error
            or skip per --keep-going.
            For V2 position-delete entries: rewrite the Parquet body's
            file_path column, the entry's file_path-column bounds, and
            file_size_in_bytes.
            Mutate data_file.file_path and referenced_data_file.
            Write manifest at substitutePrefix(originalURI, src, dst).
            Capture newManifestLength.
            Update the manifest_list entry's manifest_path and manifest_length.
          Write the manifest_list at substitutePrefix(originalURI, src, dst).
     b. For statistics[] and partition-statistics[]: rewrite path in
        metadata.json. (File contents have no paths to rewrite for v1.)
  3. Mutate metadata.json:
       - location
       - snapshots[].manifest-list (already rewritten by step 2a)
       - metadata-log[].metadata-file
       - statistics[].statistics-path, partition-statistics[].statistics-path
       - properties[write.object-storage.path / write.data.path /
         write.metadata.path / write.folder-storage.path]
  4. Write the new metadata.json bytes at substitutePrefix(oldMetaLoc).
  5. Catalog swap (D2):
       a. RegisterTable(newMetadataLocation, overwrite=true); done if honoured.
       b. Otherwise catalog.DropTable(purgeRequested=false)
          then catalog.RegisterTable(newMetadataLocation) — not atomic.
       c. On register error: best-effort RegisterTable(oldMetadataLocation).
  6. Validate (unless --no-validate):
       a. LoadTable; assert current-snapshot-id matches expected.
       b. Assert no path field of the new metadata.json, and no manifest or
          file URI of the current snapshot, still starts with the source prefix.
       c. HEAD every live data and delete file of the current snapshot;
          its size must equal the manifest's file_size_in_bytes.
       d. Read every live position-delete file; no file_path row may still
          start with the source prefix.
       e. (Not implemented) DuckDB SELECT count(*).
  After the last table (not in a dry run):
       a. List the selected tables again, every page. Each must load from the
          target prefix, and each table moved must still be listed.
```

## Example operational pattern

`bergrebase` is a stateless one-shot — it doesn't take catalog locks,
schedule the byte copy, or pause writers. The orchestrator wrapping it
owns those concerns. A typical sequence:

1. **Pause writers** to the table. Iceberg uses optimistic concurrency
   on `metadata.json` swaps, so a writer that commits during the rebase
   creates a snapshot pointing at the source bucket and is missed by
   the rewriter. How writers are paused is caller-specific: scale a
   data-loader Deployment to zero, flip a feature flag, take an
   application-level lock — whichever fits.
2. **Bulk byte copy** from source to target bucket. Any tool works
   (`rclone sync`, `aws s3 sync`, `mc mirror`, `s5cmd`); bergrebase
   only requires that the data and metadata bytes exist at the same
   keys under the new prefix.
3. **Run `bergrb`** with `--source-prefix` / `--target-prefix` and
   credentials for both sides. The engine walks the metadata graph
   bottom-up, rewrites paths, and swaps the catalog pointer (D2).
4. **Validate** (`bergrb` does a `LoadTable`, a source-prefix check and a HEAD
   of every live file by
   default; the orchestrator can layer its own `SELECT count(*)` /
   checksum check on top).
5. **Resume writers** against the new bucket.

This pattern works equally well from a Kubernetes Job, a CI pipeline,
or a one-off shell session.

## Edge cases & gotchas

1. **Multiple snapshots / time travel**. Default: rewrite every snapshot's
   manifest list and manifests. The `metadata-log[]` URIs in the current
   `metadata.json` are rewritten as strings; the older `metadata.json`
   files they name are not rewritten and still name the source. Flag
   `--current-snapshot-only` rewrites only the current snapshot's files
   for speed: older snapshots, and any branch or tag that points at one,
   still read manifest lists that name the source bucket.
2. **`metadata-log` chain pointing at GC'd files**. We don't fail if a
   referenced previous metadata.json no longer exists; we rewrite the URI
   string and trust that engines tolerate missing historical files
   (Spark/Trino do).
3. **Concurrent writers**. Iceberg uses optimistic concurrency on
   `metadata.json` swaps. A writer committing during the rebase would
   create a snapshot pointing at the OLD bucket, missed by us.
   **Mitigation**: writers paused; the orchestrator is the single source
   of writes during a migration; finalize is a positive confirmation.
4. **Avro byte length must update**. Rewriting strings inside an OCF block
   changes block size; the manifest list's `manifest_length` must reflect
   the new on-disk size or implementations will reject the read.
5. **Bound bytes**. Per D4 — never rewrite bytes inside
   `lower_bounds`/`upper_bounds`.
6. **Future-write hints in `properties`**. If we forget to rewrite
   `write.object-storage.path` etc., new writes after migration go to the
   old bucket. Easy to miss; explicit list above.
7. **Partial failure**. Deterministic-key idempotency makes re-running
   safe: a second run with the same prefix mapping is a no-op for
   already-rewritten files and a redo for the rest.
8. **Position-delete files (V2)** — rewritten since v1.0: the Parquet
   body's `file_path` column, the manifest entry's file_path-column
   bounds, and `file_size_in_bytes` are all rebased together.
   **Deletion vectors (V3, Puffin)** remain refused with a clear error;
   tracked in [`roadmap.md`](./roadmap.md) and [`puffin.md`](./puffin.md).
