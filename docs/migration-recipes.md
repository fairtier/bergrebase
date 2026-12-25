# Migration recipes

Operational recipes for the five scenarios `bergrebase` users hit in
practice. Pick by what you're trying to do:

| You want to...                                               | Recipe                                                  | bergrebase needed? |
|--------------------------------------------------------------|---------------------------------------------------------|--------------------|
| Move a table's bytes to a new bucket, same catalog instance  | [§1](#1-same-catalog-new-bucket)                        | yes                |
| Switch catalogs (Lakekeeper ↔ Polaris) with data staying put | [§2](#2-catalog-swap-same-bucket--no-bergrebase-needed) | **no**             |
| Switch catalogs *and* move bytes                             | [§3](#3-catalog-swap--new-bucket)                       | yes                |
| Make a separate copy of a catalog (DR, staging, rehearsal)   | [§4](#4-disaster-recovery--staging-clone)               | yes                |
| Move a whole Lakekeeper warehouse to another storage provider | [§5](#5-new-storage-provider)                          | yes                |

These are runbooks. For *why* the steps work see
[`design.md`](./design.md); for the engine's known limits see
[`roadmap.md`](./roadmap.md).

## Common preconditions

All five recipes assume:

- **Writers are paused** for the migration window. `bergrebase` doesn't
  take catalog locks; a writer committing during a rebase creates a
  snapshot pointing at the old bucket which the rewriter never sees.
- **Both buckets are reachable** from the host running `bergrb`, with
  S3 credentials exported as `SOURCE_AWS_ACCESS_KEY_ID` /
  `SOURCE_AWS_SECRET_ACCESS_KEY` and `TARGET_AWS_*`. `bergrebase` talks
  to S3 directly — it does not use catalog-vended credentials. The source
  credentials must be allowed to list the source bucket: `bergrb` lists
  each table's metadata directory around the swap to notice a commit the
  swap may have replaced, and refuses to swap without it.
- **Tables are V1, V2 (any delete shape), or V3 without deletion
  vectors.** V3 DV tables are refused with `ErrUnsupportedFeature`
  until the Puffin rewrite lands ([`puffin.md`](./puffin.md)). DuckDB
  writes deletes on a V3 table as deletion vectors, so such a table is
  refused. Inventory tables before you start: `--dry-run` applies the same
  refusals as a live run, but it writes nothing, so storage failures and
  anything only the catalog can reject appear only live. `--keep-going` only
  demotes per-table failures to logs.
- **Verify the result yourself.** `bergrb`'s built-in validation checks
  the catalog pointer, the snapshot ID, that every live data and delete file
  of the current snapshot exists on the target at its declared size, that
  no position-delete row and no metadata URI still names the source prefix —
  also when a re-run finds the table already migrated. It does not read
  data-file contents or older snapshots' files, so it is not proof of a
  complete copy. A re-copy of only the data directory after the rebase
  restores the original delete files and fails it; recover as for any
  re-copy below.
  Compare row counts and checksums before and after, before you delete the
  source bucket.

## If validation fails after the swap

Validation runs after the catalog swap, so on a validation failure the table
**already points at the target**, and `bergrb` does not undo that. The usual
cause is an incomplete byte copy, and readers of that table will now fail. Do
not delete the source. A re-run keeps exiting non-zero while the check fails
(unless you pass `--no-validate`). Then either:

- **Finish the copy and run `bergrb` again.** Copy **only the missing objects**
  (`rclone copy --ignore-existing`). A plain re-copy overwrites the rewritten
  metadata at the target with the originals, and those name the source;
  validation then fails on the source-prefix URIs. A re-run alone does not
  repair that (the catalog already points at the target, so `bergrb` only
  validates): swap back to the source as below, then run `bergrb` again,
  which rewrites the metadata at the target. With the missing objects in
  place the same command exits 0.
- **Swap back to the source**, using the `old` metadata location from the run's
  `metadata rewritten` log line, or the current location with the prefixes
  exchanged:

  ```http
  POST /v1/{prefix}/namespaces/{ns}/register?overwrite=true
  Content-Type: application/json

  {"name": "{table-name}", "metadata-location": "s3://old-bucket/.../00002-….metadata.json", "overwrite": true}
  ```

  Lakekeeper v0.12.4 needs `overwrite` in the body as shown and answers 409 to
  the query parameter alone; other catalogs may differ. On Lakekeeper that location has to be inside the warehouse's bucket, so after
  a Postgres bucket edit, revert the edit first. Writers must still be paused:
  a commit made on the target is lost by swapping back.

`TestRealWriters_IncompleteCopy` runs both, within one bucket.
- **Know which swap your catalog gets.** Lakekeeper v0.12.4 honours
  register-with-overwrite, so the swap is one atomic call. Polaris 1.4.0 does
  not: `bergrb` falls back to `DropTable(purge=false)` + `RegisterTable`, which
  is **not atomic** and has a process-death window in which the table is
  unregistered — see [`design.md` D2](./design.md). `bergrb` logs a warning
  when it takes the fallback. Other catalogs are untested.
- **On the fallback, read a failure before running again.** A register and
  rollback that both fail, or a `bergrb` killed between the drop and the
  register, leave a table in no catalog listing. `bergrb` prints each table to
  stdout before dropping it and records it under
  `<target-prefix>_bergrb/dropped-tables/` in the target bucket, so its target
  credentials need to list and delete there too. While a recorded table does
  not load, or a different table has taken its name, every run exits non-zero
  first thing and prints how to register it again. Rerun with the same
  `--target-prefix` until no record is left: records are kept under it, and a
  run with another target prefix does not see them.

## 1. Same catalog, new bucket

The canonical use case: the catalog instance stays put, only the
storage location changes. This is what `bergrebase` was designed for.

### Procedure

1. Pause writers.
2. `rclone copy s3-source:bucket s3-target:bucket` (or equivalent).
   Keys must be preserved 1:1 — `bergrebase` rewrites under a strict
   prefix substitution and does not handle key remapping.
3. **Update the catalog's storage configuration** to point at the new
   bucket (variant-specific, see below). **Do this before step 4.**
   `bergrebase` reads and writes S3 with its own credentials, but its
   last step registers the table at the new location, and the catalog
   checks that location against its storage configuration. Lakekeeper
   answers 400 if it is outside the warehouse's bucket; `bergrb` then
   rolls back and exits non-zero, and the table stays on the old bucket.
4. Run `bergrb` with the prefix mapping.
5. Validate (default; skip with `--no-validate`).
6. Resume writers; decommission the source bucket once you're satisfied.

```bash
bergrb \
    --catalog-uri https://catalog.example.com/catalog \
    --catalog-warehouse my-warehouse \
    --catalog-token-from-env CATALOG_TOKEN \
    --source-prefix s3://old-bucket/iceberg/ \
    --target-prefix s3://new-bucket/iceberg/ \
    --target-endpoint https://<account>.r2.cloudflarestorage.com \
    --target-region auto \
    --all-tables
```

Re-running with the same flags is a no-op for tables already rebased
(idempotent on the prefix check). After a failure, read it before running
again. On the single-call swap a killed or failed run leaves every table
registered, and running it again is the recovery. On the drop+register
fallback it may have left a table dropped and not registered: the next run
then exits non-zero, names the table and prints how to register it again.
Register it, then run again.

After the last table `bergrb` lists the selected tables again and exits non-zero
if one is missing or not at the target. It can only check what the catalog shows
its identity. Views are not moved: it warns with their names.

### Lakekeeper variant

Lakekeeper stores a **storage profile** per warehouse: bucket,
endpoint, region, path-style flag, plus a reference to a
**storage-credential** resource.

**The bucket has to be changed in Postgres.** Lakekeeper's management
API refuses it (``400 Field `bucket` cannot be updated``, checked
against v0.12.4), and a warehouse has exactly one bucket, so there is
no state in which it covers both. With writers paused and the bytes
copied, edit the warehouse row, then run `bergrb`:

```sql
UPDATE warehouse
   SET storage_profile = jsonb_set(storage_profile, '{bucket}', '"new-bucket"')
 WHERE warehouse_name = 'my-warehouse';
```

`TestRealWriters_BucketMove` runs exactly this sequence. Namespaces
store a location of their own, which this does not touch, and creating a table
in a namespace that names the old bucket fails. Run the `UPDATE namespace`
statement from [§5](#5-new-storage-provider) as well.

**The whole warehouse moves at once:** after the edit Lakekeeper will not accept
new locations in the old bucket, so run `bergrb` with
`--all-namespaces` and do not reopen writers until every table is
across. Keep the same `key-prefix` on both sides: it is immutable too.

If the endpoint or credentials also change, follow
[§5](#5-new-storage-provider). They have to change **before** `bergrb` runs,
because Lakekeeper opens the rewritten metadata file itself when the table is
registered.

### Polaris variant

Polaris stores a **storage configuration** on each catalog
(`storage-config-info`): type (`S3` / `GCS` / `AZURE`), role ARN,
external ID, `allowed-locations`, region. For S3, credentials are
*vended* via STS `AssumeRole` against the configured role.

Two changes before `bergrb` runs:

1. **`allowed-locations`** must include the new bucket prefix.
   During cutover, include both old and new locations; trim the old
   entry after validation. Update via Polaris's management API
   (`/api/management/v1/catalogs/{catalogName}` — consult your
   Polaris version's spec for exact shape).
2. **IAM role policy** must permit the role to `GetObject` /
   `PutObject` / `ListBucket` on the new bucket. The trust policy
   (which principals can assume the role) does not change.

For non-AWS S3-compatibles (R2, MinIO, B2, etc.) Polaris uses static
credentials in the storage config rather than `AssumeRole`; replace
those with credentials valid for the new bucket.

The `bergrb` invocation is identical to the Lakekeeper case.

## 2. Catalog swap, same bucket — no bergrebase needed

**Stop.** If you're switching from Lakekeeper to Polaris (or
vice-versa) and your data files aren't moving, `bergrebase` is the
wrong tool. There are no URIs to rewrite — every `metadata.json` in
the existing bucket already references the existing bucket
correctly. Iceberg's REST `register` endpoint is exactly the
operation you need.

### Why bergrebase isn't the answer here

`bergrebase`'s job is rewriting absolute URIs inside metadata files.
When the bucket doesn't change, every URI is already correct.
Running `bergrebase` would attempt to rewrite paths from
`s3://bucket/...` to the same `s3://bucket/...` — the prefix-match
guard short-circuits this as a no-op, but you've still spent the
operational complexity for nothing. Use the catalog's REST API
directly.

### Procedure

1. **Pause writes** on the source catalog.
2. **Stand up the target catalog**, configured with a storage
   profile (Lakekeeper) / storage-config (Polaris) pointing at the
   *existing* bucket and using the same credentials/IAM role the
   source catalog uses.
3. **Recreate scaffolding manually**: namespaces, principals, roles,
   grants. **Lakekeeper's auth model and Polaris's
   catalog-roles + principal-roles + grants do not translate
   automatically.** Plan for this as a real engineering task, not a
   script. There is no tool that does it.
4. **For each table, fetch its current `metadata-location`** from
   the source catalog (`GET /v1/{prefix}/namespaces/{ns}/tables/{name}`)
   and register it in the target:

   ```http
   POST /v1/{prefix}/namespaces/{ns}/register
   Content-Type: application/json

   {
     "name": "{table-name}",
     "metadata-location": "s3://existing-bucket/.../v123.metadata.json"
   }
   ```
5. **Cut clients over** to the target catalog endpoint.
6. **Decommission the source catalog** once clients are stable.

### What's preserved vs. lost

Preserved (lives in `metadata.json`, untouched by this procedure):
Iceberg `table-uuid`, schema/partition-spec/sort-order history, all
snapshots, snapshot summaries, statistics paths, time-travel history.

Lost or re-mapped: catalog-internal table UUIDs (each catalog
assigns its own), audit trail, ACL/grant mappings, and any
catalog-implementation-specific state (Lakekeeper soft-delete,
Polaris realm metadata, Nessie branches).

### A scripted version

A short loop with `iceberg-go`'s catalog client, PyIceberg, or
`curl` is enough: list namespaces, list tables per namespace, fetch
each `metadata-location`, POST to register. There's no
`bergrebase`-shaped tool here because the operation is small enough
that codifying it isn't worth a binary.

## 3. Catalog swap + new bucket

The combined case: switching catalogs *and* moving data. Two recipes
layered. The non-obvious step is the ordering — register tables in
the target catalog at their **old-bucket** pointers first, then let
`bergrebase` rewrite them.

### Procedure

1. Pause writes.
2. `rclone` source bucket → target bucket.
3. **Stand up target catalog.** On Polaris, `allowed-locations` covers
   both buckets during cutover; trim afterwards. On Lakekeeper a
   warehouse has one bucket, and registering a location outside it is
   refused, so create the warehouse on the **old** bucket for now and
   see step 5.
4. **Recreate namespaces** in the target catalog. If the migration
   is operator-led (e.g. a SaaS provider doing a hand-off), grants /
   principals / roles in the target catalog are typically the
   *customer's* responsibility, scoped before or after the migration
   window — the operator running `bergrebase` does not need to
   populate the customer's auth model. If a single party owns both
   catalogs, recreate grants here too; same caveat as §2 applies
   (Lakekeeper ↔ Polaris ACLs don't translate automatically).
5. **For each source table, register it in the target catalog at
   its old-bucket `metadata-location`**. Yes, intentionally — the
   metadata.json contents under the new bucket still reference the
   old bucket too, and `bergrebase` will fix both in step 6.
   On Lakekeeper, once every table is registered, edit the warehouse
   row to name the new bucket as in
   [§1](#lakekeeper-variant), and switch its endpoint and credentials too if
   they differ ([§5](#5-new-storage-provider)). This ordering is verified on a single
   catalog by `TestRealWriters_BucketMove`; a second catalog instance
   has not been exercised.
6. Run `bergrb` against the **target** catalog with
   `--source-prefix s3://old-bucket/...`
   `--target-prefix s3://new-bucket/...`. It loads each table from
   the target catalog (sees the old-bucket pointer), reads metadata
   from the source bucket, rewrites it into the target bucket, and
   swaps the catalog pointer.
7. Validate. Trim cutover-only entries from `allowed-locations`.
   Cut clients over.

### Why register old pointers first

`bergrebase` discovers work via the catalog (`ListTables` →
`LoadTable`). Registering at the new-bucket pointer would require
the new-bucket `metadata.json` to already be self-consistent, which
it isn't after a plain `rclone` — its internal URIs still reference
the old bucket. Registering at the old-bucket pointer lets
`bergrebase` do its normal job: read old, rewrite, swap.

### Permissions required on the target catalog

`bergrebase` does **not** need server-level admin on the target
catalog. The operator running steps 5–6 needs only **table-scoped
CRUD on the namespaces being migrated**:

| Step                                            | Catalog operation                                                        | Permission                           |
|-------------------------------------------------|--------------------------------------------------------------------------|--------------------------------------|
| §3 step 5 (pre-`bergrb` register)               | `POST .../namespaces/{ns}/register` at old-bucket pointer                | create-table on namespace            |
| `bergrb` `ListTables`                           | `GET .../namespaces/{ns}/tables`                                         | list-tables on namespace             |
| `bergrb` `LoadTable`                            | `GET .../tables/{name}`                                                  | read-table                           |
| `bergrb` `SwapMetadataLocation` (single call)   | `POST .../register?overwrite=true`                                       | create-table-with-overwrite          |
| `bergrb` `SwapMetadataLocation` (fallback path) | `DELETE .../tables/{name}?purgeRequested=false` then `POST .../register` | drop-table (no purge) + create-table |

Four permission verbs total: `list-tables`, `read-table`,
`create-table`, `drop-table-without-purge`. Bounded by namespace and
bounded by time.

What's *not* needed:

- Server-level or catalog-level admin
- Manage-roles / manage-principals / manage-grants on the target
- Access to namespaces or catalogs outside the migration scope
- Anything outside the migration window — credentials should be
  short-lived

#### Lakekeeper

A role with table-CRUD permissions bound to the target namespaces,
granted to a service principal whose credentials the operator
holds. Customer creates the role, scopes it, hands over credentials,
revokes after the migration completes. No `server_admin`
involvement.

#### Polaris

A `CATALOG_ROLE` with `TABLE_CREATE`, `TABLE_READ_PROPERTIES`,
`TABLE_LIST`, `TABLE_DROP` predicates, scoped to the catalog (or to
specific namespaces — Polaris supports namespace granularity).
Granted to a `PRINCIPAL_ROLE` assigned to a `PRINCIPAL` whose client
credentials the operator holds. No `service_admin` or
catalog-manage-access grants.

In both cases the grant is **bounded by namespace and bounded by
time**: a precisely-scoped migration role created for the window,
revoked after. This matters for SaaS hand-offs where the operator
and the customer are different organizations — the customer should
not be asked for, and the operator should not request, broader
access than these four verbs.

### Cleanup

Decommission the source bucket and source catalog after validation.
Order doesn't matter as long as clients have already moved.

## 4. Disaster-recovery / staging clone

Variant of §1 where the goal is a *separate* catalog instance — for
DR readiness, staging refreshes, or migration rehearsal — not a
single one-way move.

### Procedure (Lakekeeper)

1. Pause writers (or accept staleness equal to the time between
   step 1 and step 5).
2. `pg_dump` the source Lakekeeper Postgres → restore into the
   target Postgres.
3. `rclone` source bucket → target bucket.
4. **Update the warehouse storage profile** in the target Lakekeeper
   to point at the new bucket, new endpoint, and new credentials.
   The dump carried the storage profile *as it was on the source* —
   it points at the source bucket and source credentials and must be
   rewritten before the target instance is usable. The bucket can only
   be changed in Postgres. All of it has to be done before step 5, in the
   order of [§5](#5-new-storage-provider), steps 5 and 6.
5. Run `bergrb` against the target Lakekeeper with the prefix
   mapping.
6. Validate.

### Procedure (Polaris)

Same shape with the variants from §1 Polaris: update the catalog's
`storage-config-info` (role ARN, `allowed-locations`) on the target
side, then run `bergrebase`.

If the source Polaris uses in-memory persistence there is no
metastore to dump — recreate scaffolding by hand and use the §3
recipe instead.

### Honest limits

- **This is a snapshot, not continuous replication.** Drift begins
  the moment step 5 finishes. For ongoing DR, repeat the procedure
  on a schedule and accept the RPO of your interval. There is no
  incremental mode.
- **Each run rewrites every metadata file referenced by current
  refs.** Idempotent for unchanged files (re-uploads bytes equal to
  what's already there), but not free for large tables with many
  snapshots. `--current-snapshot-only` reduces work at the cost of
  losing time-travel on the clone: older snapshots, the branches and tags
  that point at them, and the old `metadata.json` files in `metadata-log`
  still read from the source bucket.
- **Schema-version skew.** A `pg_dump` from `vX.Y` restored into
  `vX.Z` may need a schema migration on first start. Match versions
  or rehearse the upgrade.
- **Auth backend cloning is separate.** OpenFGA tuples (Lakekeeper)
  or external IdP role mappings live outside Postgres — replicate
  separately if relevant to your access model.
- **Secret references aren't credentials.** A `storage-credential`
  row pointing at a Vault path or K8s Secret name is carried by the
  dump as a *reference*, not a value. The referenced secret must
  exist on the target side or the catalog can't vend credentials.

### When *not* to use this

If you only need a read-only mirror with the same data lifecycle as
production, a simpler answer is: a second catalog instance pointed
at the *same* S3 bucket. No `rclone`, no `bergrebase`, no drift —
but no isolation either, since a write on the source is immediately
visible on the mirror because they share storage. Use this only when
"isolation" isn't a requirement.

## 5. New storage provider

Moves a whole Lakekeeper warehouse to another provider: new bucket, new endpoint
and new credentials at once. Use it to take a warehouse to storage you own.

`TestRealWriters_NewProvider` runs this procedure against Lakekeeper v0.12.4
with two separate S3-compatible servers, stops the old one, and then reads and
writes every table. It has not been run against a commercial provider; rehearse
on a copy first ([§4](#4-disaster-recovery--staging-clone)).

**The new bucket needs a new name**, even if the new provider would let you
reuse the old one. With the same name every URI looks right, so nothing can
tell a moved file from one that was left behind: a writer that still holds the
old provider's address commits successfully, its files land at the old provider,
and the rows are gone when that is. With a new name `bergrb` finds such a commit
([late writes](#late-writes)). `TestRealWriters_NewProviderSameBucketName` shows
the loss.

### Procedure

1. **Dry run**, with the command of step 7 plus `--dry-run --keep-going`. It
   must exit 0. It names every table `bergrb` refuses, which you convert after
   step 2 ([below](#tables-bergrb-refuses)), and every view, which `bergrb` does
   not move: keep their SQL to create them again.

2. **Stop every writer**, not only new jobs. A process that has a table open
   must exit: see [late writes](#late-writes). Leave them stopped until step 10.
   Now convert the tables that step 1 refused, and repeat the dry run until it
   exits 0.

3. **Dump Lakekeeper's database.** This is the way back.

   ```bash
   pg_dump --clean --if-exists "$LAKEKEEPER_DB" > lakekeeper-before.sql
   ```

   Keep Lakekeeper's `PG_ENCRYPTION_KEY` too: the dump holds the old storage
   credentials encrypted with it.

4. **Copy the whole bucket**, keys unchanged, including anything that is not a
   table, and compare.

   ```bash
   rclone copy old:old-bucket new:new-bucket
   rclone check old:old-bucket new:new-bucket
   ```

5. **Change the bucket in Postgres**, with Lakekeeper stopped. Start it again
   afterwards. The management API refuses both of these changes.

   ```sql
   BEGIN;
   UPDATE warehouse
      SET storage_profile = jsonb_set(storage_profile, '{bucket}', '"new-bucket"')
    WHERE warehouse_name = 'my-warehouse';

   UPDATE namespace
      SET namespace_properties = jsonb_set(namespace_properties, '{location}',
            to_jsonb('s3://new-bucket/' || substr(namespace_properties->>'location',
                                                  length('s3://old-bucket/') + 1)))
    WHERE starts_with(namespace_properties->>'location', 's3://old-bucket/')
      AND warehouse_id = (SELECT warehouse_id FROM warehouse
                           WHERE warehouse_name = 'my-warehouse');
   COMMIT;
   ```

   Warehouse names are unique only within a project. With more than one project,
   select by `warehouse_id`.

6. **Change the endpoint and credentials through the management API.** Send the
   complete profile: take the current one from `GET
   /management/v1/warehouse/{id}` and change only what differs.
   `key-prefix` has to stay.

   ```http
   POST /management/v1/warehouse/{id}/storage
   Content-Type: application/json

   {
     "storage-profile": {
       "type": "s3", "bucket": "new-bucket", "region": "auto",
       "endpoint": "https://s3.new-provider.example",
       "flavor": "s3-compat", "path-style-access": true, "sts-enabled": true
     },
     "storage-credential": {
       "type": "s3", "credential-type": "access-key",
       "aws-access-key-id": "...", "aws-secret-access-key": "..."
     }
   }
   ```

   Lakekeeper tests the new storage before it accepts. With `sts-enabled` the
   new provider has to support `AssumeRole`.

7. **Run `bergrb`** over the whole warehouse, with the old and new keys in
   `SOURCE_AWS_*` and `TARGET_AWS_*`:

   ```bash
   bergrb \
       --catalog-uri https://catalog.example.com/catalog \
       --catalog-warehouse my-warehouse \
       --catalog-token-from-env CATALOG_TOKEN \
       --source-prefix s3://old-bucket/ --target-prefix s3://new-bucket/ \
       --source-endpoint https://s3.old-provider.example --source-region auto \
       --target-endpoint https://s3.new-provider.example --target-region auto \
       --all-namespaces --keep-going
   ```

   Add `--source-path-style` / `--target-path-style` if the provider needs it.
   `bergrb` moves the tables the catalog lists for its identity, so use one that
   sees all of them. At the end it lists the tables again, and it exits non-zero
   if one is not at the target. It does not move Iceberg views; it warns with
   their names, or says that the catalog would not list them.

8. **Run the same command again.** It must exit 0 and say that every table is
   already migrated. Then look for what is left in the catalog:

   ```bash
   pg_dump "$LAKEKEEPER_DB" | grep -F 's3://old-bucket/'
   ```

   It must print nothing. What it can print is a table the catalog hides from
   `bergrb`'s identity, which `bergrb` cannot know about, a view, or a dropped
   table that Lakekeeper still keeps for undelete.

9. **Take the old storage away without deleting it**: disable its credentials in
   a way you can undo, because going back needs them.
   Compare row counts per table, read an older snapshot, and write to a test
   table. Change the storage address and keys in everything that does not get
   them from Lakekeeper.

10. **Resume writers.** Delete the old bucket when you no longer want a way back.

### Going back

Until step 10 going back is easy, because `bergrb` only reads the old bucket:
stop Lakekeeper, restore the dump, start it. Bucket, endpoint, credentials and
every table are as they were. `TestRealWriters_NewProviderUnsupportedTable`
does this after a finished move. **The first write at the new provider is the
last easy point**: restoring the dump after it loses that write.

To try again after going back, copy with `rclone copy --ignore-existing` and
continue at step 5.

### When something fails

| What happened | What to do |
|---|---|
| `bergrb` was killed | Run it again with the same arguments. Lakekeeper takes the single-call swap, so no table is left dropped. On a catalog that takes the drop+register fallback, the rerun exits non-zero if the kill left a table dropped and not registered: register it as printed, then run again. |
| `bergrb` ran before step 6 | Every table fails with a 400 and stays where it was. Do step 6 and run it again. |
| Validation says a file is missing | The copy is incomplete. `rclone copy --ignore-existing`, then run `bergrb` again. Never repeat a plain `rclone copy` once `bergrb` has run: it puts the old metadata back. |
| Validation says something still points at the source prefix | A late write, or a plain re-copy. Go back, then start again at step 5. |
| "a writer wrote table metadata during the swap" | A writer committed while `bergrb` swapped the table, and the swap may have replaced the commit. The table is at the target; the named file is in the source bucket. If it is a commit, register the table at it (with overwrite, or drop without purge and register), then delete the record `bergrb` names under `<target-prefix>_bergrb/concurrent-commits/` and run again with writers paused. If it is not (the remains of a failed commit), just delete the record. Until the record is gone every run with the same `--target-prefix` exits non-zero. A run killed or interrupted after a swap leaves a record too; the next run finishes that check by itself. |

#### Late writes

| A writer commits... | Result |
|---|---|
| after the copy, before step 5 | Succeeds in the old bucket. `bergrb` reports the missing files; copy them and run it again. Going back loses that write, because the dump is older. |
| after step 6, to a table `bergrb` has not moved | Refused by Lakekeeper. Nothing is lost. |
| after `bergrb` moved the table, having opened it before step 5 | **Accepted, and the table now points at the old bucket.** It reads normally until the old storage is gone. Step 8 finds it. Go back and start again at step 5; that write is lost. |

#### Tables `bergrb` refuses

Today these are V3 tables with deletion vectors. Moving without them leaves them
registered in a bucket the warehouse no longer uses, so convert them, **after
step 2 and before step 3**. While a writer is running, rows it commits between
the copy and the drop are lost.

1. `CREATE TABLE copy AS SELECT * FROM original` creates a V2 table in DuckDB. It
   has the rows and columns only: the snapshot history, partitioning, sort order
   and table properties are not carried over.
2. Compare the row counts of the two tables.
3. Drop the original, and repeat the dry run.

Whatever uses the table has to be given the new name.
