# Running bergrebase as a Kubernetes Job

`bergrebase` is a one-shot binary, run once per migration. The only state it
keeps is a record per table it is about to drop and one per catalog swap until
its check is clean, both in the target bucket (see
[Failures and retries](#failures-and-retries) and [Credentials](#credentials)). The
natural fit is a `batch/v1` Job kicked off by any orchestrator
(controller, GitOps reconciler, ad-hoc operator script) after a bulk
byte-copy Job (e.g. `rclone sync`, `aws s3 sync`, `mc mirror`) has
completed successfully.

## Two ways to apply

- **[`job.example.yaml`](./job.example.yaml)** — single self-contained
  Job manifest with placeholder values. Copy, edit the `CHANGE-ME`
  lines, create the `bergrebase-creds` Secret, then `kubectl apply -f`.

- **[`base/`](./base/)** — Kustomize base. Overlays supply a
  `bergrebase-config` ConfigMap (non-secret values) and a
  `bergrebase-creds` Secret. The header comment in
  [`base/kustomization.yaml`](./base/kustomization.yaml) shows a worked
  overlay.

Both pin the image to the latest release: the `image:` line in
`job.example.yaml` and `base/job.yaml`, and the two `newTag` lines in
`base/kustomization.yaml`. A pin can only move after its release is
published, so after pushing a `v*` tag, open the PR that moves all four;
CI's `k8s pins` job is red on every PR and master push until it lands.

Resource names (`bergrebase-creds`, `bergrebase-rewrite`,
`bergrebase-config`) are placeholders — rename to fit your conventions.

## Status reporting

An orchestrator can read Job status via the Kubernetes API
(`batch/v1/Job.status`) and map it to whatever user-visible state it
exposes:

- Job `Active > 0` → rewrite in progress.
- Job `Succeeded > 0` → rewrite complete.
- Job `Failed > 0` (with `Failed` condition `True`) → rewrite failed.

`bergrb` exits non-zero on any per-table failure, and when its final check finds
a table that is not at the target. `--keep-going` only makes it try the remaining
tables first. The structured JSON logs on stderr name the tables.

## Failures and retries

Both manifests set `backoffLimit: 0` and `restartPolicy: Never`: a failed run
is not retried. Read its log, fix the cause, and start a new Job.

On a catalog that does not honour register-with-overwrite (Polaris 1.4.0
among them) `bergrb` swaps a table by dropping it and registering it again,
and rolls back to the old location if the register fails. If the rollback
fails too, or the pod is killed (OOM, eviction) between the drop and the
register, the table is in no catalog listing. A run that started again on its
own used to find nothing wrong and report `Succeeded`.

Before every such drop `bergrb` prints the table and both metadata locations
to stdout and writes them to `<target-prefix>_bergrb/dropped-tables/` in the
target bucket, where a new pod finds them. It removes the record once the
table is registered again. A run that finds a record for a table the catalog
cannot load exits non-zero before doing anything else and prints how to
register the table again. It does the same if a different table (another
`table-uuid`) has taken the name meanwhile. Once the original table is
registered again, at either location, the next run removes the record and
carries on; a record younger than ten minutes is left in place, in case
another run is about to drop that table. Rerun with the same target prefix
until no record is left: records are kept under it.

## Credentials

Besides the catalog token, the `bergrebase-creds` Secret carries two pairs of
S3 keys, and each needs more than reading:

- **Source: read and list.** Around each catalog swap `bergrb` lists the
  table's metadata directory in the source bucket, to notice a writer that
  committed during the swap (see "Concurrent writers must be paused" in the
  [README](../README.md#concurrent-writers-must-be-paused)). Without list
  rights on the source bucket (`s3:ListBucket` on AWS) the listing fails and
  `bergrb` does not swap: the table fails with its catalog entry unchanged
  (its rewritten metadata stays in the target bucket) and the run stops, or
  with `--keep-going` every table fails. Keys that worked with 1.3.0 may
  lack this; 1.4.0 is the first release that lists the source.
- **Target: read, write, list and delete.** `bergrb` keeps its records under
  `<target-prefix>_bergrb/` (`dropped-tables/`, above, and
  `concurrent-commits/`, for the swap check), lists them at the start of every
  run and deletes them once resolved. A concurrent-commit record that names
  a file stays until you delete it.
