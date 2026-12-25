package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/fairtier/bergrebase/internal/catalog"
	"github.com/fairtier/bergrebase/internal/rewrite"
	"github.com/fairtier/bergrebase/internal/storage"
)

// errConcurrentCommit is returned when a writer wrote table metadata while the
// catalog pointer was being swapped: the swap may have overwritten its commit.
var errConcurrentCommit = errors.New("a writer wrote table metadata during the swap")

// lister lists the objects under a prefix, as storage.Client does.
type lister interface {
	ListObjects(ctx context.Context, prefix string) ([]string, error)
}

// swapGuarded swaps id from oldLocation to newLocation and reports a commit
// the swap may have overwritten.
//
// The catalog swap cannot be made conditional on what bergrb read. The REST
// register call has no precondition (`overwrite` replaces whatever is there),
// and the commit endpoint, which has preconditions, cannot set the metadata
// location. SwapMetadataLocation reloads the table and refuses when the
// pointer has moved since LoadTable (rest.ErrCatalogDrift), but a commit that
// lands between that reload and the register is overwritten without a trace
// in the catalog.
//
// It leaves one in storage: a writer's commit is a new metadata file, written
// before the catalog moves the pointer, next to the one it replaces. So the
// guard lists the directory of oldLocation on the source before the swap and
// again after it. A metadata file that appeared in between means a writer was
// committing to this table during the swap: the swap is reported as failed,
// naming the file, and the catalog is left at newLocation for the operator to
// decide (the file may be a commit the swap overwrote, or the leftover of a
// commit that failed).
//
// The check is recorded before the swap, as the drop journal records a drop:
// a record holding the first listing is written under the target prefix, and
// no record, no swap. It is removed only once the second listing shows
// nothing new. A run that dies, is interrupted or cannot list after the swap
// leaves it, and the next run finishes the check from the stored listing
// (checkRaces); a record naming new files stays until the operator deletes
// it. Without that, a rerun would find the table at the target, validate
// bergrb's own metadata and exit 0, and the commit would go with the source.
//
// It cannot see a commit whose metadata file was written before the first
// listing but which reached the catalog after the reload (a window of one
// catalog request), nor one written to another directory (a commit that also
// changes write.metadata.path), nor a writer that loaded the table before the
// swap and commits after it (its commit lands on bergrb's metadata, and only a
// later run's validation sees its snapshot under the source). Writers must
// still be paused.
func swapGuarded(ctx context.Context, cat catalog.Catalog, src lister, journal *dropJournal, id catalog.Identifier, oldLocation, newLocation string) error {
	dir := metadataDir(oldLocation)
	before, err := listMetadataFiles(ctx, src, dir)
	if err != nil {
		return fmt.Errorf("list %s before the swap, to notice a concurrent commit (the source credentials need to list the bucket); not swapped: %w", dir, err)
	}
	rec := raceRecord{
		Namespace: id.Namespace, Name: id.Name,
		OldMetadataLocation: oldLocation, NewMetadataLocation: newLocation,
		Before: before, RecordedAt: journal.now().UTC(),
	}
	uri, err := journal.putRace(ctx, rec)
	if err != nil {
		return fmt.Errorf("record the swap of %s before making it; not swapped: %w", qualifiedName(id), err)
	}
	swapErr := cat.SwapMetadataLocation(ctx, id, oldLocation, newLocation)

	// From here the check must end, or its record must stay: the caller's ctx
	// is cancelled by SIGINT/SIGTERM.
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	if swapErr != nil && swapLeftCommitInPlace(checkCtx, cat, id, oldLocation) {
		// Refused before any write (drift, a 409 on register): the catalog
		// holds a later commit, so nothing was overwritten.
		if err := journal.store.DeleteObject(checkCtx, uri); err != nil {
			slog.Warn("the swap was refused and left the catalog alone, but its record could not be removed; the next run checks it",
				"table", qualifiedName(id), "record", uri, "err", err)
		}
		return swapErr
	}
	appeared, err := appearedSince(checkCtx, src, rec)
	if err != nil {
		return errors.Join(swapErr, fmt.Errorf("could not list %s again after swapping %s, so a concurrent commit may have been overwritten; %s stays and the next run checks again: %w",
			dir, qualifiedName(id), uri, err))
	}
	if len(appeared) == 0 {
		if err := journal.store.DeleteObject(checkCtx, uri); err != nil {
			slog.Warn("the swap was checked and nothing appeared, but its record could not be removed; the next run checks again and removes it",
				"table", qualifiedName(id), "record", uri, "err", err)
		}
		return swapErr
	}
	rec.Appeared = appeared
	if _, err := journal.putRace(checkCtx, rec); err != nil {
		slog.Error("could not write what appeared into the swap's record; the record stays and the next run finds the files again",
			"record", uri, "err", err)
	}
	return errors.Join(swapErr, fmt.Errorf("%w: %s appeared next to %s while the catalog was swapped to %s. "+
		"If it is a commit, the swap overwrote it: point the table at it (register with overwrite, or drop without purge and register) and run bergrb again with writers paused. "+
		"Recorded in %s; every run with this --target-prefix refuses until it is deleted",
		errConcurrentCommit, strings.Join(appeared, ", "), oldLocation, newLocation, uri))
}

// swapLeftCommitInPlace reports whether, after a failed swap, the catalog
// points at a writer's commit in the source directory: the swap was refused
// before it wrote (drift, a 409), so it overwrote nothing. A pointer anywhere
// else answers false: one under the target means the register may have been
// applied and its answer lost, and a later commit built on it. Any doubt (a
// reload that fails) answers false too, and the source is listed.
func swapLeftCommitInPlace(ctx context.Context, cat catalog.Catalog, id catalog.Identifier, oldLocation string) bool {
	tbl, err := cat.LoadTable(ctx, id)
	return err == nil && !rewrite.SameLocation(tbl.MetadataLocation, oldLocation) &&
		rewrite.SameLocation(metadataDir(tbl.MetadataLocation), metadataDir(oldLocation))
}

// appearedSince lists rec's metadata directory and returns the metadata files
// that are not in rec.Before.
func appearedSince(ctx context.Context, src lister, rec raceRecord) ([]string, error) {
	if src == nil {
		return nil, errors.New("the source storage cannot list objects")
	}
	after, err := listMetadataFiles(ctx, src, metadataDir(rec.OldMetadataLocation))
	if err != nil {
		return nil, err
	}
	var appeared []string
	for _, uri := range after {
		if !slices.ContainsFunc(rec.Before, func(b string) bool { return rewrite.SameLocation(b, uri) }) {
			appeared = append(appeared, uri)
		}
	}
	return appeared, nil
}

// metadataDir is the directory of a metadata file, with a trailing slash.
// It cuts at the last slash rather than using path.Dir, which would clean
// "a//b" into "a/b": an S3 key is taken as it is.
func metadataDir(metadataLocation string) string {
	i := strings.LastIndex(metadataLocation, "/")
	return metadataLocation[:i+1]
}

// listMetadataFiles lists the table metadata files under dir: names
// ending in .metadata.json (Lakekeeper's .gz.metadata.json included) or the
// legacy .metadata.json.gz, not manifests.
func listMetadataFiles(ctx context.Context, src lister, dir string) ([]string, error) {
	uris, err := src.ListObjects(ctx, dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, uri := range uris {
		name := uri[strings.LastIndex(uri, "/")+1:]
		if strings.HasSuffix(name, ".metadata.json") || strings.HasSuffix(name, ".metadata.json.gz") {
			out = append(out, uri)
		}
	}
	return out, nil
}

// raceDir is where, under the target prefix, bergrb records each swap until it
// has checked that no commit landed during it (swapGuarded). A record that
// names files that appeared is never cleared by bergrb: the table is in the
// catalog, at the target, and nothing bergrb can read tells a replaced commit
// from a failed one. The operator decides and deletes the record.
const raceDir = "_bergrb/concurrent-commits/"

// raceRecord is one swap: the metadata files next to the old location before
// it, and those that appeared since, once known.
type raceRecord struct {
	Namespace           []string  `json:"namespace"`
	Name                string    `json:"name"`
	OldMetadataLocation string    `json:"old-metadata-location"`
	NewMetadataLocation string    `json:"new-metadata-location"`
	Before              []string  `json:"before"`
	Appeared            []string  `json:"appeared,omitempty"`
	RecordedAt          time.Time `json:"recorded-at"`
}

// errUnresolvedRaces is returned while a swap may have overwritten a commit.
var errUnresolvedRaces = errors.New("tables whose swap may have overwritten a concurrent commit are unresolved")

func (j *dropJournal) raceDir() string {
	return strings.TrimSuffix(j.dir, dropJournalDir) + raceDir
}

func (j *dropJournal) raceURI(rec raceRecord) string {
	return j.raceDir() + url.PathEscape(strings.Join(append(append([]string(nil), rec.Namespace...), rec.Name), "\x1f")) + ".json"
}

func (j *dropJournal) putRace(ctx context.Context, rec raceRecord) (string, error) {
	body, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return "", err
	}
	uri := j.raceURI(rec)
	return uri, j.store.PutObject(ctx, uri, body)
}

// checkRaces finishes the check of every recorded swap: a record with nothing
// appeared is compared with a fresh listing of src and removed when that shows
// nothing new. It fails while any record names files that appeared, or cannot
// be read or checked, naming each table, the files and the record to delete
// once the operator has decided.
func (j *dropJournal) checkRaces(ctx context.Context, src lister) error {
	dir := j.raceDir()
	uris, err := j.store.ListObjects(ctx, dir)
	switch {
	case errors.Is(err, storage.ErrNoSuchBucket) && j.dryRun:
		return nil
	case err != nil:
		return fmt.Errorf("list the records of swaps that may have overwritten a commit (%s): %w", dir, err)
	}
	open := 0
	for _, uri := range uris {
		// Only records: a folder marker some tools create is not one.
		if !strings.HasSuffix(uri, ".json") {
			continue
		}
		var rec raceRecord
		raw, err := j.store.GetObject(ctx, uri)
		if err == nil {
			err = json.Unmarshal(raw, &rec)
		}
		if err != nil {
			slog.Error("cannot read the record of a swap that may have overwritten a commit", "record", uri, "err", err)
			open++
			continue
		}
		table := qualifiedName(catalog.Identifier{Namespace: rec.Namespace, Name: rec.Name})
		if len(rec.Appeared) == 0 && j.now().Sub(rec.RecordedAt) < recentRecord {
			// Another run may be swapping this table right now (the swap and
			// its check end within five minutes), so the record is its own and
			// is not touched. It still counts: it may as well be the record
			// of a run killed a minute ago, and this run must not exit 0
			// over it.
			slog.Error("a swap recorded moments ago is unchecked: another run may be swapping it, or a run was killed after it; run again in ten minutes to finish the check",
				"table", table, "recorded_at", rec.RecordedAt, "record", uri)
			open++
			continue
		}
		if len(rec.Appeared) == 0 {
			// An unfinished check: finish it.
			appeared, err := appearedSince(ctx, src, rec)
			if err != nil {
				slog.Error("cannot finish checking an earlier swap for a concurrent commit", "table", table, "record", uri, "err", err)
				open++
				continue
			}
			if len(appeared) == 0 {
				if j.dryRun {
					slog.Info("an earlier swap's check is finished: nothing appeared; the live run removes its record", "table", table, "record", uri)
					continue
				}
				slog.Info("an earlier swap's check is finished: nothing appeared; removing its record", "table", table, "record", uri)
				if err := j.store.DeleteObject(ctx, uri); err != nil {
					slog.Warn("cannot remove the record of a checked swap", "record", uri, "err", err)
				}
				continue
			}
			rec.Appeared = appeared
			if j.dryRun {
				// Reported below; the live run writes it.
			} else if _, err := j.putRace(ctx, rec); err != nil {
				slog.Warn("cannot write what appeared into the swap's record", "record", uri, "err", err)
			}
		}
		open++
		slog.Error("a commit may have been overwritten by bergrb's swap",
			"table", table, "appeared", rec.Appeared, "old_metadata_location", rec.OldMetadataLocation,
			"new_metadata_location", rec.NewMetadataLocation, "recorded_at", rec.RecordedAt, "record", uri)
		_, _ = fmt.Fprintf(j.out,
			"bergrb: %s: %s appeared next to %s while the catalog was swapped to %s.\n"+
				"  If it is a commit, point the table at it (register with overwrite, or drop without purge and register) and run bergrb again with writers paused.\n"+
				"  Once decided, delete %s; until then every run with this --target-prefix exits non-zero.\n",
			table, strings.Join(rec.Appeared, ", "), rec.OldMetadataLocation, rec.NewMetadataLocation, uri)
	}
	if open > 0 {
		return fmt.Errorf("%w: %d record(s) under %s", errUnresolvedRaces, open, dir)
	}
	return nil
}
