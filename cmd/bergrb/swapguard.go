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
// commit that failed). The decision is recorded (dropJournal.recordRace), and
// every later run refuses until the operator deletes the record.
//
// It cannot see a commit whose metadata file was written before the first
// listing but which reached the catalog after the reload (a window of one
// catalog request), nor one written to another directory (a commit that also
// changes write.metadata.path), nor a writer that loaded the table before the
// swap and commits after it (its commit lands on bergrb's metadata, and only a
// later run's validation sees its snapshot under the source). Writers must
// still be paused.
//
// A listing that fails before the swap stops the swap: without it, a
// concurrent commit would go unnoticed.
func swapGuarded(ctx context.Context, cat catalog.Catalog, src lister, journal *dropJournal, id catalog.Identifier, oldLocation, newLocation string) error {
	dir := metadataDir(oldLocation)
	before, err := listMetadataFiles(ctx, src, dir)
	if err != nil {
		return fmt.Errorf("list %s before the swap, to notice a concurrent commit (the source credentials need to list the bucket); not swapped: %w", dir, err)
	}
	if err := cat.SwapMetadataLocation(ctx, id, oldLocation, newLocation); err != nil {
		return err
	}
	after, err := listMetadataFiles(ctx, src, dir)
	if err != nil {
		return fmt.Errorf("swapped %s to %s, but could not list %s again to check for a concurrent commit: %w",
			qualifiedName(id), newLocation, dir, err)
	}
	var appeared []string
	for _, uri := range after {
		if !slices.ContainsFunc(before, func(b string) bool { return rewrite.SameLocation(b, uri) }) {
			appeared = append(appeared, uri)
		}
	}
	if len(appeared) == 0 {
		return nil
	}
	record := "the record could not be written, so a rerun will NOT refuse: resolve this before running bergrb again"
	if journal != nil {
		if uri, err := journal.recordRace(ctx, id, oldLocation, newLocation, appeared); err != nil {
			record += ": " + err.Error()
		} else {
			record = "recorded in " + uri + "; every run refuses until it is deleted"
		}
	}
	return fmt.Errorf("%w: %s appeared next to %s while the catalog was swapped to %s. "+
		"If it is a commit, the swap overwrote it: point the table at it (register with overwrite, or drop without purge and register) and run bergrb again with writers paused (%s)",
		errConcurrentCommit, strings.Join(appeared, ", "), oldLocation, newLocation, record)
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

// raceDir is where, under the target prefix, bergrb records each table whose
// swap a concurrent commit may have overwritten. Unlike a drop record, a race
// record is never cleared by bergrb: the table is in the catalog, at the
// target, and nothing bergrb can read tells a replaced commit from a failed
// one. The operator decides and deletes the record.
const raceDir = "_bergrb/concurrent-commits/"

// raceRecord is one such table, with what the operator needs to decide.
type raceRecord struct {
	Namespace           []string  `json:"namespace"`
	Name                string    `json:"name"`
	OldMetadataLocation string    `json:"old-metadata-location"`
	NewMetadataLocation string    `json:"new-metadata-location"`
	Appeared            []string  `json:"appeared"`
	RecordedAt          time.Time `json:"recorded-at"`
}

// errUnresolvedRaces is returned while a race record exists.
var errUnresolvedRaces = errors.New("tables whose swap may have overwritten a concurrent commit are unresolved")

func (j *dropJournal) raceURI(id catalog.Identifier) string {
	return strings.TrimSuffix(j.dir, dropJournalDir) + raceDir +
		url.PathEscape(strings.Join(append(append([]string(nil), id.Namespace...), id.Name), "\x1f")) + ".json"
}

// recordRace writes the race record for id. Without it a rerun finds the
// table at the target, validates bergrb's own metadata and exits 0, and the
// commit, whose metadata is only in the source bucket, goes when the source
// does.
func (j *dropJournal) recordRace(ctx context.Context, id catalog.Identifier, oldLocation, newLocation string, appeared []string) (string, error) {
	body, err := json.MarshalIndent(raceRecord{
		Namespace: id.Namespace, Name: id.Name,
		OldMetadataLocation: oldLocation, NewMetadataLocation: newLocation,
		Appeared: appeared, RecordedAt: j.now().UTC(),
	}, "", "  ")
	if err != nil {
		return "", err
	}
	uri := j.raceURI(id)
	return uri, j.store.PutObject(ctx, uri, body)
}

// checkRaces fails while any race record exists, naming each table, the files
// that appeared and the record to delete once the operator has decided.
func (j *dropJournal) checkRaces(ctx context.Context) error {
	dir := strings.TrimSuffix(j.dir, dropJournalDir) + raceDir
	uris, err := j.store.ListObjects(ctx, dir)
	switch {
	case errors.Is(err, storage.ErrNoSuchBucket) && j.dryRun:
		return nil
	case err != nil:
		return fmt.Errorf("list the records of swaps that may have overwritten a commit (%s): %w", dir, err)
	}
	if len(uris) == 0 {
		return nil
	}
	for _, uri := range uris {
		var rec raceRecord
		raw, err := j.store.GetObject(ctx, uri)
		if err == nil {
			err = json.Unmarshal(raw, &rec)
		}
		if err != nil {
			slog.Error("cannot read the record of a swap that may have overwritten a commit", "record", uri, "err", err)
			continue
		}
		table := qualifiedName(catalog.Identifier{Namespace: rec.Namespace, Name: rec.Name})
		slog.Error("a commit may have been overwritten by bergrb's swap",
			"table", table, "appeared", rec.Appeared, "old_metadata_location", rec.OldMetadataLocation,
			"new_metadata_location", rec.NewMetadataLocation, "recorded_at", rec.RecordedAt, "record", uri)
		_, _ = fmt.Fprintf(j.out,
			"bergrb: %s: %s appeared next to %s while the catalog was swapped to %s.\n"+
				"  If it is a commit, point the table at it (register with overwrite, or drop without purge and register) and run bergrb again with writers paused.\n"+
				"  Once decided, delete %s; until then every run exits non-zero.\n",
			table, strings.Join(rec.Appeared, ", "), rec.OldMetadataLocation, rec.NewMetadataLocation, uri)
	}
	return fmt.Errorf("%w: %d record(s) under %s", errUnresolvedRaces, len(uris), dir)
}
