package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/fairtier/bergrebase/internal/catalog"
	"github.com/fairtier/bergrebase/internal/catalog/rest"
	"github.com/fairtier/bergrebase/internal/storage"
)

// dropJournalDir is where, under the target prefix, bergrb keeps one record per
// table that the drop+register fallback dropped and has not registered again.
// The leading underscore hides it from engines that list a table directory.
const dropJournalDir = "_bergrb/dropped-tables/"

// journalStore is the part of object storage the journal needs.
type journalStore interface {
	GetObject(ctx context.Context, uri string) ([]byte, error)
	PutObject(ctx context.Context, uri string, body []byte) error
	ListObjects(ctx context.Context, prefix string) ([]string, error)
	DeleteObject(ctx context.Context, uri string) error
}

// dropRecord is one journal entry: enough to register the table again by hand.
type dropRecord struct {
	Namespace []string `json:"namespace"`
	Name      string   `json:"name"`
	// TableUUID tells the dropped table from one created later under the
	// same name. Empty if the catalog did not return it.
	TableUUID           string    `json:"table-uuid,omitempty"`
	OldMetadataLocation string    `json:"old-metadata-location"`
	NewMetadataLocation string    `json:"new-metadata-location"`
	RecordedAt          time.Time `json:"recorded-at"`
}

// recentRecord is how long a record is left alone even when its table loads.
// Another run may have written it a moment before its own drop; removing it
// then would leave that drop unrecorded. A swap finishes or gives up within
// three minutes (rest.swapByDropRegister), so a record this old that still
// exists belongs to no running swap.
const recentRecord = 10 * time.Minute

// dropJournal records, in the target bucket, every table the drop+register
// fallback is about to drop, and removes the record once the table is
// registered again. Between the two the catalog has no entry for the table: a
// register and rollback that both fail, or a process killed in between, leave
// it unregistered, and a later run's listing does not show it. The record is
// how a later run finds it.
//
// It lives in the target bucket because that is the one place every run can
// write and that outlives the process, the pod and its volumes: the Job
// manifests start a fresh pod for a rerun.
//
// Every record is also printed to stdout before the drop, so the log of a run
// that dies says which table to look at even if the bucket is out of reach.
//
// Records are only found under the target prefix they were written to: rerun
// with the same --target-prefix until none is left.
type dropJournal struct {
	store      journalStore
	dir        string
	catalogURI string
	out        io.Writer
	now        func() time.Time
	// dryRun lets a missing target bucket count as holding no records. A
	// live run must not: a mistyped --target-endpoint also answers
	// NoSuchBucket, and would hide a table an earlier run dropped.
	dryRun bool
}

func newDropJournal(store journalStore, targetPrefix, catalogURI string, out io.Writer) *dropJournal {
	return &dropJournal{store: store, dir: targetPrefix + dropJournalDir, catalogURI: catalogURI, out: out, now: time.Now}
}

// recordURI names id's record. The namespace elements and the name are joined
// with U+001F, which cannot occur in them, and escaped into one key element.
func (j *dropJournal) recordURI(id catalog.Identifier) string {
	return j.dir + url.PathEscape(strings.Join(append(append([]string(nil), id.Namespace...), id.Name), "\x1f")) + ".json"
}

// Dropping implements rest.DropJournal.
func (j *dropJournal) Dropping(ctx context.Context, id catalog.Identifier, tableUUID, oldLocation, newLocation string) error {
	rec := dropRecord{
		Namespace:           id.Namespace,
		Name:                id.Name,
		TableUUID:           tableUUID,
		OldMetadataLocation: oldLocation,
		NewMetadataLocation: newLocation,
		RecordedAt:          j.now().UTC(),
	}
	body, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	uri := j.recordURI(id)
	if err := j.store.PutObject(ctx, uri, body); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(j.out,
		"bergrb: dropping %s to register it again (old metadata-location %s, new %s; record %s). "+
			"If this run does not end by reporting it migrated or rolled back, it may be missing from the catalog: "+
			"read the error before running bergrb again.\n",
		qualifiedName(id), oldLocation, newLocation, uri)
	return nil
}

// Registered implements rest.DropJournal.
func (j *dropJournal) Registered(ctx context.Context, id catalog.Identifier) error {
	return j.store.DeleteObject(ctx, j.recordURI(id))
}

var _ rest.DropJournal = (*dropJournal)(nil)

// errDroppedTables is returned while a table dropped by a run is not in the
// catalog.
var errDroppedTables = errors.New("tables dropped by bergrb are missing from the catalog")

// check looks up every table with a record. The table the record names,
// loaded again under its name, is accounted for and its record is removed,
// unless the record is recent enough that another run may be about to drop it.
// A table that does not load, or a different table under the name, is
// reported with how to register the dropped one again, and makes check fail:
// whatever else a run does, it must not exit 0 while such a table is missing,
// because a table the catalog does not list is invisible to the final check.
func (j *dropJournal) check(ctx context.Context, cat catalog.Catalog) error {
	uris, err := j.store.ListObjects(ctx, j.dir)
	switch {
	case errors.Is(err, storage.ErrNoSuchBucket) && j.dryRun:
		// The dry run before a move to a bucket that does not exist yet.
		// It drops nothing, so it cannot hide a dropped table; the live
		// run that follows checks again and fails closed.
		slog.Warn("target bucket does not exist; a dry run counts that as no drop records", "records", j.dir)
		return nil
	case err != nil:
		return fmt.Errorf("list the records of tables dropped by earlier runs (%s): %w", j.dir, err)
	}
	missing := 0
	for _, uri := range uris {
		rec, err := j.read(ctx, uri)
		if err != nil {
			slog.Error("cannot read the record of a dropped table", "record", uri, "err", err)
			missing++
			continue
		}
		id := catalog.Identifier{Namespace: rec.Namespace, Name: rec.Name}
		recent := j.now().Sub(rec.RecordedAt) < recentRecord
		tbl, err := cat.LoadTable(ctx, id)
		switch {
		case err == nil && sameTable(rec, tbl) && recent:
			slog.Info("table recorded for a drop moments ago is in the catalog; leaving the record to the run that wrote it",
				"table", qualifiedName(id), "recorded_at", rec.RecordedAt, "record", uri)
		case err == nil && sameTable(rec, tbl):
			slog.Info("table dropped by bergrb is in the catalog again; removing its record",
				"table", qualifiedName(id), "metadata_location", tbl.MetadataLocation, "record", uri)
			if err := j.store.DeleteObject(ctx, uri); err != nil {
				slog.Warn("cannot remove the record of a table that is in the catalog again", "record", uri, "err", err)
			}
		case err == nil:
			missing++
			slog.Error("a different table now holds the name of a table bergrb dropped; the dropped one is in no catalog",
				"table", qualifiedName(id), "dropped_table_uuid", rec.TableUUID, "table_uuid", tbl.TableUUID,
				"metadata_location", tbl.MetadataLocation, "old_metadata_location", rec.OldMetadataLocation,
				"recorded_at", rec.RecordedAt, "record", uri)
			j.printReregister(rec, uri, tbl)
		default:
			missing++
			msg := "table dropped by bergrb is not in the catalog"
			if recent {
				msg += "; the record is recent, so another run may be swapping it right now"
			}
			slog.Error(msg,
				"table", qualifiedName(id), "old_metadata_location", rec.OldMetadataLocation,
				"new_metadata_location", rec.NewMetadataLocation, "recorded_at", rec.RecordedAt, "record", uri, "err", err)
			j.printReregister(rec, uri, nil)
		}
	}
	if missing > 0 {
		return fmt.Errorf("%w: %d tables; register them again (see stdout) before running bergrb again", errDroppedTables, missing)
	}
	return nil
}

// sameTable reports whether tbl is the table rec was written for. The
// table-uuid decides; the metadata location is no help when both have one,
// because a commit after the table was registered again moves it. Without a
// uuid on both sides only the two recorded locations count.
func sameTable(rec dropRecord, tbl *catalog.Table) bool {
	if rec.TableUUID != "" && tbl.TableUUID != "" {
		return rec.TableUUID == tbl.TableUUID
	}
	return tbl.MetadataLocation == rec.OldMetadataLocation || tbl.MetadataLocation == rec.NewMetadataLocation
}

func (j *dropJournal) read(ctx context.Context, uri string) (dropRecord, error) {
	body, err := j.store.GetObject(ctx, uri)
	if err != nil {
		return dropRecord{}, err
	}
	var rec dropRecord
	if err := json.Unmarshal(body, &rec); err != nil {
		return dropRecord{}, fmt.Errorf("parse: %w", err)
	}
	if rec.Name == "" || rec.OldMetadataLocation == "" {
		return dropRecord{}, errors.New("record names no table or no old metadata-location")
	}
	return rec, nil
}

// printReregister tells the operator how to put the dropped table back.
// holder is the different table that now holds the name, if any.
func (j *dropJournal) printReregister(rec dropRecord, uri string, holder *catalog.Table) {
	id := catalog.Identifier{Namespace: rec.Namespace, Name: rec.Name}
	req, _ := json.Marshal(map[string]string{"name": rec.Name, "metadata-location": rec.OldMetadataLocation})
	if holder == nil {
		_, _ = fmt.Fprintf(j.out, "bergrb: table %s (table-uuid %s), recorded for a drop at %s, is not in the catalog.\n",
			qualifiedName(id), uuidOrUnknown(rec.TableUUID), rec.RecordedAt.Format(time.RFC3339))
	} else {
		_, _ = fmt.Fprintf(j.out, "bergrb: table %s (table-uuid %s), recorded for a drop at %s, is in no catalog, and a different table\n"+
			"  (table-uuid %s, metadata-location %s) now holds its name. Move that one aside first.\n",
			qualifiedName(id), uuidOrUnknown(rec.TableUUID), rec.RecordedAt.Format(time.RFC3339),
			uuidOrUnknown(holder.TableUUID), holder.MetadataLocation)
	}
	_, _ = fmt.Fprintf(j.out, `  Register it again before running bergrb again. To put it back as it was, use its old metadata-location:
    %s
  The REST call is
    POST %s/v1/<prefix>/namespaces/%s/register
    %s
  where <prefix> is the warehouse prefix from GET /v1/config. The new metadata-location
    %s
  also works if the catalog accepts the target bucket, and completes the move.
  bergrb removes the record %s once this table loads under its name. Delete the record
  yourself only if the table is meant to stay out of the catalog or is registered under
  another name. Rerun with the same --target-prefix: records are kept under it.
`, rec.OldMetadataLocation,
		strings.TrimRight(j.catalogURI, "/"), url.PathEscape(strings.Join(rec.Namespace, "\x1f")), req,
		rec.NewMetadataLocation, uri)
}

func uuidOrUnknown(u string) string {
	if u == "" {
		return "unknown"
	}
	return u
}
