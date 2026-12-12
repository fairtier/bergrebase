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
	Namespace           []string  `json:"namespace"`
	Name                string    `json:"name"`
	OldMetadataLocation string    `json:"old-metadata-location"`
	NewMetadataLocation string    `json:"new-metadata-location"`
	DroppedAt           time.Time `json:"dropped-at"`
}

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
type dropJournal struct {
	store      journalStore
	dir        string
	catalogURI string
	out        io.Writer
}

func newDropJournal(store journalStore, targetPrefix, catalogURI string, out io.Writer) *dropJournal {
	return &dropJournal{store: store, dir: targetPrefix + dropJournalDir, catalogURI: catalogURI, out: out}
}

// recordURI names id's record. The namespace elements and the name are joined
// with U+001F, which cannot occur in them, and escaped into one key element.
func (j *dropJournal) recordURI(id catalog.Identifier) string {
	return j.dir + url.PathEscape(strings.Join(append(append([]string(nil), id.Namespace...), id.Name), "\x1f")) + ".json"
}

// Dropping implements rest.DropJournal.
func (j *dropJournal) Dropping(ctx context.Context, id catalog.Identifier, oldLocation, newLocation string) error {
	rec := dropRecord{
		Namespace:           id.Namespace,
		Name:                id.Name,
		OldMetadataLocation: oldLocation,
		NewMetadataLocation: newLocation,
		DroppedAt:           time.Now().UTC(),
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

// check looks up every table with a record. One the catalog loads, at any
// location, is accounted for and its record is removed. One it does not load
// is reported, with how to register it again, and makes check fail: whatever
// else a run does, it must not exit 0 while such a table is missing, because a
// table the catalog does not list is invisible to the final check.
func (j *dropJournal) check(ctx context.Context, cat catalog.Catalog) error {
	uris, err := j.store.ListObjects(ctx, j.dir)
	if err != nil {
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
		tbl, err := cat.LoadTable(ctx, id)
		if err == nil {
			slog.Info("table dropped by bergrb is in the catalog again; removing its record",
				"table", qualifiedName(id), "metadata_location", tbl.MetadataLocation, "record", uri)
			if err := j.store.DeleteObject(ctx, uri); err != nil {
				slog.Warn("cannot remove the record of a table that is in the catalog again", "record", uri, "err", err)
			}
			continue
		}
		missing++
		slog.Error("table dropped by bergrb is not in the catalog",
			"table", qualifiedName(id), "old_metadata_location", rec.OldMetadataLocation,
			"new_metadata_location", rec.NewMetadataLocation, "dropped_at", rec.DroppedAt, "record", uri, "err", err)
		j.printReregister(rec, uri)
	}
	if missing > 0 {
		return fmt.Errorf("%w: %d tables; register them again (see stdout) before running bergrb again", errDroppedTables, missing)
	}
	return nil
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

func (j *dropJournal) printReregister(rec dropRecord, uri string) {
	id := catalog.Identifier{Namespace: rec.Namespace, Name: rec.Name}
	req, _ := json.Marshal(map[string]string{"name": rec.Name, "metadata-location": rec.OldMetadataLocation})
	_, _ = fmt.Fprintf(j.out, `bergrb: table %s was dropped by bergrb at %s and is not in the catalog.
  Register it again before running bergrb again. To put it back as it was, use its old metadata-location:
    %s
  The REST call is
    POST %s/v1/<prefix>/namespaces/%s/register
    %s
  where <prefix> is the warehouse prefix from GET /v1/config. The new metadata-location
    %s
  also works if the catalog accepts the target bucket, and completes the move.
  bergrb removes the record %s once the table loads. Delete the record yourself only if
  the table is meant to stay out of the catalog.
`, qualifiedName(id), rec.DroppedAt.Format(time.RFC3339), rec.OldMetadataLocation,
		strings.TrimRight(j.catalogURI, "/"), url.PathEscape(strings.Join(rec.Namespace, "\x1f")), req,
		rec.NewMetadataLocation, uri)
}
