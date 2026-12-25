package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/fairtier/bergrebase/internal/catalog"
	"github.com/fairtier/bergrebase/internal/rewrite"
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
// It cannot see a commit whose metadata file was written before the first
// listing but which reached the catalog after the reload (a window of one
// catalog request), nor one written to another directory (a commit that also
// changes write.metadata.path). Writers must still be paused; this catches a
// writer that was not.
//
// A listing that fails before the swap stops the swap: without it, a
// concurrent commit would go unnoticed.
func swapGuarded(ctx context.Context, cat catalog.Catalog, src lister, id catalog.Identifier, oldLocation, newLocation string) error {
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
	return fmt.Errorf("%w: %s appeared next to %s while the catalog was swapped to %s. "+
		"If it is a commit, the swap overwrote it: point the table at it (register with overwrite) and run bergrb again with writers paused",
		errConcurrentCommit, strings.Join(appeared, ", "), oldLocation, newLocation)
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
