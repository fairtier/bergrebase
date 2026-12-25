package rewrite

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	iceberg "github.com/apache/iceberg-go"
)

func TestPrefixMapping_SchemeAliases(t *testing.T) {
	m := PrefixMapping{Source: "s3://old/wh/", Target: "s3://new/wh/"}
	for _, tc := range []struct {
		in, want string
		matches  bool
		target   bool
	}{
		{"s3://old/wh/t/f.parquet", "s3://new/wh/t/f.parquet", true, false},
		// Hadoop's spellings name the same object and keep their spelling.
		{"s3a://old/wh/t/f.parquet", "s3a://new/wh/t/f.parquet", true, false},
		{"s3n://old/wh/t/f.parquet", "s3n://new/wh/t/f.parquet", true, false},
		{"S3A://old/wh/t/f.parquet", "S3A://new/wh/t/f.parquet", true, false},
		{"s3a://new/wh/t/f.parquet", "s3a://new/wh/t/f.parquet", false, true},
		// Only the scheme is folded: bucket and key compare byte for byte.
		{"s3a://OLD/wh/t/f.parquet", "s3a://OLD/wh/t/f.parquet", false, false},
		{"s3a://old/wh2/t/f.parquet", "s3a://old/wh2/t/f.parquet", false, false},
		{"gs://old/wh/t/f.parquet", "gs://old/wh/t/f.parquet", false, false},
		{"old/wh/t/f.parquet", "old/wh/t/f.parquet", false, false},
		{"https://example.com/?ref=s3://old/wh/", "https://example.com/?ref=s3://old/wh/", false, false},
	} {
		if got := m.Apply(tc.in); got != tc.want {
			t.Errorf("Apply(%q) = %q, want %q", tc.in, got, tc.want)
		}
		if got := m.Matches(tc.in); got != tc.matches {
			t.Errorf("Matches(%q) = %v, want %v", tc.in, got, tc.matches)
		}
		if got := m.UnderTarget(tc.in); got != tc.target {
			t.Errorf("UnderTarget(%q) = %v, want %v", tc.in, got, tc.target)
		}
	}

	// A mapping given with an alias matches the plain spelling too.
	a := PrefixMapping{Source: "s3a://old/", Target: "s3a://new/"}
	if got := a.Apply("s3://old/x"); got != "s3://new/x" {
		t.Errorf("Apply under an s3a mapping = %q, want s3://new/x", got)
	}
	// A target of another kind takes the target's scheme.
	g := PrefixMapping{Source: "s3://old/", Target: "gs://new/"}
	if got := g.Apply("s3a://old/x"); got != "gs://new/x" {
		t.Errorf("Apply to gs = %q, want gs://new/x", got)
	}

	if !SameLocation("s3a://b/k", "S3://b/k") || SameLocation("s3://b/k", "s3://b/k2") || SameLocation("gs://b/k", "s3://b/k") {
		t.Error("SameLocation compares the scheme by kind and the rest exactly")
	}
}

// sparkTable builds a table as Spark writes it through Hadoop's S3A: the
// catalog holds an s3:// metadata location, the files inside name s3a://.
func sparkTable(t *testing.T, store *memStorage, dataScheme string) (metaURI string) {
	t.Helper()
	dataURI := dataScheme + "://old/wh/db/t/data/f-1.parquet"
	manifestURI := dataScheme + "://old/wh/db/t/metadata/m1.avro"
	listURI := dataScheme + "://old/wh/db/t/metadata/snap-7.avro"
	metaURI = "s3://old/wh/db/t/metadata/v1.metadata.json"

	mf, manRaw := buildV2Manifest(t, manifestURI, dataURI, 7)
	store.objects[manifestURI] = manRaw
	listBuf := &bytes.Buffer{}
	seq := int64(1)
	if err := iceberg.WriteManifestList(2, listBuf, 7, nil, &seq, 0, []iceberg.ManifestFile{mf}); err != nil {
		t.Fatalf("WriteManifestList: %v", err)
	}
	store.objects[listURI] = listBuf.Bytes()
	store.objects[metaURI] = []byte(`{
		"format-version": 2,
		"table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
		"location": "` + dataScheme + `://old/wh/db/t",
		"current-snapshot-id": 7,
		"snapshots": [{"snapshot-id": 7, "manifest-list": "` + listURI + `"}],
		"properties": {"write.data.path": "` + dataScheme + `://old/wh/db/t/data"}
	}`)
	return metaURI
}

// TestRewriteTable_S3AliasPathsAreMoved: every s3a:// path of the table is
// rebased, keeping its spelling, and validation passes on the result.
func TestRewriteTable_S3AliasPathsAreMoved(t *testing.T) {
	ctx := context.Background()
	store := newMemStorage()
	metaURI := sparkTable(t, store, "s3a")
	mapping := PrefixMapping{Source: "s3://old/", Target: "s3://new/"}

	eng := &Engine{Source: store, Target: store, Opts: Options{Mapping: mapping}}
	res, err := eng.RewriteTable(ctx, metaURI)
	if err != nil {
		t.Fatalf("RewriteTable: %v", err)
	}
	newMeta := string(store.objects[res.NewMetadataLocation])
	if strings.Contains(newMeta, "://old/") {
		t.Errorf("rewritten metadata.json still names the source:\n%s", newMeta)
	}
	for _, want := range []string{`"s3a://new/wh/db/t"`, `"s3a://new/wh/db/t/metadata/snap-7.avro"`, `"s3a://new/wh/db/t/data"`} {
		if !strings.Contains(newMeta, want) {
			t.Errorf("rewritten metadata.json lacks %s:\n%s", want, newMeta)
		}
	}
	// The copy of the data file the validation HEADs.
	store.objects["s3a://new/wh/db/t/data/f-1.parquet"] = make([]byte, 1024)
	if err := ValidateAfterSwap(ctx, store, res.NewMetadataLocation, mapping); err != nil {
		t.Errorf("ValidateAfterSwap: %v", err)
	}
	raw := store.objects["s3a://new/wh/db/t/metadata/m1.avro"]
	mf := iceberg.NewManifestBuilder(2, "s3a://new/wh/db/t/metadata/m1.avro", int64(len(raw)), 0, 7).Build()
	entries, err := iceberg.ReadManifest(mf, bytes.NewReader(raw), false)
	if err != nil || len(entries) != 1 {
		t.Fatalf("read rewritten manifest: %d entries, %v", len(entries), err)
	}
	if got := entries[0].DataFile().FilePath(); got != "s3a://new/wh/db/t/data/f-1.parquet" {
		t.Errorf("data file path = %q, want s3a://new/wh/db/t/data/f-1.parquet", got)
	}
}

// TestValidateAfterSwap_FlagsSourceUnderAnAlias: a path that still names the
// source bucket fails validation whatever spelling of S3 it uses. Before, an
// s3a:// path passed, and deleting the source then lost the file.
func TestValidateAfterSwap_FlagsSourceUnderAnAlias(t *testing.T) {
	ctx := context.Background()
	store := newMemStorage()
	// Metadata at the target that still points at s3a://old/: what a
	// rewrite that missed the alias left behind.
	const metaURI = "s3://new/wh/db/t/metadata/v1.metadata.json"
	store.objects[metaURI] = []byte(`{
		"format-version": 2,
		"location": "s3://new/wh/db/t",
		"snapshots": [],
		"properties": {"write.data.path": "s3a://old/wh/db/t/data"}
	}`)
	err := ValidateAfterSwap(ctx, store, metaURI, PrefixMapping{Source: "s3://old/", Target: "s3://new/"})
	if !errors.Is(err, ErrValidationFailed) || !strings.Contains(err.Error(), "still points at source prefix") {
		t.Fatalf("want a validation failure naming the source, got %v", err)
	}
}
