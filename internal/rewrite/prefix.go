// Package rewrite contains the core algorithm for rewriting absolute
// object-storage URIs inside Apache Iceberg metadata.
package rewrite

import "strings"

// PrefixMapping describes a single source→target URI substitution.
//
// The substitution is strict: a string is mutated only when it has Source
// as its prefix. Naïve byte replacement would corrupt user data — for
// example, the Avro lower_bounds/upper_bounds byte arrays in a manifest
// describe column values, and a column whose values literally contain the
// source bucket name would be silently mutated. We therefore restrict
// rewriting to known path-bearing fields by name and apply this strict
// prefix substitution to those fields only.
//
// "Starts with" is about the location, not the spelling of its scheme
// (HasLocationPrefix): s3://, s3a:// and s3n:// name the same S3 object
// (Iceberg's S3FileIO, pyiceberg and DuckDB read all three) and a URI
// scheme is case-insensitive. A table Spark wrote through Hadoop's S3A
// holds s3a:// paths; compared byte for byte with an s3:// prefix they were
// neither rewritten nor flagged by validation, and kept reading the source
// bucket until it was deleted. Everything after the scheme compares byte
// for byte.
//
// An already-rewritten string (one starting with Target) passes through
// unchanged, which is what makes a re-run idempotent.
type PrefixMapping struct {
	Source string
	Target string
}

// Apply returns p with Source replaced by Target if and only if p starts
// with Source (Matches). Otherwise p is returned unchanged.
//
// A path keeps its own spelling of the scheme when Target's is the same
// kind: s3a://old/x maps to s3a://new/x under s3://old/ → s3://new/.
// Engines match position deletes to data files by the exact string, so a
// path changes in its prefix and nowhere else.
func (m PrefixMapping) Apply(p string) string {
	rest, ok := cutLocationPrefix(p, m.Source)
	if !ok {
		return p
	}
	pScheme, _ := SplitScheme(p)
	tScheme, tRest := SplitScheme(m.Target)
	if SameScheme(pScheme, tScheme) {
		tScheme = pScheme
	}
	if tScheme == "" {
		return tRest + rest
	}
	return tScheme + "://" + tRest + rest
}

// Matches reports whether p starts with Source, by HasLocationPrefix.
// Useful for callers that want to assert a path is in scope for rewriting
// before recursing into a referenced file.
func (m PrefixMapping) Matches(p string) bool {
	return HasLocationPrefix(p, m.Source)
}

// UnderTarget reports whether p starts with Target, by HasLocationPrefix.
func (m PrefixMapping) UnderTarget(p string) bool {
	return HasLocationPrefix(p, m.Target)
}

// HasLocationPrefix reports whether p starts with prefix: the same kind of
// scheme (SameScheme), or neither has one, and the rest of p starts with the
// rest of prefix, byte for byte.
func HasLocationPrefix(p, prefix string) bool {
	_, ok := cutLocationPrefix(p, prefix)
	return ok
}

// SameLocation reports whether a and b name the same object: equal but for
// the spelling of the scheme.
func SameLocation(a, b string) bool {
	rest, ok := cutLocationPrefix(a, b)
	return ok && rest == ""
}

// SameScheme reports whether two schemes name the same storage: equal
// ignoring case, with s3a and s3n counted as s3.
func SameScheme(a, b string) bool {
	return canonicalScheme(a) == canonicalScheme(b)
}

// IsS3Scheme reports whether scheme is one of the spellings of S3.
func IsS3Scheme(scheme string) bool {
	return canonicalScheme(scheme) == "s3"
}

// SplitScheme splits "scheme://rest" at the first "://" when what precedes
// it is a URI scheme (RFC 3986: a letter, then letters, digits, "+", "-" or
// "."). Anything else has an empty scheme and is all rest.
func SplitScheme(p string) (scheme, rest string) {
	s, r, ok := strings.Cut(p, "://")
	if !ok || !validScheme(s) {
		return "", p
	}
	return s, r
}

func cutLocationPrefix(p, prefix string) (string, bool) {
	pScheme, pRest := SplitScheme(p)
	xScheme, xRest := SplitScheme(prefix)
	if !SameScheme(pScheme, xScheme) {
		return "", false
	}
	return strings.CutPrefix(pRest, xRest)
}

func validScheme(s string) bool {
	if s == "" {
		return false
	}
	for i, c := range s {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z':
		case i > 0 && (c >= '0' && c <= '9' || c == '+' || c == '-' || c == '.'):
		default:
			return false
		}
	}
	return true
}

func canonicalScheme(s string) string {
	s = strings.ToLower(s)
	switch s {
	case "s3a", "s3n":
		return "s3"
	}
	return s
}
