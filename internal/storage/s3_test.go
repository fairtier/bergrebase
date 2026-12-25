package storage

import (
	"errors"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

func TestParseS3URI(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		bucket  string
		key     string
		wantErr bool
	}{
		{
			name:   "simple key",
			in:     "s3://bucket/path/to/file.parquet",
			bucket: "bucket",
			key:    "path/to/file.parquet",
		},
		{
			name:   "key with spaces and dots",
			in:     "s3://my-bucket/dir/v1.metadata.json",
			bucket: "my-bucket",
			key:    "dir/v1.metadata.json",
		},
		{
			// Hive-style escaped partition values must stay literal —
			// url.Parse-style decoding would name a different object.
			name:   "percent-escaped partition value kept verbatim",
			in:     "s3://bucket/wh/t/data/ts_hour=2024-01-01-00%3A00/f.parquet",
			bucket: "bucket",
			key:    "wh/t/data/ts_hour=2024-01-01-00%3A00/f.parquet",
		},
		{
			name:   "bare percent in key",
			in:     "s3://bucket/dir/100%/f.parquet",
			bucket: "bucket",
			key:    "dir/100%/f.parquet",
		},
		{
			name:    "missing key",
			in:      "s3://bucket/",
			wantErr: true,
		},
		{
			name:    "missing bucket",
			in:      "s3:///key",
			wantErr: true,
		},
		{
			name:    "wrong scheme",
			in:      "https://bucket/key",
			wantErr: true,
		},
		{
			name:    "no scheme",
			in:      "bucket/key",
			wantErr: true,
		},
		{
			// Hadoop's S3A spelling, which Spark writes into metadata.
			name:   "s3a names the same object",
			in:     "s3a://bucket/wh/t/data/f.parquet",
			bucket: "bucket",
			key:    "wh/t/data/f.parquet",
		},
		{
			name:   "s3n names the same object",
			in:     "s3n://bucket/wh/t/data/f.parquet",
			bucket: "bucket",
			key:    "wh/t/data/f.parquet",
		},
		{
			name:   "scheme is case-insensitive",
			in:     "S3A://bucket/k",
			bucket: "bucket",
			key:    "k",
		},
		{
			name:    "gs is not S3",
			in:      "gs://bucket/key",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, k, err := ParseS3URI(tt.in)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("ParseS3URI(%q) want error, got bucket=%q key=%q", tt.in, b, k)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseS3URI(%q) unexpected error: %v", tt.in, err)
			}
			if b != tt.bucket || k != tt.key {
				t.Errorf("ParseS3URI(%q) = (%q, %q), want (%q, %q)", tt.in, b, k, tt.bucket, tt.key)
			}
		})
	}
}

func TestIsNoSuchBucket(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"typed":      {fmt.Errorf("op: %w", &types.NoSuchBucket{}), true},
		"code only":  {fmt.Errorf("op: %w", &smithy.GenericAPIError{Code: "NoSuchBucket"}), true},
		"other code": {&smithy.GenericAPIError{Code: "AccessDenied"}, false},
		"plain":      {errors.New("NoSuchBucket"), false},
	} {
		t.Run(name, func(t *testing.T) {
			if got := isNoSuchBucket(tc.err); got != tc.want {
				t.Errorf("isNoSuchBucket(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
