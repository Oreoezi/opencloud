package command

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/opencloud-eu/opencloud/services/storage-users/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocalBlobstoreRoundTrip(t *testing.T) {
	for _, driver := range []string{"ocis", "decomposed"} {
		t.Run(driver, func(t *testing.T) {
			cfg := &config.Config{Driver: driver, Drivers: config.Drivers{Decomposed: config.DecomposedDriver{Root: t.TempDir()}}}
			bs, err := initBlobstore(cfg)
			require.NoError(t, err)
			require.NoError(t, runBlobstoreRoundTrip(bs, 64))
		})
	}
}

func TestS3BlobstoreGetPrefixPaths(t *testing.T) {
	const relativePath = "b19ec764-5398-458a-8ff1-1925bd906999/61/03/ab/c3/-b08a-4556-9937-2bf3065c1202"
	const payload = "prefixed blob"
	for _, driver := range []string{"decomposeds3", "s3ng"} {
		for _, prefix := range []string{"", "opencloud", "opencloud/", "services/spaces/opencloud/"} {
			for _, fullPath := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/full=%t", driver, prefix, fullPath), func(t *testing.T) {
					normalized := strings.TrimSuffix(prefix, "/")
					if normalized != "" {
						normalized += "/"
					}
					var requests atomic.Int32
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						requests.Add(1)
						assert.Equal(t, "/prefix-test/"+normalized+relativePath, r.URL.Path)
						w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
						w.Header().Set("Last-Modified", "Sun, 29 Nov 2026 12:00:00 GMT")
						w.Header().Set("ETag", `"test-etag"`)
						if r.Method != http.MethodHead {
							_, err := w.Write([]byte(payload))
							assert.NoError(t, err)
						}
					}))
					defer server.Close()
					cfg := &config.Config{Driver: driver, Drivers: config.Drivers{DecomposedS3: config.DecomposedS3Driver{
						Endpoint: server.URL, Region: "us-east-1", Bucket: "prefix-test",
						AccessKey: "test-access-key", SecretKey: "test-secret-key", Prefix: prefix,
					}}}
					path := relativePath
					if fullPath {
						path = normalized + path
					}
					cmd := BlobstoreGet(cfg)
					require.NoError(t, cmd.ParseFlags([]string{"--path", path, "--blob-size", fmt.Sprint(len(payload))}))
					// Exercise the command after config loading, without reading the
					// developer's real configuration or environment.
					require.NoError(t, cmd.RunE(cmd, nil))
					require.Positive(t, requests.Load())
				})
			}
		}
	}
}

func Test_depathify(t *testing.T) {
	tests := []struct {
		name  string
		path  string
		depth int
		want  string
	}{
		{
			name:  "blob id depth 4",
			path:  "61/03/ab/c3/-b08a-4556-9937-2bf3065c1202",
			depth: 4,
			want:  "6103abc3-b08a-4556-9937-2bf3065c1202",
		},
		{
			name:  "space id depth 1",
			path:  "b1/9ec764-5398-458a-8ff1-1925bd906999",
			depth: 1,
			want:  "b19ec764-5398-458a-8ff1-1925bd906999",
		},
		{
			name:  "depth 0 is a no-op",
			path:  "abcd-1234",
			depth: 0,
			want:  "abcd-1234",
		},
		{
			name:  "fewer segments than depth leaves remainder intact",
			path:  "ab/cd",
			depth: 4,
			want:  "abcd",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := depathify(tt.path, tt.depth)
			if got != tt.want {
				t.Errorf("depathify(%q, %d) = %q, want %q", tt.path, tt.depth, got, tt.want)
			}
		})
	}
}

func Test_parseBlobPath(t *testing.T) {
	tests := []struct {
		name        string
		path        string
		wantSpaceID string
		wantBlobID  string
		wantErr     bool
	}{
		{
			// s3ng: <spaceID>/<pathified_blobID>
			name:        "s3ng format",
			path:        "b19ec764-5398-458a-8ff1-1925bd906999/61/03/ab/c3/-b08a-4556-9937-2bf3065c1202",
			wantSpaceID: "b19ec764-5398-458a-8ff1-1925bd906999",
			wantBlobID:  "6103abc3-b08a-4556-9937-2bf3065c1202",
		},
		{
			// ocis: …/spaces/<pathified_spaceID>/blobs/<pathified_blobID>
			name:        "ocis filesystem format",
			path:        "/var/lib/ocis/storage/users/spaces/b1/9ec764-5398-458a-8ff1-1925bd906999/blobs/61/03/ab/c3/-b08a-4556-9937-2bf3065c1202",
			wantSpaceID: "b19ec764-5398-458a-8ff1-1925bd906999",
			wantBlobID:  "6103abc3-b08a-4556-9937-2bf3065c1202",
		},
		{
			name:    "ocis format missing /blobs/ segment",
			path:    "/var/lib/ocis/storage/users/spaces/b1/9ec764-5398-458a-8ff1-1925bd906999/noblobs/61/03/ab/c3",
			wantErr: true,
		},
		{
			name:    "s3ng format missing blob id (no slash after spaceID)",
			path:    "b19ec764-5398-458a-8ff1-1925bd906999",
			wantErr: true,
		},
		{
			name:    "empty path",
			path:    "",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotSpaceID, gotBlobID, err := parseBlobPath(tt.path)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseBlobPath(%q) error = %v, wantErr %v", tt.path, err, tt.wantErr)
			}
			if err != nil {
				return
			}
			if gotSpaceID != tt.wantSpaceID {
				t.Errorf("parseBlobPath(%q) spaceID = %q, want %q", tt.path, gotSpaceID, tt.wantSpaceID)
			}
			if gotBlobID != tt.wantBlobID {
				t.Errorf("parseBlobPath(%q) blobID = %q, want %q", tt.path, gotBlobID, tt.wantBlobID)
			}
		})
	}
}
