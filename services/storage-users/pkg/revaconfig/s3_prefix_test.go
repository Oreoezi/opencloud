package revaconfig

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/opencloud-eu/reva/v3/pkg/storage/fs/decomposeds3/blobstore"
	"github.com/opencloud-eu/reva/v3/pkg/storage/pkg/decomposedfs/node"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	prefixTestSpace = "a0a0a0a0-bbbb-cccc-dddd-eeeeeeeeeeee"
	prefixTestBlob  = "01234567-89ab-cdef-0123-456789abcdef"
	prefixTestPath  = prefixTestSpace + "/01/23/45/67/-89ab-cdef-0123-456789abcdef"
)

func TestS3BlobstorePrefixPath(t *testing.T) {
	for _, tc := range []struct{ prefix, want string }{
		{"", prefixTestPath},
		{"opencloud", "opencloud/" + prefixTestPath},
		{"opencloud/", "opencloud/" + prefixTestPath},
		{"services/opencloud", "services/opencloud/" + prefixTestPath},
		{"services/opencloud/", "services/opencloud/" + prefixTestPath},
		{"cloud & files/照片/", "cloud & files/照片/" + prefixTestPath},
	} {
		t.Run(tc.prefix, func(t *testing.T) {
			bs, err := blobstore.New("http://localhost:9000", "us-east-1", "prefix-test", "test-access-key", "test-secret-key", blobstore.Options{Prefix: tc.prefix})
			require.NoError(t, err)
			n := &node.Node{BaseNode: node.BaseNode{SpaceID: prefixTestSpace}, BlobID: prefixTestBlob}
			require.Equal(t, tc.want, bs.Path(n))
		})
	}
}

func TestS3BlobstoreRejectsInvalidPrefixes(t *testing.T) {
	for _, prefix := range []string{"/", "/opencloud/", "//opencloud", ".", "..", "./opencloud", "../opencloud", "opencloud/./", "opencloud/../", "opencloud//", "opencloud//nested", `opencloud\nested`, "opencloud\x00"} {
		t.Run(prefix, func(t *testing.T) {
			_, err := blobstore.New("http://localhost:9000", "us-east-1", "prefix-test", "test-access-key", "test-secret-key", blobstore.Options{Prefix: prefix})
			require.ErrorContains(t, err, "invalid s3 object-key prefix")
		})
	}
}

type prefixListObject struct {
	Key string `xml:"Key"`
}

type prefixListResult struct {
	XMLName               xml.Name           `xml:"ListBucketResult"`
	IsTruncated           bool               `xml:"IsTruncated"`
	NextContinuationToken string             `xml:"NextContinuationToken,omitempty"`
	Contents              []prefixListObject `xml:"Contents"`
}

func TestS3BlobstorePrefixList(t *testing.T) {
	for _, prefix := range []string{"", "opencloud/", "services/opencloud/", "cloud & files/照片/"} {
		t.Run(prefix, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Equal(t, "/prefix-test/", r.URL.Path)
				assert.Equal(t, "2", r.URL.Query().Get("list-type"))
				assert.Equal(t, prefix, r.URL.Query().Get("prefix"))
				objects := []prefixListObject{
					{Key: prefix + prefixTestPath},
					{Key: prefix},                         // prefix directory marker
					{Key: prefix + prefixTestSpace + "/"}, // space directory marker
					{Key: prefix + "not-a-blob"},
				}
				if prefix != "" {
					// Defend the namespace even if a server returns keys that do not
					// match the requested prefix, including a lookalike sibling.
					objects = append(objects, prefixListObject{Key: prefixTestPath}, prefixListObject{Key: prefix[:len(prefix)-1] + "-other/" + prefixTestPath})
				}
				w.Header().Set("Content-Type", "application/xml")
				assert.NoError(t, xml.NewEncoder(w).Encode(prefixListResult{Contents: objects}))
			}))
			defer server.Close()
			bs, err := blobstore.New(server.URL, "us-east-1", "prefix-test", "test-access-key", "test-secret-key", blobstore.Options{Prefix: prefix})
			require.NoError(t, err)
			nodes, err := bs.List()
			require.NoError(t, err)
			require.Len(t, nodes, 1)
			require.Equal(t, prefixTestSpace, nodes[0].SpaceID)
			require.Equal(t, prefixTestBlob, nodes[0].BlobID)
			require.Equal(t, prefix+prefixTestPath, bs.Path(nodes[0]))
			require.EqualValues(t, 1, requests.Load())
		})
	}
}

func TestS3BlobstorePrefixListPagination(t *testing.T) {
	const prefix = "services/opencloud/"
	const secondBlob = "11234567-89ab-cdef-0123-456789abcdef"
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		assert.Equal(t, prefix, r.URL.Query().Get("prefix"))
		result := prefixListResult{}
		switch r.URL.Query().Get("continuation-token") {
		case "":
			result.IsTruncated = true
			result.NextContinuationToken = "page-two"
			result.Contents = []prefixListObject{{Key: prefix + prefixTestPath}}
		case "page-two":
			result.Contents = []prefixListObject{{Key: prefix + prefixTestSpace + "/11/23/45/67/-89ab-cdef-0123-456789abcdef"}}
		default:
			t.Errorf("unexpected continuation token")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		assert.NoError(t, xml.NewEncoder(w).Encode(result))
	}))
	defer server.Close()
	bs, err := blobstore.New(server.URL, "us-east-1", "prefix-test", "test-access-key", "test-secret-key", blobstore.Options{Prefix: prefix})
	require.NoError(t, err)
	nodes, err := bs.List()
	require.NoError(t, err)
	require.Len(t, nodes, 2)
	require.Equal(t, prefixTestBlob, nodes[0].BlobID)
	require.Equal(t, secondBlob, nodes[1].BlobID)
	require.EqualValues(t, 2, requests.Load())
}

func TestS3BlobstorePrefixListError(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		assert.Equal(t, "opencloud/", r.URL.Query().Get("prefix"))
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		_, err := w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>Access Denied.</Message></Error>`))
		assert.NoError(t, err)
	}))
	defer server.Close()
	bs, err := blobstore.New(server.URL, "us-east-1", "prefix-test", "test-access-key", "test-secret-key", blobstore.Options{Prefix: "opencloud/"})
	require.NoError(t, err)
	nodes, err := bs.List()
	require.Error(t, err)
	require.Empty(t, nodes)
	require.EqualValues(t, 1, requests.Load(), "must not retry an unscoped listing")
}
