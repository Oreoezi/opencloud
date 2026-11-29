package command

import (
	"bytes"
	"context"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/opencloud-eu/opencloud/services/storage-users/pkg/config"
	s3bs "github.com/opencloud-eu/reva/v3/pkg/storage/fs/decomposeds3/blobstore"
	"github.com/opencloud-eu/reva/v3/pkg/storage/pkg/decomposedfs/node"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestS3BlobstorePrefixIntegration uses only buckets it creates with random
// names. It is opt-in so normal unit tests need neither containers nor S3.
func TestS3BlobstorePrefixIntegration(t *testing.T) {
	endpoint := os.Getenv("OPENCLOUD_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set OPENCLOUD_TEST_S3_ENDPOINT, OPENCLOUD_TEST_S3_ACCESS_KEY and OPENCLOUD_TEST_S3_SECRET_KEY to test against S3")
	}
	accessKey := os.Getenv("OPENCLOUD_TEST_S3_ACCESS_KEY")
	secretKey := os.Getenv("OPENCLOUD_TEST_S3_SECRET_KEY")
	require.NotEmpty(t, accessKey)
	require.NotEmpty(t, secretKey)
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	client, err := minio.New(u.Host, &minio.Options{
		Region: "us-east-1", Secure: u.Scheme != "http",
		Creds: credentials.NewStaticV4(accessKey, secretKey, ""),
	})
	require.NoError(t, err)

	for _, prefix := range []string{"", "opencloud", "opencloud/", "services/opencloud/", "cloud & files/照片/"} {
		t.Run(prefix, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			bucket := "oc-prefix-test-" + uuid.New().String()
			require.NoError(t, client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}))
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				for object := range client.ListObjects(cleanupCtx, bucket, minio.ListObjectsOptions{Recursive: true}) {
					if assert.NoError(t, object.Err) {
						assert.NoError(t, client.RemoveObject(cleanupCtx, bucket, object.Key, minio.RemoveObjectOptions{}))
					}
				}
				assert.NoError(t, client.RemoveBucket(cleanupCtx, bucket))
			})
			cfg := &config.Config{Driver: "decomposeds3", Drivers: config.Drivers{DecomposedS3: config.DecomposedS3Driver{
				Endpoint: endpoint, Region: "us-east-1", Bucket: bucket,
				AccessKey: accessKey, SecretKey: secretKey, Prefix: prefix,
				SendContentMd5: true, NumThreads: 4, PartSize: 5 * 1024 * 1024,
			}}}
			backend, err := initBlobstore(cfg)
			require.NoError(t, err)
			bs := backend.(*s3bs.Blobstore)
			require.NoError(t, runBlobstoreRoundTrip(bs, 64))

			payload := []byte("file upload inside the configured prefix\n")
			streamPayload := bytes.Repeat([]byte("01234567"), 6*1024*1024/8)
			n := &node.Node{BaseNode: node.BaseNode{SpaceID: uuid.New().String()}, BlobID: uuid.New().String(), Blobsize: int64(len(payload))}
			streamNode := &node.Node{BaseNode: node.BaseNode{SpaceID: n.SpaceID}, BlobID: uuid.New().String(), Blobsize: int64(len(streamPayload))}
			normalized := strings.TrimSuffix(prefix, "/")
			if normalized != "" {
				normalized += "/"
			}
			require.True(t, strings.HasPrefix(bs.Path(n), normalized+n.SpaceID+"/"))
			relativePath := strings.TrimPrefix(bs.Path(n), normalized)

			// Identical blob IDs outside the namespace must neither be read nor
			// deleted, including when the prefixed object is absent.
			sentinels := []string{}
			if prefix != "" {
				sentinels = []string{relativePath, strings.TrimSuffix(prefix, "/") + "-other/" + relativePath, "another-service/config.txt"}
				for _, key := range sentinels {
					_, err := client.PutObject(ctx, bucket, key, bytes.NewReader(payload), int64(len(payload)), minio.PutObjectOptions{DisableMultipart: true})
					require.NoError(t, err)
				}
				_, err := bs.Download(n)
				require.Error(t, err, "must not fall back to the existing root-level object")
			}

			source := filepath.Join(t.TempDir(), "blob")
			require.NoError(t, os.WriteFile(source, payload, 0600))
			require.NoError(t, bs.Upload(n, source, ""))
			// Unknown-length input exercises multipart streaming as well as the
			// file-backed upload API above.
			require.NoError(t, bs.UploadFromReader(streamNode, bytes.NewReader(streamPayload), -1))
			for _, item := range []struct {
				n    *node.Node
				data []byte
			}{{n, payload}, {streamNode, streamPayload}} {
				rc, err := bs.Download(item.n)
				require.NoError(t, err)
				actual, readErr := io.ReadAll(rc)
				closeErr := rc.Close()
				require.NoError(t, readErr)
				require.NoError(t, closeErr)
				require.Equal(t, item.data, actual)
			}

			var keys []string
			for object := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true}) {
				require.NoError(t, object.Err)
				keys = append(keys, object.Key)
			}
			require.ElementsMatch(t, append(append([]string{}, sentinels...), bs.Path(n), bs.Path(streamNode)), keys)
			listed, err := bs.List()
			require.NoError(t, err)
			require.Len(t, listed, 2)
			var blobIDs []string
			for _, listedNode := range listed {
				require.Equal(t, n.SpaceID, listedNode.SpaceID)
				blobIDs = append(blobIDs, listedNode.BlobID)
				// Maintenance code deletes nodes returned by List, so verify these
				// reconstruct the prefixed key rather than a root-level key.
				require.NoError(t, bs.Delete(listedNode))
			}
			require.ElementsMatch(t, []string{n.BlobID, streamNode.BlobID}, blobIDs)
			listed, err = bs.List()
			require.NoError(t, err)
			require.Empty(t, listed)
			_, err = bs.Download(n)
			require.Error(t, err, "deleted prefixed blobs must not fall back to the bucket root")
			if prefix == "services/opencloud/" {
				t.Run("pagination", func(t *testing.T) {
					// Exceed S3's default 1000-object page size and ensure every
					// reconstructed node still refers to the scoped namespace.
					const count = 1001
					expected := make(map[string]bool, count)
					for range count {
						pageNode := &node.Node{BaseNode: node.BaseNode{SpaceID: n.SpaceID}, BlobID: uuid.New().String(), Blobsize: int64(len(payload))}
						expected[pageNode.BlobID] = true
						require.NoError(t, bs.UploadFromReader(pageNode, bytes.NewReader(payload), int64(len(payload))))
					}
					listed, err := bs.List()
					require.NoError(t, err)
					require.Len(t, listed, count)
					for _, listedNode := range listed {
						require.Equal(t, n.SpaceID, listedNode.SpaceID)
						require.True(t, expected[listedNode.BlobID], "unexpected or duplicate blob %q", listedNode.BlobID)
						delete(expected, listedNode.BlobID)
						require.NoError(t, bs.Delete(listedNode))
					}
					require.Empty(t, expected)
				})
			}
			for _, key := range sentinels {
				rc, err := client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
				require.NoError(t, err)
				actual, readErr := io.ReadAll(rc)
				closeErr := rc.Close()
				require.NoError(t, readErr)
				require.NoError(t, closeErr)
				require.Equal(t, payload, actual, "unrelated key %q changed", key)
			}
		})
	}
}
