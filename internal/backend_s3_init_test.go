package internal

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go/aws/session"
	. "github.com/voyvodov/goofys/api/common"
)

// Keep startup's background multipart cleanup separate from bucket validation.
type s3InitTestBackend struct{ *S3Backend }

func (*s3InitTestBackend) MultipartExpire(*MultipartExpireInput) (*MultipartExpireOutput, error) {
	return &MultipartExpireOutput{}, nil
}

func TestS3InitializationValidatesBucket(t *testing.T) {
	for _, regionSet := range []bool{false, true} {
		for _, tc := range []struct {
			name       string
			mount      string
			headStatus int
			wantFS     bool
		}{
			{"existing bucket", "bucket", http.StatusOK, true},
			{"existing bucket with absent prefix", "bucket:prefix/absent", http.StatusOK, true},
			{"missing bucket", "bucket", http.StatusNotFound, false},
			{"missing bucket with prefix", "bucket:prefix", http.StatusNotFound, false},
			{"access denied", "bucket:prefix", http.StatusForbidden, false},
		} {
			t.Run(fmt.Sprintf("%s/regionSet=%t", tc.name, regionSet), func(t *testing.T) {
				var bucketHeads atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.Method == http.MethodHead && r.URL.Path == "/bucket":
						w.Header().Set("X-Amz-Bucket-Region", "us-east-1")
						w.Header().Set("Server", "AmazonS3")
						if r.Header.Get("Authorization") == "" {
							// A region header can accompany an error and causes
							// discovery to defer validation to the signed probe.
							w.WriteHeader(http.StatusForbidden)
						} else {
							bucketHeads.Add(1)
							w.WriteHeader(tc.headStatus)
						}
					default:
						t.Errorf("unexpected startup request (only bucket HEAD allowed): %s %s", r.Method, r.URL)
						w.WriteHeader(http.StatusBadRequest)
					}
				}))
				defer server.Close()
				config := &S3Config{
					Region: "us-east-1", RegionSet: regionSet,
					AccessKey: "test", SecretKey: "test",
					Session: session.Must(session.NewSession()),
				}
				flags := &FlagStorage{Endpoint: server.URL}
				backend, err := NewS3("bucket", flags, config)
				if err != nil {
					t.Fatal(err)
				}
				// Initialization must fail before the API can call MountServer.
				fs := newGoofys(context.Background(), tc.mount, flags,
					func(string, *FlagStorage) (StorageBackend, error) {
						return &s3InitTestBackend{backend}, nil
					})
				if fs != nil {
					defer fs.Destroy()
				}
				if (fs != nil) != tc.wantFS {
					t.Errorf("initialized filesystem = %t; want %t", fs != nil, tc.wantFS)
				}
				wantHeads := int32(1)
				if regionSet && tc.headStatus == http.StatusForbidden {
					// Preserve the existing S3-compatible v2 signing fallback.
					wantHeads = 2
				}
				if bucketHeads.Load() != wantHeads {
					t.Errorf("bucket HEADs=%d; want %d", bucketHeads.Load(), wantHeads)
				}
			})
		}
	}
}
