package objectstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/helixdb/helix-foundry/backend/document"
)

// The Azurite emulator's public development account. Tests run against it, or
// against AZURE_BLOB_TEST_ENDPOINT when that is set; without a reachable service
// they are skipped.
const (
	emulatorAccount = "devstoreaccount1"
	emulatorKey     = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)

// testStore is a store on a fresh container, or skips when no blob service answers.
func testStore(t *testing.T) (*Azure, string) {
	t.Helper()
	endpoint := os.Getenv("AZURE_BLOB_TEST_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:10000/" + emulatorAccount
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", u.Host, time.Second)
	if err != nil {
		t.Skipf("no blob service at %s: %v", u.Host, err)
	}
	_ = conn.Close()
	store, err := NewAzure(emulatorAccount, emulatorKey, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	bucket := fmt.Sprintf("test-%d", time.Now().UnixNano())
	if _, err := store.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("create container: %v", err)
	}
	return store, bucket
}

func TestAzurePutGetRoundTrip(t *testing.T) {
	ctx := context.Background()
	store, bucket := testStore(t)
	_, err := store.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("a/b c.txt"), Body: strings.NewReader("hello"),
		ContentType: aws.String("text/plain"),
	})
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	out, err := store.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("a/b c.txt")})
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	defer out.Body.Close()
	body, _ := io.ReadAll(out.Body)
	if string(body) != "hello" {
		t.Errorf("body = %q, want hello", body)
	}
	if aws.ToString(out.ContentType) != "text/plain" {
		t.Errorf("content type = %q, want text/plain", aws.ToString(out.ContentType))
	}
}

func TestAzureMissingObjectIsNoSuchKey(t *testing.T) {
	store, bucket := testStore(t)
	_, err := store.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("absent")})
	var noKey *s3types.NoSuchKey
	if !errors.As(err, &noKey) {
		t.Fatalf("GetObject error = %v, want NoSuchKey", err)
	}
}

func TestAzureListDeleteAndPrefix(t *testing.T) {
	ctx := context.Background()
	store, bucket := testStore(t)
	for _, key := range []string{"p/1", "p/2", "q/3"} {
		if _, err := store.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("x")}); err != nil {
			t.Fatal(err)
		}
	}
	list, err := store.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("p/")})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Contents) != 2 {
		t.Fatalf("listed %d under p/, want 2", len(list.Contents))
	}
	var ids []s3types.ObjectIdentifier
	for _, o := range list.Contents {
		ids = append(ids, s3types.ObjectIdentifier{Key: o.Key})
	}
	if _, err := store.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &s3types.Delete{Objects: ids}}); err != nil {
		t.Fatal(err)
	}
	list, err = store.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("p/")})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Contents) != 0 {
		t.Errorf("after delete, %d still under p/", len(list.Contents))
	}
}

func TestAzureCreateBucketTwiceIsAlreadyOwned(t *testing.T) {
	store, bucket := testStore(t)
	_, err := store.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	var owned *s3types.BucketAlreadyOwnedByYou
	if !errors.As(err, &owned) {
		t.Fatalf("second CreateBucket error = %v, want BucketAlreadyOwnedByYou", err)
	}
}

// uploadWith sends body to a presigned request the way the browser does.
func uploadWith(t *testing.T, req *http.Request, body []byte) {
	t.Helper()
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(resp.Body)
		t.Fatalf("upload status %s: %s", resp.Status, msg)
	}
}

func TestAzurePresignedUploadIsReadBack(t *testing.T) {
	ctx := context.Background()
	store, bucket := testStore(t)
	signed, err := store.PresignPutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("up/file.csv"), ContentType: aws.String("text/csv"),
	}, func(o *s3.PresignOptions) { o.Expires = 5 * time.Minute })
	if err != nil {
		t.Fatalf("PresignPutObject: %v", err)
	}
	req, err := http.NewRequest(signed.Method, signed.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, values := range signed.SignedHeader {
		req.Header[name] = values
	}
	uploadWith(t, req, []byte("a,b\n1,2\n"))
	out, err := store.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("up/file.csv")})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	if body, _ := io.ReadAll(out.Body); string(body) != "a,b\n1,2\n" {
		t.Errorf("read back %q", body)
	}
}

// The document path end to end: the same calls the upload API makes.
func TestAzureDocumentUploadVerifies(t *testing.T) {
	ctx := context.Background()
	store, bucket := testStore(t)
	payload := []byte("# Contract\n\nThe supplier is Acme.\n")
	sum := sha256.Sum256(payload)
	docs := document.NewWith(store, store, bucket)
	d := document.Declared{Size: int64(len(payload)), MediaType: "text/markdown", SHA256: hex.EncodeToString(sum[:])}
	upload, err := docs.PresignPut(ctx, "documents/contract.md", d, 10*time.Minute)
	if err != nil {
		t.Fatalf("PresignPut: %v", err)
	}
	req, err := http.NewRequest(upload.Method, upload.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range upload.Headers {
		req.Header.Set(name, value)
	}
	uploadWith(t, req, payload)
	if err := docs.Verify(ctx, "documents/contract.md", d); err != nil {
		t.Fatalf("Verify after upload: %v", err)
	}
}
