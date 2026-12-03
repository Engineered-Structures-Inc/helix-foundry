// Package objectstore runs Foundry's object storage on Azure Blob Storage.
//
// The storage packages (document, snapshot, local) are written against the S3
// client's operations and types. Azure keeps those names and types, so they run
// on either store unchanged: a bucket is a container, and a presigned PUT is a
// shared access signature (SAS) on one blob.
package objectstore

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// defaultExpiry is a presigned upload's lifetime when the caller names none.
const defaultExpiry = 15 * time.Minute

// Azure is the object store on one storage account. Its methods take and return
// the S3 client's types, so it satisfies the storage packages' interfaces.
type Azure struct {
	account string
	key     *azblob.SharedKeyCredential
	client  *azblob.Client
	base    string
	now     func() time.Time
}

// NewAzure is the store on account, signed with its key. endpoint is the blob
// service's URL, empty for the public cloud; tests point it at a local emulator.
func NewAzure(account, key, endpoint string) (*Azure, error) {
	cred, err := azblob.NewSharedKeyCredential(account, key)
	if err != nil {
		return nil, fmt.Errorf("azure blob storage key: %w", err)
	}
	if endpoint == "" {
		endpoint = "https://" + account + ".blob.core.windows.net"
	}
	client, err := azblob.NewClientWithSharedKeyCredential(endpoint, cred, nil)
	if err != nil {
		return nil, fmt.Errorf("azure blob storage client: %w", err)
	}
	return &Azure{account: account, key: cred, client: client, base: strings.TrimSuffix(endpoint, "/"), now: time.Now}, nil
}

// PutObject uploads body as one block blob. The S3 checksum is not checked here:
// Foundry reads the object back and checks its SHA-256 (document.Store.Verify).
func (a *Azure) PutObject(ctx context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	opts := &azblob.UploadStreamOptions{}
	if in.ContentType != nil {
		opts.HTTPHeaders = &blob.HTTPHeaders{BlobContentType: in.ContentType}
	}
	if _, err := a.client.UploadStream(ctx, aws.ToString(in.Bucket), aws.ToString(in.Key), in.Body, opts); err != nil {
		return nil, fmt.Errorf("put %s/%s: %w", aws.ToString(in.Bucket), aws.ToString(in.Key), err)
	}
	return &s3.PutObjectOutput{}, nil
}

// GetObject opens a blob. A missing blob is the S3 NoSuchKey error, which the
// storage packages already treat as "not there".
func (a *Azure) GetObject(ctx context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	resp, err := a.client.DownloadStream(ctx, aws.ToString(in.Bucket), aws.ToString(in.Key), nil)
	if bloberror.HasCode(err, bloberror.BlobNotFound, bloberror.ContainerNotFound) {
		return nil, &s3types.NoSuchKey{}
	}
	if err != nil {
		return nil, fmt.Errorf("get %s/%s: %w", aws.ToString(in.Bucket), aws.ToString(in.Key), err)
	}
	out := &s3.GetObjectOutput{Body: resp.Body, ContentType: resp.ContentType, ContentLength: resp.ContentLength}
	return out, nil
}

// DeleteObject removes a blob. Deleting a blob that is already gone is not an error.
func (a *Azure) DeleteObject(ctx context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	_, err := a.client.DeleteBlob(ctx, aws.ToString(in.Bucket), aws.ToString(in.Key), nil)
	if err != nil && !bloberror.HasCode(err, bloberror.BlobNotFound) {
		return nil, fmt.Errorf("delete %s/%s: %w", aws.ToString(in.Bucket), aws.ToString(in.Key), err)
	}
	return &s3.DeleteObjectOutput{}, nil
}

// DeleteObjects removes each named blob, one request per blob.
func (a *Azure) DeleteObjects(ctx context.Context, in *s3.DeleteObjectsInput, _ ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error) {
	out := &s3.DeleteObjectsOutput{}
	if in.Delete == nil {
		return out, nil
	}
	for _, id := range in.Delete.Objects {
		if _, err := a.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: in.Bucket, Key: id.Key}); err != nil {
			return nil, err
		}
		out.Deleted = append(out.Deleted, s3types.DeletedObject{Key: id.Key})
	}
	return out, nil
}

// ListObjectsV2 lists one page of blobs under a prefix. The continuation token is
// the service's marker, so a caller pages as it would with S3.
func (a *Azure) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	opts := &azblob.ListBlobsFlatOptions{Prefix: in.Prefix}
	if in.ContinuationToken != nil {
		opts.Marker = in.ContinuationToken
	}
	if in.MaxKeys != nil {
		limit := *in.MaxKeys
		opts.MaxResults = &limit
	}
	pager := a.client.NewListBlobsFlatPager(aws.ToString(in.Bucket), opts)
	page, err := pager.NextPage(ctx)
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", aws.ToString(in.Bucket), err)
	}
	out := &s3.ListObjectsV2Output{}
	for _, item := range page.Segment.BlobItems {
		obj := s3types.Object{Key: item.Name}
		if item.Properties != nil {
			if item.Properties.ETag != nil {
				obj.ETag = aws.String(string(*item.Properties.ETag))
			}
			obj.LastModified = item.Properties.LastModified
			if item.Properties.ContentLength != nil {
				obj.Size = item.Properties.ContentLength
			}
		}
		out.Contents = append(out.Contents, obj)
	}
	if page.NextMarker != nil && *page.NextMarker != "" {
		out.IsTruncated = aws.Bool(true)
		out.NextContinuationToken = page.NextMarker
	}
	return out, nil
}

// CreateBucket makes the container. An existing container is the S3 "already
// owned" error, which local.CreateBucket accepts.
func (a *Azure) CreateBucket(ctx context.Context, in *s3.CreateBucketInput, _ ...func(*s3.Options)) (*s3.CreateBucketOutput, error) {
	_, err := a.client.CreateContainer(ctx, aws.ToString(in.Bucket), nil)
	if bloberror.HasCode(err, bloberror.ContainerAlreadyExists) {
		return nil, &s3types.BucketAlreadyOwnedByYou{}
	}
	if err != nil {
		return nil, fmt.Errorf("create container %s: %w", aws.ToString(in.Bucket), err)
	}
	return &s3.CreateBucketOutput{}, nil
}

// PresignPutObject signs a PUT of one blob with a SAS valid for the given time.
// The headers name what the request must send: the block-blob type Azure
// requires, and the declared content type.
func (a *Azure) PresignPutObject(_ context.Context, in *s3.PutObjectInput, opts ...func(*s3.PresignOptions)) (*v4.PresignedHTTPRequest, error) {
	var o s3.PresignOptions
	for _, opt := range opts {
		opt(&o)
	}
	expires := o.Expires
	if expires <= 0 {
		expires = defaultExpiry
	}
	bucket, key := aws.ToString(in.Bucket), aws.ToString(in.Key)
	// The SAS library writes times as given, with a Z suffix: sign in UTC.
	now := a.now().UTC()
	perms := sas.BlobPermissions{Create: true, Write: true}
	// Only HTTPS is allowed for the public cloud. A local emulator is plain HTTP.
	protocol := sas.ProtocolHTTPS
	if strings.HasPrefix(a.base, "http://") {
		protocol = sas.ProtocolHTTPSandHTTP
	}
	query, err := sas.BlobSignatureValues{
		Protocol:      protocol,
		StartTime:     now.Add(-5 * time.Minute),
		ExpiryTime:    now.Add(expires),
		Permissions:   perms.String(),
		ContainerName: bucket,
		BlobName:      key,
	}.SignWithSharedKey(a.key)
	if err != nil {
		return nil, fmt.Errorf("sign upload of %s/%s: %w", bucket, key, err)
	}
	header := http.Header{}
	header.Set("X-Ms-Blob-Type", "BlockBlob")
	if in.ContentType != nil {
		header.Set("Content-Type", aws.ToString(in.ContentType))
	}
	return &v4.PresignedHTTPRequest{
		URL:          a.blobURL(bucket, key) + "?" + query.Encode(),
		Method:       http.MethodPut,
		SignedHeader: header,
	}, nil
}

// blobURL is the address of one blob: each key segment escaped, so a key with
// slashes stays one path.
func (a *Azure) blobURL(container, key string) string {
	segments := []string{url.PathEscape(container)}
	for _, seg := range strings.Split(key, "/") {
		segments = append(segments, url.PathEscape(seg))
	}
	return a.base + "/" + strings.Join(segments, "/")
}
