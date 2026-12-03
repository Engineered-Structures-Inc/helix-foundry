package objectstore

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/helixdb/helix-foundry/backend/config"
)

// API is the object store's operations, with the S3 client's signatures. Both
// *s3.Client and *Azure satisfy it.
type API interface {
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	DeleteObject(context.Context, *s3.DeleteObjectInput, ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	DeleteObjects(context.Context, *s3.DeleteObjectsInput, ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	CreateBucket(context.Context, *s3.CreateBucketInput, ...func(*s3.Options)) (*s3.CreateBucketOutput, error)
}

// Presigner signs the upload URLs the browser PUTs to. An S3 presign client and
// *Azure both satisfy it.
type Presigner interface {
	PresignPutObject(context.Context, *s3.PutObjectInput, ...func(*s3.PresignOptions)) (*v4.PresignedHTTPRequest, error)
}

// Open is the object store the config names. The S3 driver uses s3Cfg, the
// AWS config the S3 endpoint is set on; the Azure driver ignores it.
func Open(s3Cfg aws.Config, c config.ObjectStoreConfig) (API, Presigner, error) {
	switch c.Driver {
	case "", "s3":
		client := s3.NewFromConfig(s3Cfg)
		return client, s3.NewPresignClient(client), nil
	case "azure_blob":
		store, err := NewAzure(c.Azure.Account, c.Azure.AccountKey, c.Azure.Endpoint)
		if err != nil {
			return nil, nil, fmt.Errorf("open azure_blob store: %w", err)
		}
		return store, store, nil
	}
	return nil, nil, fmt.Errorf("unknown object store driver %q", c.Driver)
}
