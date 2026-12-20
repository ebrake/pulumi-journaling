// Copyright 2019, Pulumi Corporation.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Modified by E Brake for pulumi-journaling: durable DIY journaling and recovery.

package diy

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // Azure Content-MD5 is a transport checksum, not a security primitive.
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	azureblob "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	azurecontainer "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/pulumi/pulumi/sdk/v3/go/common/util/logging"
	"gocloud.dev/blob"
)

// azureMinUploadBlockSize is the smallest block size azblob's UploadStream uses.
const azureMinUploadBlockSize = 1 << 20

// Bucket is a wrapper around an underlying gocloud blob.Bucket.  It ensures that we pass all paths
// to it normalized to forward-slash form like it requires.
type Bucket interface {
	Copy(ctx context.Context, dstKey, srcKey string, opts *blob.CopyOptions) (err error)
	Delete(ctx context.Context, key string) (err error)
	List(opts *blob.ListOptions) *blob.ListIterator
	SignedURL(ctx context.Context, key string, opts *blob.SignedURLOptions) (string, error)
	NewReader(ctx context.Context, key string, opts *blob.ReaderOptions) (*blob.Reader, error)
	ReadAll(ctx context.Context, key string) (_ []byte, err error)
	WriteAll(ctx context.Context, key string, p []byte, opts *blob.WriterOptions) (err error)
	Exists(ctx context.Context, key string) (bool, error)
}

// wrappedBucket encapsulates a true gocloud blob.Bucket, but ensures that all paths we send to it
// are appropriately normalized to use forward slashes as required by it.  Without this, we may use
// filepath.join which can make paths like `c:\temp\etc`.  gocloud's fileblob then converts those
// backslashes to the hex string __0x5c__, breaking things on windows completely.
type wrappedBucket struct {
	bucket *blob.Bucket
}

func retryOp(op func() error) error {
	var err error
	backoff := 20 * time.Millisecond
	for range 3 {
		err = op()
		if err == nil {
			return nil
		}
		time.Sleep(backoff)
		backoff *= 2
	}
	return err
}

func (b *wrappedBucket) Copy(ctx context.Context, dstKey, srcKey string, opts *blob.CopyOptions) (err error) {
	var optsCopy blob.CopyOptions
	if opts != nil {
		optsCopy = *opts
	}
	beforeCopy := optsCopy.BeforeCopy
	optsCopy.BeforeCopy = func(asFunc func(any) bool) error {
		var input *awss3.CopyObjectInput
		if asFunc(&input) {
			fixupS3CopySource(input)
		}
		if beforeCopy != nil {
			return beforeCopy(asFunc)
		}
		return nil
	}
	return b.bucket.Copy(ctx, filepath.ToSlash(dstKey), filepath.ToSlash(srcKey), &optsCopy)
}

// fixupS3CopySource rewrites the copy source gocloud.dev computes for S3
// CopyObject calls. gocloud.dev v0.46+ percent-encodes the whole
// "<bucket>/<key>" string, turning the "/" separators into "%2F". AWS accepts
// that form, but stricter S3-compatible servers such as NetApp StorageGRID
// reject it (https://github.com/pulumi/pulumi/issues/23478). Escape each path
// segment individually and keep literal "/" separators, which both AWS and
// S3-compatible servers accept.
func fixupS3CopySource(input *awss3.CopyObjectInput) {
	if input == nil || input.CopySource == nil {
		return
	}
	copySource, err := url.QueryUnescape(*input.CopySource)
	if err != nil {
		// Not the encoding we expected; leave the value alone.
		return
	}
	segments := strings.Split(copySource, "/")
	for i, segment := range segments {
		// PathEscape leaves "+" alone, but S3 servers decode the copy source
		// as URL-encoded where "+" can mean a space, so escape it explicitly.
		segments[i] = strings.ReplaceAll(url.PathEscape(segment), "+", "%2B")
	}
	escaped := strings.Join(segments, "/")
	input.CopySource = &escaped
}

func (b *wrappedBucket) Delete(ctx context.Context, key string) (err error) {
	return retryOp(func() error {
		return b.bucket.Delete(ctx, filepath.ToSlash(key))
	})
}

func (b *wrappedBucket) List(opts *blob.ListOptions) *blob.ListIterator {
	optsCopy := *opts
	optsCopy.Prefix = filepath.ToSlash(opts.Prefix)
	return b.bucket.List(&optsCopy)
}

func (b *wrappedBucket) SignedURL(ctx context.Context, key string, opts *blob.SignedURLOptions) (string, error) {
	return b.bucket.SignedURL(ctx, filepath.ToSlash(key), opts)
}

func (b *wrappedBucket) NewReader(ctx context.Context, key string, opts *blob.ReaderOptions) (*blob.Reader, error) {
	return b.bucket.NewReader(ctx, filepath.ToSlash(key), opts)
}

func (b *wrappedBucket) ReadAll(ctx context.Context, key string) (_ []byte, err error) {
	return b.bucket.ReadAll(ctx, filepath.ToSlash(key))
}

func (b *wrappedBucket) WriteAll(ctx context.Context, key string, p []byte, opts *blob.WriterOptions) (err error) {
	var client *azurecontainer.Client
	if !b.bucket.As(&client) {
		return b.bucket.WriteAll(ctx, filepath.ToSlash(key), p, opts)
	}
	var options blob.WriterOptions
	if opts != nil {
		options = *opts
	}
	sum := md5.Sum(p) //nolint:gosec // Azure Content-MD5 is a transport checksum, not a security primitive.
	if len(options.ContentMD5) != 0 && !bytes.Equal(options.ContentMD5, sum[:]) {
		return errors.New("Azure upload content does not match the supplied MD5")
	}
	// CDK's MD5 option disables driver.Upload, exposing azureblob's pipe-close race on errors.
	// Validate locally, then let Azure validate every transferred block with CRC64.
	options.ContentMD5 = nil
	if options.ContentType == "" {
		options.ContentType = http.DetectContentType(p)
	}
	before := options.BeforeWrite
	options.BeforeWrite = func(as func(any) bool) error {
		if before != nil {
			if err := before(as); err != nil {
				return err
			}
		}
		var upload *azblob.UploadStreamOptions
		if !as(&upload) {
			return errors.New("Azure upload options unavailable")
		}
		if upload.HTTPHeaders == nil {
			upload.HTTPHeaders = &azureblob.HTTPHeaders{}
		}
		upload.HTTPHeaders.BlobContentMD5 = sum[:]
		// UploadStream sends content smaller than one block as a single Put Blob, where Azure validates the MD5
		// and rejects a request that also carries a CRC64. Staged blocks carry no MD5, so validate them with CRC64.
		blockSize := max(upload.BlockSize, azureMinUploadBlockSize)
		if int64(len(p)) >= blockSize {
			upload.TransactionalValidation = azureblob.TransferValidationTypeComputeCRC64()
		}
		return nil
	}
	return b.bucket.Upload(ctx, filepath.ToSlash(key), bytes.NewReader(p), &options)
}

func (b *wrappedBucket) Exists(ctx context.Context, key string) (bool, error) {
	return b.bucket.Exists(ctx, filepath.ToSlash(key))
}

// listBucket returns a list of all files in the bucket within a given directory. go-cloud sorts the results by key
func listBucket(ctx context.Context, bucket Bucket, dir string) ([]*blob.ListObject, error) {
	bucketIter := bucket.List(&blob.ListOptions{
		Delimiter: "/",
		Prefix:    dir + "/",
	})

	files := []*blob.ListObject{}

	for {
		file, err := bucketIter.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("could not list bucket: %w", err)
		}
		files = append(files, file)
	}

	return files, nil
}

// objectName returns the filename of a ListObject (an object from a bucket).
func objectName(obj *blob.ListObject) string {
	// If obj.Key ends in "/" we want to trim that to get the name just before
	key := strings.TrimSuffix(obj.Key, "/")
	_, filename := path.Split(key)
	return filename
}

// removeAllByPrefix deletes all objects with a given prefix (i.e. filepath)
func removeAllByPrefix(ctx context.Context, bucket Bucket, dir string) error {
	files, err := listBucket(ctx, bucket, dir)
	if err != nil {
		return fmt.Errorf("unable to list bucket objects for removal: %w", err)
	}

	for _, file := range files {
		err = bucket.Delete(ctx, file.Key)
		if err != nil {
			logging.V(5).Infof("error deleting object: %v (%v) skipping", file.Key, err)
		}
	}

	return nil
}
