package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type result struct {
	Client  string  `json:"client"`
	Version string  `json:"version"`
	Task    string  `json:"task"`
	OK      bool    `json:"ok"`
	Error   *string `json:"error"`
}

func sdkVersion() string {
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range bi.Deps {
			if dep.Path == "github.com/aws/aws-sdk-go-v2/service/s3" {
				return fmt.Sprintf("aws-sdk-go-v2/%s (%s)", dep.Version, runtime.Version())
			}
		}
	}
	return "aws-sdk-go-v2 (" + runtime.Version() + ")"
}

func main() {
	endpoint := os.Getenv("AWANFS_ENDPOINT")
	accessKey := os.Getenv("AWANFS_ACCESS_KEY")
	secretKey := os.Getenv("AWANFS_SECRET_KEY")
	region := os.Getenv("AWANFS_REGION")
	if region == "" {
		region = "us-east-1"
	}
	bucket := os.Getenv("AWANFS_BUCKET")

	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")),
		config.WithRegion(region),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
	presigner := s3.NewPresignClient(client)

	singlePayload := []byte("hello-awanfs-compat")
	rangePayload := []byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	rangeExpected := []byte("ABCDEFGHIJ")
	const multipartSize = 20 * 1024 * 1024

	tasks := []struct {
		name string
		fn   func() error
	}{
		{"create_bucket", func() error {
			_, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
			return err
		}},
		{"put_single", func() error {
			_, err := client.PutObject(ctx, &s3.PutObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String("single.txt"),
				Body:   bytes.NewReader(singlePayload),
			})
			if err != nil {
				return err
			}
			out, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("single.txt")})
			if err != nil {
				return err
			}
			defer out.Body.Close()
			got, err := io.ReadAll(out.Body)
			if err != nil {
				return err
			}
			if !bytes.Equal(got, singlePayload) {
				return fmt.Errorf("single.txt mismatch")
			}
			return nil
		}},
		{"put_multipart_20mib", func() error {
			createOut, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
				Bucket: aws.String(bucket),
				Key:    aws.String("multipart.bin"),
			})
			if err != nil {
				return err
			}
			partBytes := bytes.Repeat([]byte("G"), 5*1024*1024)
			var parts []types.CompletedPart
			for i := int32(1); i <= 4; i++ {
				up, err := client.UploadPart(ctx, &s3.UploadPartInput{
					Bucket:     aws.String(bucket),
					Key:        aws.String("multipart.bin"),
					UploadId:   createOut.UploadId,
					PartNumber: aws.Int32(i),
					Body:       bytes.NewReader(partBytes),
				})
				if err != nil {
					return err
				}
				parts = append(parts, types.CompletedPart{PartNumber: aws.Int32(i), ETag: up.ETag})
			}
			_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
				Bucket:          aws.String(bucket),
				Key:             aws.String("multipart.bin"),
				UploadId:        createOut.UploadId,
				MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
			})
			if err != nil {
				return err
			}
			headOut, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String("multipart.bin")})
			if err != nil {
				return err
			}
			if aws.ToInt64(headOut.ContentLength) != multipartSize {
				return fmt.Errorf("unexpected ContentLength: %d", aws.ToInt64(headOut.ContentLength))
			}
			return nil
		}},
		{"get_range", func() error {
			putOut, err := client.PutObject(ctx, &s3.PutObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String("range.txt"),
				Body:   bytes.NewReader(rangePayload),
			})
			if err != nil {
				return err
			}
			out, err := client.GetObject(ctx, &s3.GetObjectInput{
				Bucket:  aws.String(bucket),
				Key:     aws.String("range.txt"),
				Range:   aws.String("bytes=10-19"),
				IfMatch: putOut.ETag,
			})
			if err != nil {
				return err
			}
			defer out.Body.Close()
			got, err := io.ReadAll(out.Body)
			if err != nil {
				return err
			}
			if !bytes.Equal(got, rangeExpected) {
				return fmt.Errorf("range mismatch: %q", got)
			}
			_, err = client.GetObject(ctx, &s3.GetObjectInput{
				Bucket:  aws.String(bucket),
				Key:     aws.String("range.txt"),
				Range:   aws.String("bytes=10-19"),
				IfMatch: aws.String("\"00000000000000000000000000000000\""),
			})
			if err == nil || (!strings.Contains(err.Error(), "PreconditionFailed") && !strings.Contains(err.Error(), "412")) {
				return fmt.Errorf("expected 412 PreconditionFailed on stale IfMatch, got %v", err)
			}
			preReq, err := presigner.PresignGetObject(ctx, &s3.GetObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String("range.txt"),
			}, s3.WithPresignExpires(5*time.Minute))
			if err != nil {
				return err
			}
			httpClient := &http.Client{Timeout: 30 * time.Second}
			reqMatch, err := http.NewRequestWithContext(ctx, http.MethodGet, preReq.URL, nil)
			if err != nil {
				return err
			}
			reqMatch.Header.Set("Range", "bytes=10-19")
			reqMatch.Header.Set("If-Range", aws.ToString(putOut.ETag))
			respMatch, err := httpClient.Do(reqMatch)
			if err != nil {
				return err
			}
			matchGot, err := io.ReadAll(respMatch.Body)
			respMatch.Body.Close()
			if err != nil {
				return err
			}
			if respMatch.StatusCode != http.StatusPartialContent || !bytes.Equal(matchGot, rangeExpected) {
				return fmt.Errorf("matching If-Range expected 206 + range slice, got %d (%q)", respMatch.StatusCode, matchGot)
			}
			reqStale, err := http.NewRequestWithContext(ctx, http.MethodGet, preReq.URL, nil)
			if err != nil {
				return err
			}
			reqStale.Header.Set("Range", "bytes=10-19")
			reqStale.Header.Set("If-Range", "\"00000000000000000000000000000000\"")
			respStale, err := httpClient.Do(reqStale)
			if err != nil {
				return err
			}
			fullGot, err := io.ReadAll(respStale.Body)
			respStale.Body.Close()
			if err != nil {
				return err
			}
			if respStale.StatusCode != http.StatusOK || !bytes.Equal(fullGot, rangePayload) {
				return fmt.Errorf("stale If-Range expected 200 + full object, got %d (len %d)", respStale.StatusCode, len(fullGot))
			}
			return nil
		}},
		{"head", func() error {
			out, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String("range.txt")})
			if err != nil {
				return err
			}
			if aws.ToInt64(out.ContentLength) != int64(len(rangePayload)) {
				return fmt.Errorf("head ContentLength mismatch: %d", aws.ToInt64(out.ContentLength))
			}
			return nil
		}},
		{"list_v2_prefix_delim", func() error {
			for _, k := range []string{"dir/a/1.txt", "dir/a/2.txt", "dir/b/1.txt", "dir/top.txt"} {
				_, err := client.PutObject(ctx, &s3.PutObjectInput{
					Bucket: aws.String(bucket),
					Key:    aws.String(k),
					Body:   bytes.NewReader(singlePayload),
				})
				if err != nil {
					return err
				}
			}
			out, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
				Bucket:    aws.String(bucket),
				Prefix:    aws.String("dir/"),
				Delimiter: aws.String("/"),
			})
			if err != nil {
				return err
			}
			var prefixes []string
			for _, cp := range out.CommonPrefixes {
				prefixes = append(prefixes, aws.ToString(cp.Prefix))
			}
			sort.Strings(prefixes)
			var keys []string
			for _, obj := range out.Contents {
				keys = append(keys, aws.ToString(obj.Key))
			}
			if len(prefixes) != 2 || prefixes[0] != "dir/a/" || prefixes[1] != "dir/b/" || len(keys) != 1 || keys[0] != "dir/top.txt" {
				return fmt.Errorf("unexpected list v2: prefixes=%v keys=%v", prefixes, keys)
			}
			return nil
		}},
		{"copy", func() error {
			_, err := client.CopyObject(ctx, &s3.CopyObjectInput{
				Bucket:     aws.String(bucket),
				Key:        aws.String("copied.txt"),
				CopySource: aws.String(bucket + "/single.txt"),
			})
			if err != nil {
				return err
			}
			out, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("copied.txt")})
			if err != nil {
				return err
			}
			defer out.Body.Close()
			got, err := io.ReadAll(out.Body)
			if err != nil {
				return err
			}
			if !bytes.Equal(got, singlePayload) {
				return fmt.Errorf("copied mismatch")
			}
			return nil
		}},
		{"tagging", func() error {
			_, err := client.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{
				Bucket: aws.String(bucket),
				Key:    aws.String("single.txt"),
				Tagging: &types.Tagging{TagSet: []types.Tag{
					{Key: aws.String("a"), Value: aws.String("1")},
					{Key: aws.String("b"), Value: aws.String("2")},
				}},
			})
			if err != nil {
				return err
			}
			got, err := client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String("single.txt")})
			if err != nil {
				return err
			}
			tags := map[string]string{}
			for _, t := range got.TagSet {
				tags[aws.ToString(t.Key)] = aws.ToString(t.Value)
			}
			if tags["a"] != "1" || tags["b"] != "2" || len(tags) != 2 {
				return fmt.Errorf("unexpected tags: %v", tags)
			}
			_, err = client.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String("single.txt")})
			return err
		}},
		{"presigned_get", func() error {
			req, err := presigner.PresignGetObject(ctx, &s3.GetObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String("single.txt"),
			}, s3.WithPresignExpires(5*time.Minute))
			if err != nil {
				return err
			}
			resp, err := (&http.Client{Timeout: 30 * time.Second}).Get(req.URL)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				return err
			}
			if resp.StatusCode != 200 {
				return fmt.Errorf("presigned GET HTTP %d: %s", resp.StatusCode, string(body))
			}
			if !bytes.Equal(body, singlePayload) {
				return fmt.Errorf("presigned payload mismatch")
			}
			return nil
		}},
		{"versioned_delete", func() error {
			_, err := client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
				Bucket:                  aws.String(bucket),
				VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
			})
			if err != nil {
				return err
			}
			p1, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("ver.txt"), Body: bytes.NewReader([]byte("v1"))})
			if err != nil {
				return err
			}
			p2, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("ver.txt"), Body: bytes.NewReader([]byte("v2"))})
			if err != nil {
				return err
			}
			d, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("ver.txt")})
			if err != nil {
				return err
			}
			if !aws.ToBool(d.DeleteMarker) {
				return fmt.Errorf("expected DeleteMarker=true")
			}
			if _, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("ver.txt")}); err == nil {
				return fmt.Errorf("plain GET after delete marker unexpectedly succeeded")
			} else if !strings.Contains(err.Error(), "NoSuchKey") && !strings.Contains(err.Error(), "404") {
				return fmt.Errorf("expected NoSuchKey/404 after delete marker, got: %v", err)
			}
			g2, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("ver.txt"), VersionId: p2.VersionId})
			if err != nil {
				return err
			}
			b2, _ := io.ReadAll(g2.Body)
			g2.Body.Close()
			if !bytes.Equal(b2, []byte("v2")) {
				return fmt.Errorf("v2 mismatch")
			}
			_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("ver.txt"), VersionId: p1.VersionId})
			return err
		}},
		{"delete_bucket", func() error {
			vers, err := client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket)})
			if err != nil {
				return err
			}
			for _, v := range vers.Versions {
				if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: v.Key, VersionId: v.VersionId}); err != nil {
					return err
				}
			}
			for _, dm := range vers.DeleteMarkers {
				if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: dm.Key, VersionId: dm.VersionId}); err != nil {
					return err
				}
			}
			_, err = client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
			return err
		}},
	}

	ver := sdkVersion()
	failed := 0
	for _, t := range tasks {
		err := t.fn()
		var errPtr *string
		if err != nil {
			failed++
			msg := err.Error()
			errPtr = &msg
		}
		line, _ := json.Marshal(result{
			Client:  "go-sdk",
			Version: ver,
			Task:    t.name,
			OK:      err == nil,
			Error:   errPtr,
		})
		fmt.Println(string(line))
	}
	if failed > 0 {
		os.Exit(1)
	}
}
