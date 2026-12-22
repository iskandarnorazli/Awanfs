package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type stepResult struct {
	Suite    string  `json:"suite"`
	Version  string  `json:"version"`
	Step     string  `json:"step"`
	OK       bool    `json:"ok"`
	ElapsedS float64 `json:"elapsed_s"`
	Error    *string `json:"error"`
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

func patternBytes(seed byte, size int) []byte {
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte((int(seed)*31 + i*17 + (i >> 8)) & 0xff)
	}
	return buf
}

func sha256B64(data []byte) string {
	sum := sha256.Sum256(data)
	return base64.StdEncoding.EncodeToString(sum[:])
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
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
	})
	presigner := s3.NewPresignClient(client)
	httpClient := &http.Client{Timeout: 60 * time.Second}

	steps := []struct {
		name string
		fn   func() error
	}{
		{"multipart_checksum_and_range", func() error {
			if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
				return err
			}
			part1 := patternBytes(11, 5*1024*1024)
			part2 := patternBytes(22, 5*1024*1024)
			part3 := patternBytes(33, 1*1024*1024)
			full := make([]byte, 0, len(part1)+len(part2)+len(part3))
			full = append(full, part1...)
			full = append(full, part2...)
			full = append(full, part3...)
			expectedHash := sha256.Sum256(full)

			key := "go-sdk/multipart-sha256.bin"
			createOut, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
				Bucket:            aws.String(bucket),
				Key:               aws.String(key),
				ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
			})
			if err != nil {
				return err
			}

			rawParts := [][]byte{part1, part2, part3}
			var completed []types.CompletedPart
			for idx, data := range rawParts {
				partNum := int32(idx + 1)
				ck := sha256B64(data)
				up, err := client.UploadPart(ctx, &s3.UploadPartInput{
					Bucket:            aws.String(bucket),
					Key:               aws.String(key),
					UploadId:          createOut.UploadId,
					PartNumber:        aws.Int32(partNum),
					Body:              bytes.NewReader(data),
					ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
					ChecksumSHA256:    aws.String(ck),
				})
				if err != nil {
					return err
				}
				completed = append(completed, types.CompletedPart{
					PartNumber:     aws.Int32(partNum),
					ETag:           up.ETag,
					ChecksumSHA256: aws.String(ck),
				})
			}

			if _, err := client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
				Bucket:          aws.String(bucket),
				Key:             aws.String(key),
				UploadId:        createOut.UploadId,
				MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
			}); err != nil {
				return err
			}

			out, err := client.GetObject(ctx, &s3.GetObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String(key),
			})
			if err != nil {
				return err
			}
			got, err := io.ReadAll(out.Body)
			out.Body.Close()
			if err != nil {
				return err
			}
			if sha256.Sum256(got) != expectedHash {
				return fmt.Errorf("multipart full-body SHA-256 mismatch")
			}

			start := 5*1024*1024 - 16
			end := 5*1024*1024 + 15
			rngOut, err := client.GetObject(ctx, &s3.GetObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String(key),
				Range:  aws.String(fmt.Sprintf("bytes=%d-%d", start, end)),
			})
			if err != nil {
				return err
			}
			rngBytes, err := io.ReadAll(rngOut.Body)
			rngOut.Body.Close()
			if err != nil {
				return err
			}
			if !bytes.Equal(rngBytes, full[start:end+1]) {
				return fmt.Errorf("cross-part-boundary range mismatch")
			}
			return nil
		}},
		{"presigned_put_and_get", func() error {
			key := "go-sdk/presigned-roundtrip.bin"
			payload := patternBytes(44, 128*1024)

			putPresign, err := presigner.PresignPutObject(ctx, &s3.PutObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String(key),
			}, s3.WithPresignExpires(5*time.Minute))
			if err != nil {
				return err
			}
			putReq, err := http.NewRequest(http.MethodPut, putPresign.URL, bytes.NewReader(payload))
			if err != nil {
				return err
			}
			for k, vals := range putPresign.SignedHeader {
				for _, v := range vals {
					putReq.Header.Add(k, v)
				}
			}
			putResp, err := httpClient.Do(putReq)
			if err != nil {
				return err
			}
			putBody, _ := io.ReadAll(putResp.Body)
			putResp.Body.Close()
			if putResp.StatusCode != http.StatusOK && putResp.StatusCode != http.StatusNoContent {
				return fmt.Errorf("presigned PUT HTTP %d: %s", putResp.StatusCode, string(putBody))
			}

			getPresign, err := presigner.PresignGetObject(ctx, &s3.GetObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String(key),
			}, s3.WithPresignExpires(5*time.Minute))
			if err != nil {
				return err
			}
			getResp, err := httpClient.Get(getPresign.URL)
			if err != nil {
				return err
			}
			got, err := io.ReadAll(getResp.Body)
			getResp.Body.Close()
			if err != nil {
				return err
			}
			if getResp.StatusCode != http.StatusOK {
				return fmt.Errorf("presigned GET HTTP %d", getResp.StatusCode)
			}
			if !bytes.Equal(got, payload) {
				return fmt.Errorf("presigned PUT/GET payload mismatch")
			}
			return nil
		}},
		{"checksum_single_and_negative_control", func() error {
			key := "go-sdk/checksum-single.bin"
			payload := patternBytes(55, 64*1024)
			ck := sha256B64(payload)

			if _, err := client.PutObject(ctx, &s3.PutObjectInput{
				Bucket:            aws.String(bucket),
				Key:               aws.String(key),
				Body:              bytes.NewReader(payload),
				ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
				ChecksumSHA256:    aws.String(ck),
			}); err != nil {
				return err
			}

			out, err := client.GetObject(ctx, &s3.GetObjectInput{
				Bucket:       aws.String(bucket),
				Key:          aws.String(key),
				ChecksumMode: types.ChecksumModeEnabled,
			})
			if err != nil {
				return err
			}
			got, err := io.ReadAll(out.Body)
			out.Body.Close()
			if err != nil {
				return err
			}
			if aws.ToString(out.ChecksumSHA256) != ck {
				return fmt.Errorf("ChecksumSHA256 mismatch: expected %s, got %q", ck, aws.ToString(out.ChecksumSHA256))
			}
			if !bytes.Equal(got, payload) {
				return fmt.Errorf("checksum single payload mismatch")
			}

			// Negative control: corrupted SHA-256 checksum must be rejected.
			badCk := sha256B64([]byte("wrong-content-for-go-negative-control"))
			if _, err := client.PutObject(ctx, &s3.PutObjectInput{
				Bucket:            aws.String(bucket),
				Key:               aws.String("go-sdk/checksum-bad.bin"),
				Body:              bytes.NewReader(payload),
				ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
				ChecksumSHA256:    aws.String(badCk),
			}); err == nil {
				return fmt.Errorf("negative control failed: AwanFS accepted a corrupted ChecksumSHA256")
			} else if !strings.Contains(err.Error(), "BadDigest") && !strings.Contains(err.Error(), "InvalidRequest") && !strings.Contains(err.Error(), "400") {
				return fmt.Errorf("expected 400 BadDigest for corrupted ChecksumSHA256, got: %v", err)
			}
			return nil
		}},
	}

	ver := sdkVersion()
	failed := 0
	for _, s := range steps {
		start := time.Now()
		err := s.fn()
		elapsed := time.Since(start).Seconds()
		var errPtr *string
		if err != nil {
			failed++
			msg := err.Error()
			errPtr = &msg
		}
		line, _ := json.Marshal(stepResult{
			Suite:    "go-sdk",
			Version:  ver,
			Step:     s.name,
			OK:       err == nil,
			ElapsedS: float64(int(elapsed*1000)) / 1000.0,
			Error:    errPtr,
		})
		fmt.Println(string(line))
	}
	if failed > 0 {
		os.Exit(1)
	}
}
