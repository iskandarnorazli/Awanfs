package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

type Result struct {
	Mode       string  `json:"mode"`
	Count      int     `json:"count"`
	Size       int     `json:"size"`
	Concurrency int    `json:"concurrency"`
	Order      string  `json:"order"`
	WallS      float64 `json:"wall_s"`
	OpsS       float64 `json:"ops_s"`
	MibS       float64 `json:"mib_s"`
	P50Ms      float64 `json:"p50_ms"`
	P95Ms      float64 `json:"p95_ms"`
	P99Ms      float64 `json:"p99_ms"`
	Errors     int     `json:"errors"`
	FirstError string  `json:"first_error,omitempty"`
}

func hmacSHA256(key []byte, msg string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(msg))
	return mac.Sum(nil)
}

func signSigV4(req *http.Request, host, uri, accessKey, secretKey, region string) {
	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	payloadHash := "UNSIGNED-PAYLOAD"

	req.Header.Set("Host", host)
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", payloadHash)

	canonicalHeaders := fmt.Sprintf("host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n", host, payloadHash, amzDate)
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	canonicalRequest := strings.Join([]string{
		req.Method,
		uri,
		"",
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	sum := sha256.Sum256([]byte(canonicalRequest))
	scope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hex.EncodeToString(sum[:]),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, "s3")
	kSigning := hmacSHA256(kService, "aws4_request")
	sig := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, scope, signedHeaders, sig,
	))
}

func pct(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(q * float64(len(sorted)))
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func main() {
	mode := flag.String("mode", "get", "put or get")
	host := flag.String("host", "127.0.0.1:9000", "host:port")
	bucket := flag.String("bucket", "core-scaling-bench", "bucket name")
	prefix := flag.String("prefix", "cold/", "key prefix")
	count := flag.Int("count", 1000, "number of distinct keys")
	size := flag.Int("size", 4096, "object size in bytes")
	conc := flag.Int("concurrency", 64, "concurrent worker goroutines")
	order := flag.String("order", "rand", "seq or rand")
	seed := flag.Int64("seed", 42, "RNG seed for payload and rand order")
	accessKey := flag.String("access-key", "", "optional AWS access key")
	secretKey := flag.String("secret-key", "", "optional AWS secret key")
	region := flag.String("region", "us-east-1", "AWS region")
	flag.Parse()

	if *mode != "put" && *mode != "get" {
		fmt.Fprintf(os.Stderr, "invalid mode %q\n", *mode)
		os.Exit(2)
	}

	keys := make([]string, *count)
	for i := 0; i < *count; i++ {
		keys[i] = fmt.Sprintf("%s%06d", *prefix, i)
	}
	if *order == "rand" {
		rng := rand.New(rand.NewSource(*seed))
		rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	}

	var payload []byte
	if *mode == "put" {
		payload = make([]byte, *size)
		prng := rand.New(rand.NewSource(*seed))
		prng.Read(payload)
	}

	tr := &http.Transport{
		MaxIdleConns:        *conc * 2,
		MaxIdleConnsPerHost: *conc * 2,
		MaxConnsPerHost:     *conc,
		DisableCompression:  true,
		IdleConnTimeout:     90 * time.Second,
	}
	client := &http.Client{Transport: tr, Timeout: 120 * time.Second}

	ch := make(chan string, *conc*4)
	var mu sync.Mutex
	lat := make([]float64, 0, *count)
	errCount := 0
	firstErr := ""

	tStart := time.Now()
	var wg sync.WaitGroup
	method := "GET"
	if *mode == "put" {
		method = "PUT"
	}

	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 64*1024)
			for k := range ch {
				uri := fmt.Sprintf("/%s/%s", *bucket, k)
				url := fmt.Sprintf("http://%s%s", *host, uri)
				var bodyReader io.Reader
				if *mode == "put" {
					bodyReader = bytes.NewReader(payload)
				}
				req, err := http.NewRequest(method, url, bodyReader)
				if err != nil {
					mu.Lock()
					errCount++
					if firstErr == "" {
						firstErr = err.Error()
					}
					mu.Unlock()
					continue
				}
				if *mode == "put" {
					req.ContentLength = int64(*size)
				}
				if *accessKey != "" && *secretKey != "" {
					signSigV4(req, *host, uri, *accessKey, *secretKey, *region)
				}
				t0 := time.Now()
				resp, err := client.Do(req)
				if err != nil {
					mu.Lock()
					errCount++
					if firstErr == "" {
						firstErr = fmt.Sprintf("%s %s: %v", method, k, err)
					}
					mu.Unlock()
					continue
				}
				var n int64
				n, readErr := io.CopyBuffer(io.Discard, resp.Body, buf)
				resp.Body.Close()
				dtMs := float64(time.Since(t0).Nanoseconds()) / 1e6
				if readErr != nil || resp.StatusCode != 200 || (*mode == "get" && n != int64(*size)) {
					mu.Lock()
					errCount++
					if firstErr == "" {
						firstErr = fmt.Sprintf("%s %s: status=%d bytes=%d err=%v", method, k, resp.StatusCode, n, readErr)
					}
					mu.Unlock()
					continue
				}
				mu.Lock()
				lat = append(lat, dtMs)
				mu.Unlock()
			}
		}()
	}

	for _, k := range keys {
		ch <- k
	}
	close(ch)
	wg.Wait()
	wall := time.Since(tStart).Seconds()

	sort.Float64s(lat)
	okCount := len(lat)
	ops := 0.0
	mib := 0.0
	if wall > 0 && okCount > 0 {
		ops = float64(okCount) / wall
		mib = ops * float64(*size) / (1024.0 * 1024.0)
	}

	res := Result{
		Mode:        *mode,
		Count:       *count,
		Size:        *size,
		Concurrency: *conc,
		Order:       *order,
		WallS:       wall,
		OpsS:        ops,
		MibS:        mib,
		P50Ms:       pct(lat, 0.50),
		P95Ms:       pct(lat, 0.95),
		P99Ms:       pct(lat, 0.99),
		Errors:      errCount,
		FirstError:  firstErr,
	}
	enc := json.NewEncoder(os.Stdout)
	_ = enc.Encode(res)
	if errCount > 0 {
		os.Exit(1)
	}
}
