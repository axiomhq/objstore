package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyendpoints "github.com/aws/smithy-go/endpoints"

	"github.com/axiomhq/objstore"
)

// fakeS3 serves canned S3 responses so the backend's error and paging
// mapping is testable without MinIO. Each handler sees the raw request.
func fakeS3(t *testing.T, handler http.HandlerFunc) *Backend {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s, err := New(ctx, Config{Endpoint: srv.URL, Bucket: "b", AWS: &aws.Config{
		Region: "us-east-1", HTTPClient: srv.Client(),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestS3InjectedAWSConfig(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if auth := r.Header.Get("Authorization"); !strings.Contains(auth, "Credential=injected/") || !strings.Contains(auth, "/eu-west-1/s3/") {
			t.Error("request did not use injected credentials and region")
		}
		if r.URL.Path != "/b/k" {
			t.Errorf("path = %q, want /b/k", r.URL.Path)
		}
		fmt.Fprint(w, "v")
	}))
	t.Cleanup(srv.Close)
	awsCfg := aws.Config{
		Region: "eu-west-1", HTTPClient: srv.Client(),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "injected", SecretAccessKey: "test"}, nil
		}),
	}
	b, err := New(ctx, Config{Endpoint: srv.URL, Bucket: "b", AWS: &awsCfg})
	if err != nil {
		t.Fatal(err)
	}
	if b.client.Options().HTTPClient != awsCfg.HTTPClient {
		t.Fatal("injected HTTP client was replaced")
	}
	if data, err := b.Get(ctx, "k"); err != nil || string(data) != "v" {
		t.Fatalf("Get = %q, %v", data, err)
	}
	// A nil injected client keeps the backend's bounded transport default.
	awsCfg.HTTPClient = nil
	b, err = New(ctx, Config{Endpoint: srv.URL, Bucket: "b", AWS: &awsCfg, RequestTimeout: 7 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	client, ok := b.client.Options().HTTPClient.(*awshttp.BuildableClient)
	if !ok || client.GetTimeout() != 7*time.Second || awsCfg.HTTPClient != nil {
		t.Fatal("default HTTP client lost timeout or mutated injected config")
	}
}

func s3Error(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	fmt.Fprintf(w, `<?xml version="1.0"?><Error><Code>%s</Code><Message>%s</Message></Error>`, code, code)
}

type objectBody struct {
	data     []byte
	finalErr error
	withData bool
	closed   int
}

func (b *objectBody) Read(p []byte) (int, error) {
	n := copy(p, b.data)
	b.data = b.data[n:]
	if len(b.data) == 0 && (n == 0 || b.withData) {
		return n, b.finalErr
	}
	return n, nil
}

func (b *objectBody) Close() error { b.closed++; return nil }

func TestReadBodyLengthAndFinalErrors(t *testing.T) {
	late := errors.New("checksum failed")
	for _, tc := range []struct {
		name     string
		length   int64
		unknown  bool
		data     string
		finalErr error
		withData bool
	}{
		{name: "exact", length: 5, data: "aZ123", finalErr: io.EOF},
		{name: "empty", length: 0, finalErr: io.EOF},
		{name: "unknown", unknown: true, data: "aZ123", finalErr: io.EOF},
		{name: "short", length: 6, data: "aZ123", finalErr: io.EOF},
		{name: "nothing arrived", length: 6, finalErr: io.EOF},
		{name: "long", length: 4, data: "aZ123", finalErr: io.EOF},
		{name: "negative", length: -1, data: "aZ123", finalErr: io.EOF},
		{name: "absurd header", length: 1<<63 - 1, data: "aZ123", finalErr: io.EOF},
		{name: "error after exact bytes", length: 5, data: "aZ123", finalErr: late},
		{name: "error with exact bytes", length: 5, data: "aZ123", finalErr: late, withData: true},
		{name: "eof with exact bytes", length: 5, data: "aZ123", finalErr: io.EOF, withData: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &objectBody{data: []byte(tc.data), finalErr: tc.finalErr, withData: tc.withData}
			length := &tc.length
			if tc.unknown {
				length = nil
			}
			got, err := readBody("get-range", "pack", body, length)
			wantErr := tc.finalErr != io.EOF || (!tc.unknown && tc.length != int64(len(tc.data)))
			if (err != nil) != wantErr || body.closed != 1 || len(body.data) != 0 {
				t.Fatalf("err=%v closed=%d remaining=%d", err, body.closed, len(body.data))
			}
			if err == nil && string(got) != tc.data {
				t.Fatalf("body=%q, want %q", got, tc.data)
			}
			if err == nil && !tc.unknown && cap(got) != len(got) {
				t.Fatalf("cap=%d, len=%d: callers cache the slice, slack stays pinned", cap(got), len(got))
			}
			if err != nil && (got != nil || !strings.Contains(err.Error(), "get-range pack")) {
				t.Fatalf("data=%q err=%v", got, err)
			}
			if tc.finalErr == late && !errors.Is(err, late) {
				t.Fatalf("lost terminal read error: %v", err)
			}
		})
	}
}

func TestS3EnsureBucketReusesExistingAndOnlyCreatesMissing(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusNotFound, http.StatusForbidden} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var heads, creates atomic.Int32
			s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodHead:
					heads.Add(1)
					w.WriteHeader(status)
				case http.MethodPut:
					creates.Add(1)
					w.WriteHeader(http.StatusOK)
				default:
					t.Errorf("unexpected bucket request: %s", r.Method)
					w.WriteHeader(http.StatusBadRequest)
				}
			})
			err := s.EnsureBucket(context.Background())
			if (err != nil) != (status == http.StatusForbidden) {
				t.Fatalf("head status %d: %v", status, err)
			}
			wantCreates := int32(0)
			if status == http.StatusNotFound {
				wantCreates = 1
			}
			if heads.Load() != 1 || creates.Load() != wantCreates {
				t.Fatalf("HEAD=%d CREATE=%d, want 1 and %d", heads.Load(), creates.Load(), wantCreates)
			}
		})
	}
}

// TestS3ConditionalPutVerdicts: only PreconditionFailed is "the other side
// won". A 409 ConditionalRequestConflict means the request was never
// evaluated, and reporting it as (false, nil) would send the WAL writer to a
// read-back that finds nothing — or worse, a lease taker to a spurious
// "someone else holds it".
func TestS3ConditionalPutVerdicts(t *testing.T) {
	var code atomic.Value
	s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
		c := code.Load().(string)
		switch c {
		case "PreconditionFailed":
			s3Error(w, http.StatusPreconditionFailed, c)
		case "ConditionalRequestConflict":
			s3Error(w, http.StatusConflict, c)
		case "NoSuchKey":
			s3Error(w, http.StatusNotFound, c)
		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	ctx := context.Background()
	for _, tc := range []struct {
		code   string
		ok     bool
		errCmp string
	}{
		{"", true, ""},
		{"PreconditionFailed", false, ""},
		{"ConditionalRequestConflict", false, "ConditionalRequestConflict"},
	} {
		code.Store(tc.code)
		ok, err := s.PutIfAbsent(ctx, "k", []byte("x"))
		if ok != tc.ok || (err != nil) != (tc.errCmp != "") || (err != nil && !strings.Contains(err.Error(), tc.errCmp)) {
			t.Fatalf("PutIfAbsent on %q: ok=%v err=%v", tc.code, ok, err)
		}
		ok, err = s.PutIfMatch(ctx, "k", []byte("x"), "etag")
		if ok != tc.ok || (err != nil) != (tc.errCmp != "") || (err != nil && !strings.Contains(err.Error(), tc.errCmp)) {
			t.Fatalf("PutIfMatch on %q: ok=%v err=%v", tc.code, ok, err)
		}
	}
	code.Store("NoSuchKey")
	if ok, err := s.PutIfMatch(ctx, "k", []byte("x"), "etag"); ok || err != nil {
		t.Fatalf("PutIfMatch on a vanished key: ok=%v err=%v", ok, err)
	}
}

// TestS3StoreTimeIsDateHeader: GetWithETag and GetIfChanged record the
// response's Date header, an hour from this clock here, for an object, a
// missing key and an unchanged one.
func TestS3StoreTimeIsDateHeader(t *testing.T) {
	date := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Date", date.Format(http.TimeFormat))
		switch {
		case strings.HasSuffix(r.URL.Path, "/missing"):
			s3Error(w, http.StatusNotFound, "NoSuchKey")
		case r.Header.Get("If-None-Match") != "":
			w.WriteHeader(http.StatusNotModified)
		default:
			w.Header().Set("ETag", `"e"`)
			w.Write([]byte("x"))
		}
	})
	for name, read := range map[string]func(context.Context) error{
		"object": func(ctx context.Context) error { _, _, err := s.GetWithETag(ctx, "k"); return err },
		"missing": func(ctx context.Context) error {
			_, _, err := s.GetWithETag(ctx, "missing")
			if !errors.Is(err, objstore.ErrNotFound) {
				return err
			}
			return nil
		},
		"unchanged": func(ctx context.Context) error { _, _, _, err := s.GetIfChanged(ctx, "k", `"e"`); return err },
	} {
		var at time.Time
		host := true
		if err := read(objstore.WithStoreTime(t.Context(), &at, &host)); err != nil || !at.Equal(date) || host {
			t.Errorf("%s: store time %v (host %t), want %v from the store: %v", name, at, host, date, err)
		}
	}
	// An answer without a Date records this host's clock, never none.
	s = fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header()["Date"] = nil
		w.Header().Set("ETag", `"e"`)
		w.Write([]byte("x"))
	})
	var at time.Time
	var host bool
	before := time.Now()
	if _, _, err := s.GetWithETag(objstore.WithStoreTime(t.Context(), &at, &host), "k"); err != nil || at.Before(before) || at.After(time.Now()) || !host {
		t.Errorf("no Date: store time %v (host %t), want this clock's, from %v, reported as the host's: %v", at, host, before, err)
	}
}

// TestS3ConditionalPutNotResent: a 500 can follow a commit, so a resend
// would meet our own write as a 412 and report a won race as lost.
func TestS3ConditionalPutNotResent(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		{500, "InternalError"},
		{429, "ServiceUnavailable"},
	} {
		for _, op := range []string{"PutIfAbsent", "PutIfMatch"} {
			t.Run(op+"/"+tc.code, func(t *testing.T) {
				var puts atomic.Int32
				s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
					if puts.Add(1) == 1 {
						s3Error(w, tc.status, tc.code)
						return
					}
					s3Error(w, http.StatusPreconditionFailed, "PreconditionFailed")
				})
				var ok bool
				var err error
				if op == "PutIfAbsent" {
					ok, err = s.PutIfAbsent(t.Context(), "k", []byte("x"))
				} else {
					ok, err = s.PutIfMatch(t.Context(), "k", []byte("x"), "etag")
				}
				if ok || err == nil || puts.Load() != 1 {
					t.Fatalf("%s: ok=%v err=%v puts=%d, want an error after one PUT", op, ok, err, puts.Load())
				}
			})
		}
	}
}

// TestS3PutIfMatchSendsUnquotedETag pins the exact If-Match header: the
// ETag goes out without its quotes (the Ceph RGW workaround on PutIfMatch).
// R2 documents the quoted RFC 9110 form; changing this must be deliberate
// and re-verified with TestR2 and TestConformance.
func TestS3PutIfMatchSendsUnquotedETag(t *testing.T) {
	var got atomic.Value
	s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
		got.Store(r.Header.Values("If-Match"))
		w.WriteHeader(http.StatusOK)
	})
	for _, etag := range []string{`"abc123"`, "abc123"} {
		if ok, err := s.PutIfMatch(context.Background(), "k", []byte("x"), etag); !ok || err != nil {
			t.Fatalf("PutIfMatch(%s): ok=%v err=%v", etag, ok, err)
		}
		if h := got.Load().([]string); len(h) != 1 || h[0] != "abc123" {
			t.Fatalf("PutIfMatch(%s) sent If-Match %q, want [abc123]", etag, h)
		}
	}
}

func TestS3PutIfMatchQuotedETags(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-Match") != `"abc123"` {
			s3Error(w, http.StatusPreconditionFailed, "PreconditionFailed")
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	s, err := New(t.Context(), Config{Endpoint: srv.URL, Bucket: "b", QuoteETags: true, AWS: &aws.Config{
		Region: "us-east-1", HTTPClient: srv.Client(),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, etag string
		want       bool
	}{
		{"quoted", `"abc123"`, true},
		{"bare", "abc123", true},
		{"stale", `"different"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if ok, err := s.PutIfMatch(t.Context(), "k", []byte("x"), tc.etag); ok != tc.want || err != nil {
				t.Fatalf("PutIfMatch(%s): ok=%v err=%v", tc.etag, ok, err)
			}
			size := int64(1)
			if _, ok, err := s.UploadIfMatch(t.Context(), "k", strings.NewReader("x"), tc.etag, objstore.UploadOptions{Size: &size}); ok != tc.want || err != nil {
				t.Fatalf("UploadIfMatch(%s): ok=%v err=%v", tc.etag, ok, err)
			}
		})
	}
}

// TestS3DeleteManyReportsPerKeyErrors: a batch DELETE is 200 even when keys
// failed; the failures ride in the body and must not be swallowed, or
// DropBucket's list-delete loop spins on an undeletable key forever.
func TestS3DeleteManyReportsPerKeyErrors(t *testing.T) {
	var calls atomic.Int32
	s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
			calls.Add(1)
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, `<?xml version="1.0"?><DeleteResult><Error><Key>d/stuck</Key><Code>AccessDenied</Code><Message>no</Message></Error></DeleteResult>`)
		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, `<?xml version="1.0"?><ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>d/stuck</Key></Contents></ListBucketResult>`)
		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	ctx := context.Background()
	err := s.DeleteMany(ctx, "d/ok", "d/stuck")
	if err == nil || !strings.Contains(err.Error(), "d/stuck") || !strings.Contains(err.Error(), "AccessDenied") {
		t.Fatalf("per-key delete failure swallowed: %v", err)
	}
	if err := s.DropBucket(ctx); err == nil {
		t.Fatal("DropBucket succeeded over an undeletable key")
	}
	if n := calls.Load(); n != 2 {
		t.Fatalf("DropBucket issued %d batch deletes after the first failed, want 1", n-1)
	}
}

// TestS3ListPrefixesPageSkipsPrefixlessPages: MaxKeys counts objects at the
// prefix level, so a truncated page can hold zero CommonPrefixes. That page
// is not the end of the listing; the backend must follow the continuation
// token until a prefix shows up, or the caller concludes "no namespaces".
func TestS3ListPrefixesPageSkipsPrefixlessPages(t *testing.T) {
	var tokens []string
	s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("list-type") != "2" || q.Get("delimiter") != "/" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			s3Error(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		tok := q.Get("continuation-token")
		tokens = append(tokens, tok)
		w.WriteHeader(http.StatusOK)
		switch tok {
		case "":
			fmt.Fprint(w, `<?xml version="1.0"?><ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken><Contents><Key>ns/loose</Key></Contents></ListBucketResult>`)
		case "t1":
			fmt.Fprint(w, `<?xml version="1.0"?><ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t2</NextContinuationToken><CommonPrefixes><Prefix>ns/one/</Prefix></CommonPrefixes></ListBucketResult>`)
		default:
			fmt.Fprint(w, `<?xml version="1.0"?><ListBucketResult><IsTruncated>false</IsTruncated><CommonPrefixes><Prefix>ns/two/</Prefix></CommonPrefixes></ListBucketResult>`)
		}
	})
	page, next, err := s.ListPrefixesPage(context.Background(), "ns/", "", 1)
	if err != nil || len(page) != 1 || page[0] != "ns/one/" || next != "ns/one/" {
		t.Fatalf("page=%v next=%q err=%v", page, next, err)
	}
	if !slices.Equal(tokens, []string{"", "t1"}) {
		t.Fatalf("continuation tokens sent %q, want [\"\" t1]", tokens)
	}
}

// List and ListPrefixes follow the server's continuation token and never
// page by StartAfter, which on a server that is not byte-lexical (R2) skips
// or repeats keys. The Store returns them sorted.
func TestS3ListFollowsContinuationTokens(t *testing.T) {
	pages := map[string]string{
		"":   `<IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken><Contents><Key>ns/b</Key><Size>2</Size><LastModified>2026-11-30T01:02:03Z</LastModified></Contents><Contents><Key>ns/c</Key><Size>3</Size><LastModified>2026-11-30T01:02:04Z</LastModified></Contents><CommonPrefixes><Prefix>ns/z/</Prefix></CommonPrefixes>`,
		"t1": `<IsTruncated>false</IsTruncated><Contents><Key>ns/a</Key><Size>1</Size><LastModified>2026-11-30T01:02:02Z</LastModified></Contents><CommonPrefixes><Prefix>ns/y/</Prefix></CommonPrefixes>`,
	}
	b := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		body, ok := pages[q.Get("continuation-token")]
		if q.Get("list-type") != "2" || q.Has("start-after") || !ok {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			s3Error(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		fmt.Fprint(w, `<?xml version="1.0"?><ListBucketResult>`+body+`</ListBucketResult>`)
	})
	s := objstore.Open(b, objstore.Config{})
	keys, err := s.List(t.Context(), "ns/")
	if err != nil || !slices.Equal(keys, []string{"ns/a", "ns/b", "ns/c"}) {
		t.Fatalf("List = %v, %v", keys, err)
	}
	metas, err := s.ListMeta(t.Context(), "ns/")
	wantMetas := []objstore.ObjectMeta{
		{Key: "ns/a", Size: 1, ModTime: time.Date(2026, 11, 30, 1, 2, 2, 0, time.UTC)},
		{Key: "ns/b", Size: 2, ModTime: time.Date(2026, 11, 30, 1, 2, 3, 0, time.UTC)},
		{Key: "ns/c", Size: 3, ModTime: time.Date(2026, 11, 30, 1, 2, 4, 0, time.UTC)},
	}
	if err != nil || !slices.Equal(metas, wantMetas) {
		t.Fatalf("ListMeta = %+v, %v", metas, err)
	}
	prefixes, err := s.ListPrefixes(t.Context(), "ns/")
	if err != nil || !slices.Equal(prefixes, []string{"ns/y/", "ns/z/"}) {
		t.Fatalf("ListPrefixes = %v, %v", prefixes, err)
	}
}

func TestS3ConditionalRead(t *testing.T) {
	for _, tc := range []struct {
		name, etag string
		status     int
		body       string
	}{
		{"changed", `"old"`, 200, "new"},
		{"unconditional", "", 200, "new"},
		{"unchanged", `"old"`, 304, ""},
		{"absent", `"old"`, 404, ""},
		{"failed", `"old"`, 403, ""},
		{"unexpected304", "", 304, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != http.MethodGet || r.Header.Get("If-None-Match") != tc.etag {
					t.Errorf("request: %s %v", r.Method, r.Header)
				}
				if tc.status == 404 {
					s3Error(w, 404, "NoSuchKey")
					return
				}
				if tc.status == 403 {
					s3Error(w, 403, "AccessDenied")
					return
				}
				w.Header().Set("ETag", `"new"`)
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			})
			data, etag, unchanged, err := s.GetIfChanged(context.Background(), "k", tc.etag)
			if calls.Load() != 1 {
				t.Fatalf("calls = %d", calls.Load())
			}
			switch tc.name {
			case "changed", "unconditional":
				if err != nil || unchanged || string(data) != "new" || etag != `"new"` {
					t.Fatalf("%q %q %v %v", data, etag, unchanged, err)
				}
			case "unchanged":
				if err != nil || !unchanged || data != nil || etag != tc.etag {
					t.Fatalf("%q %q %v %v", data, etag, unchanged, err)
				}
			default:
				if err == nil || unchanged || data != nil || etag != "" {
					t.Fatalf("%q %q %v %v", data, etag, unchanged, err)
				}
			}
		})
	}
}

func TestSSEPutInput(t *testing.T) {
	for _, tc := range []struct {
		mode, key string
	}{
		{"AES256", ""},
		{"aws:kms", "arn:aws:kms:us-east-1:1:key/x"},
	} {
		s := &Backend{sse: tc.mode, kmsKeyID: tc.key}
		in := s.putInput(context.Background(), "k", []byte("v"))
		if string(in.ServerSideEncryption) != tc.mode || tc.key != "" && *in.SSEKMSKeyId != tc.key {
			t.Fatalf("mode %q input = %+v", tc.mode, in)
		}
	}
}

// TestS3GetRangeContentRangeGuard: a ranged GET is accepted only when the
// server answered that exact range. A server ignoring Range (200, whole
// body) or answering another range must be ErrRange, never data.
func TestS3GetRangeContentRangeGuard(t *testing.T) {
	const object = "0123456789"
	for _, tc := range []struct {
		name   string
		answer func(w http.ResponseWriter)
		ok     bool
	}{
		{"exact", func(w http.ResponseWriter) {
			w.Header().Set("Content-Range", "bytes 2-5/10")
			w.WriteHeader(http.StatusPartialContent)
			fmt.Fprint(w, object[2:6])
		}, true},
		{"range ignored", func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, object)
		}, false},
		{"other range", func(w http.ResponseWriter) {
			w.Header().Set("Content-Range", "bytes 3-6/10")
			w.WriteHeader(http.StatusPartialContent)
			fmt.Fprint(w, object[3:7])
		}, false},
		{"garbled", func(w http.ResponseWriter) {
			w.Header().Set("Content-Range", "items 2-5/10")
			w.WriteHeader(http.StatusPartialContent)
			fmt.Fprint(w, object[2:6])
		}, false},
		{"invalid range", func(w http.ResponseWriter) {
			s3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
				if got := r.Header.Get("Range"); got != "bytes=2-5" {
					t.Errorf("Range header %q", got)
				}
				tc.answer(w)
			})
			data, err := s.GetRange(context.Background(), "k", 2, 4)
			if tc.ok {
				if err != nil || string(data) != "2345" {
					t.Fatalf("got %q, %v", data, err)
				}
				return
			}
			if !errors.Is(err, objstore.ErrRange) || data != nil {
				t.Fatalf("got %q, %v; want ErrRange", data, err)
			}
		})
	}
}

func TestS3GetRangeRetriesByStatus(t *testing.T) {
	for _, tc := range []struct {
		status             int
		code               string
		failures, attempts int32
	}{
		{429, "ServiceUnavailable", 1, 2},
		{429, "TooManyRequests", 3, 3},
		{503, "ServiceUnavailable", 1, 2},
		{403, "ServiceUnavailable", 1, 1},
	} {
		t.Run(fmt.Sprintf("%d/%s", tc.status, tc.code), func(t *testing.T) {
			t.Parallel()
			var attempts atomic.Int32
			s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/b/東京" || r.Header.Get("Range") != "bytes=2-5" {
					t.Errorf("unexpected GET %q range %q", r.URL.Path, r.Header.Get("Range"))
				}
				if attempts.Add(1) <= tc.failures {
					s3Error(w, tc.status, tc.code)
					return
				}
				w.Header().Set("Content-Range", "bytes 2-5/10")
				w.WriteHeader(http.StatusPartialContent)
				fmt.Fprint(w, "2345")
			})
			data, err := s.GetRange(t.Context(), "東京", 2, 4)
			if attempts.Load() != tc.attempts {
				t.Fatalf("%d attempts, want %d: %v", attempts.Load(), tc.attempts, err)
			}
			if tc.attempts > tc.failures {
				if err != nil || string(data) != "2345" {
					t.Fatalf("got %q, %v; want 2345", data, err)
				}
			} else if re, ok := errors.AsType[*awshttp.ResponseError](err); !ok || re.HTTPStatusCode() != tc.status {
				t.Fatalf("got %v, want HTTP %d", err, tc.status)
			}
		})
	}
}

func TestS3CallerRetryPolicy(t *testing.T) {
	deny := func(o *retry.StandardOptions) { o.Retryables = nil }
	for name, policy := range map[string]aws.Retryer{
		"standard": retry.NewStandard(deny),
		"adaptive": retry.NewAdaptiveMode(func(o *retry.AdaptiveModeOptions) {
			o.StandardOptions = append(o.StandardOptions, deny)
		}),
	} {
		t.Run(name, func(t *testing.T) {
			var attempts int
			s := throttledS3(t, &attempts, func() aws.Retryer { return policy })
			if _, err := s.Get(t.Context(), "k"); err == nil || attempts != 1 {
				t.Fatalf("%d attempts, %v; want an error after one GET", attempts, err)
			}
		})
	}
}

func throttledS3(t *testing.T, attempts *int, policy func() aws.Retryer) *Backend {
	t.Helper()
	s, err := New(t.Context(), Config{Bucket: "bucket", AWS: &aws.Config{
		Region: "us-east-1", Credentials: aws.AnonymousCredentials{}, Retryer: policy,
		HTTPClient: doFunc(func(*http.Request) (*http.Response, error) {
			*attempts++
			w := httptest.NewRecorder()
			s3Error(w, 429, "ServiceUnavailable")
			return w.Result(), nil
		}),
	}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestS3Cancel429Backoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts int
		s := throttledS3(t, &attempts, nil)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := s.Get(ctx, "k")
			done <- err
		}()
		synctest.Wait() // The first response arrived. The SDK is waiting to retry.
		start := time.Now()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || attempts != 1 || time.Since(start) >= 100*time.Millisecond {
			t.Fatalf("%d attempts in %v, got %v; want cancellation during backoff", attempts, time.Since(start), err)
		}
	})
}

// A body cut off after its headers, as R2 sent once in about a million
// ranged GETs (a 206 promising 512 bytes, then the connection closed), is
// transient: the same GET a moment later returns the whole object. The SDK
// retries failed responses but not a body that ends short or breaks
// mid-read, so each of the four reads retries it, three attempts in all;
// a cancelled context and a body longer than its ContentLength are not
// retried.
func TestS3GetRetriesShortBody(t *testing.T) {
	object := strings.Repeat("0123456789abcdef", 32) // 512 bytes
	const off, n = 6, 500
	reads := map[string]struct {
		read func(context.Context, *Backend) ([]byte, error)
		want string
	}{
		"get":       {func(ctx context.Context, s *Backend) ([]byte, error) { return s.Get(ctx, "k") }, object},
		"get-range": {func(ctx context.Context, s *Backend) ([]byte, error) { return s.GetRange(ctx, "k", off, n) }, object[off : off+n]},
		"get-with-etag": {func(ctx context.Context, s *Backend) ([]byte, error) {
			d, _, err := s.GetWithETag(ctx, "k")
			return d, err
		}, object},
		"get-if-changed": {func(ctx context.Context, s *Backend) ([]byte, error) {
			d, _, _, err := s.GetIfChanged(ctx, "k", `"old"`)
			return d, err
		}, object},
	}
	// cut writes the headers and the body's first sent bytes, then ends the
	// connection: closed after the headers, or reset (RST) mid-body.
	cut := func(t *testing.T, w http.ResponseWriter, body string, sent int, reset bool) {
		w.(http.Flusher).Flush()
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Write([]byte(body[:sent]))
		if reset {
			conn.(*net.TCPConn).SetLinger(0)
		}
		conn.Close()
	}
	// serve answers each GET whole, after faults(attempt) first.
	serve := func(t *testing.T, attempts *atomic.Int32, fault func(attempt int32, w http.ResponseWriter, body string) bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			body := object
			w.Header().Set("ETag", `"e"`)
			if r.Header.Get("Range") != "" {
				body = object[off : off+n]
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", off, off+n-1, len(object)))
			}
			w.Header().Set("Content-Length", fmt.Sprint(len(body)))
			status := http.StatusOK
			if r.Header.Get("Range") != "" {
				status = http.StatusPartialContent
			}
			w.WriteHeader(status)
			if fault(attempts.Add(1), w, body) {
				return
			}
			fmt.Fprint(w, body)
		}
	}
	for _, tc := range []struct {
		name     string
		faults   int32 // attempts that fail
		reset    bool  // reset after 100 bytes, else close after the headers
		attempts int32
		err      string
	}{
		{name: "closed after the headers", faults: 1, attempts: 2},
		{name: "reset after 100 bytes", faults: 1, reset: true, attempts: 2},
		{name: "three cut bodies", faults: 3, attempts: 3, err: "short read: got 0 bytes, ContentLength says"},
	} {
		for name, r := range reads {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				var attempts atomic.Int32
				s := retryS3(t, serve(t, &attempts, func(attempt int32, w http.ResponseWriter, body string) bool {
					if attempt > tc.faults {
						return false
					}
					sent := 0
					if tc.reset {
						sent = 100
					}
					cut(t, w, body, sent, tc.reset)
					return true
				}), nil)
				data, err := r.read(t.Context(), s)
				if got := attempts.Load(); got != tc.attempts {
					t.Fatalf("%d attempts, want %d: %q, %v", got, tc.attempts, data, err)
				}
				if tc.err == "" && (err != nil || string(data) != r.want) {
					t.Fatalf("got %d bytes, %v; want the whole body", len(data), err)
				}
				if tc.err != "" && (err == nil || !strings.Contains(err.Error(), tc.err)) {
					t.Fatalf("got %v, want %q", err, tc.err)
				}
			})
		}
	}
	t.Run("cancelled context", func(t *testing.T) {
		var attempts atomic.Int32
		ctx, cancel := context.WithCancel(t.Context())
		s := retryS3(t, serve(t, &attempts, func(_ int32, w http.ResponseWriter, _ string) bool {
			w.(http.Flusher).Flush()
			cancel()
			time.Sleep(100 * time.Millisecond) // the client gives up the body
			return true
		}), nil)
		if _, err := s.Get(ctx, "k"); !errors.Is(err, context.Canceled) || attempts.Load() != 1 {
			t.Fatalf("%d attempts, %v; want 1, context.Canceled", attempts.Load(), err)
		}
	})
	t.Run("long body", func(t *testing.T) {
		var attempts atomic.Int32
		// The client sees one byte more than ContentLength says.
		s := retryS3(t, serve(t, &attempts, func(int32, http.ResponseWriter, string) bool { return false }), func(resp *http.Response) {
			resp.Body = io.NopCloser(io.MultiReader(resp.Body, strings.NewReader("x")))
		})
		if _, err := s.Get(t.Context(), "k"); err == nil || !strings.Contains(err.Error(), "long read") || attempts.Load() != 1 {
			t.Fatalf("%d attempts, %v; want 1, a long read", attempts.Load(), err)
		}
	})
}

// retryS3 is fakeS3 with a retryer that backs off a millisecond, and edit,
// if set, applied to each response the client receives.
func retryS3(t *testing.T, handler http.HandlerFunc, edit func(*http.Response)) *Backend {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	client := srv.Client()
	var hc aws.HTTPClient = client
	if edit != nil {
		hc = doFunc(func(r *http.Request) (*http.Response, error) {
			resp, err := client.Do(r)
			if err == nil {
				edit(resp)
			}
			return resp, err
		})
	}
	s, err := New(t.Context(), Config{Endpoint: srv.URL, Bucket: "b", AWS: &aws.Config{
		Region: "us-east-1", HTTPClient: hc,
		Retryer: func() aws.Retryer {
			return retry.NewStandard(func(o *retry.StandardOptions) { o.MaxBackoff = time.Millisecond })
		},
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

type doFunc func(*http.Request) (*http.Response, error)

func (f doFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

// TestS3DropBucketMissingBucket: DropBucket on a bucket that is already
// gone succeeds, whether the list or the final DeleteBucket finds it
// missing; any other failure still surfaces.
func TestS3DropBucketMissingBucket(t *testing.T) {
	for _, tc := range []struct {
		name         string
		list, delete int
		code         string
		wantErr      bool
	}{
		{"gone before list", http.StatusNotFound, 0, "NoSuchBucket", false},
		{"gone before delete", http.StatusOK, http.StatusNotFound, "NoSuchBucket", false},
		{"denied", http.StatusOK, http.StatusForbidden, "AccessDenied", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
					if tc.list != http.StatusOK {
						s3Error(w, tc.list, tc.code)
						return
					}
					fmt.Fprint(w, `<?xml version="1.0"?><ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`)
				case r.Method == http.MethodDelete:
					s3Error(w, tc.delete, tc.code)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			})
			if err := s.DropBucket(context.Background()); (err != nil) != tc.wantErr {
				t.Fatalf("DropBucket: %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

// TestS3KMSKeyPerObject: the Store's KMSKeys rides on the PUT as SSE-KMS
// headers, an unkeyed object carries none, and a 403 or KMS.* error comes
// back as ErrAccessDenied.
func TestS3KMSKeyPerObject(t *testing.T) {
	var sse, keyID, fail atomic.Value
	fail.Store("")
	b := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
		switch code := fail.Load().(string); code {
		case "AccessDenied":
			s3Error(w, http.StatusForbidden, code)
			return
		case "KMS.DisabledException":
			s3Error(w, http.StatusBadRequest, code)
			return
		}
		sse.Store(r.Header.Get("X-Amz-Server-Side-Encryption"))
		keyID.Store(r.Header.Get("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"))
		w.WriteHeader(http.StatusOK)
	})
	s := objstore.Open(b, objstore.Config{}).WithKMSKeys(func(_ context.Context, key string) (string, error) {
		if strings.HasPrefix(key, "a/") {
			return "key-a", nil
		}
		return "", nil
	})
	if !s.KMS() || !objstore.Open(b, objstore.Config{RequestsPerSecond: 100}).KMS() {
		t.Fatal("S3 store, paced or not, must report per-object keys")
	}
	ctx := context.Background()
	if err := s.Put(ctx, "a/x", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if sse.Load() != "aws:kms" || keyID.Load() != "key-a" {
		t.Fatalf("keyed PUT headers: sse=%v key=%v", sse.Load(), keyID.Load())
	}
	if _, err := s.PutIfMatch(ctx, "b/x", []byte("x"), "etag"); err != nil {
		t.Fatal(err)
	}
	if sse.Load() != "" || keyID.Load() != "" {
		t.Fatalf("unkeyed PUT headers: sse=%v key=%v", sse.Load(), keyID.Load())
	}
	for _, code := range []string{"AccessDenied", "KMS.DisabledException"} {
		fail.Store(code)
		if _, err := s.Get(ctx, "a/x"); !errors.Is(err, objstore.ErrAccessDenied) {
			t.Fatalf("GET on %s: %v", code, err)
		}
		if err := s.Put(ctx, "a/x", []byte("x")); !errors.Is(err, objstore.ErrAccessDenied) {
			t.Fatalf("PUT on %s: %v", code, err)
		}
	}
}

func TestS3TranslationsPreserveCause(t *testing.T) {
	for _, op := range []string{"PutIfAbsent", "PutIfMatch", "Get", "GetWithETag", "GetIfChanged", "GetRange", "InvalidRange"} {
		t.Run(op, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			code, status, sentinel := "NoSuchKey", http.StatusNotFound, objstore.ErrNotFound
			if strings.HasPrefix(op, "Put") {
				code, status, sentinel = "ConditionalRequestConflict", http.StatusConflict, objstore.ErrConflict
			} else if op == "InvalidRange" {
				code, status, sentinel = "InvalidRange", http.StatusRequestedRangeNotSatisfiable, objstore.ErrRange
			}
			b := fakeS3(t, func(w http.ResponseWriter, _ *http.Request) { s3Error(w, status, code) })
			var err error
			switch op {
			case "PutIfAbsent":
				_, err = b.PutIfAbsent(ctx, "k", []byte("v"))
			case "PutIfMatch":
				_, err = b.PutIfMatch(ctx, "k", []byte("v"), "tag")
			case "Get":
				_, err = b.Get(ctx, "k")
			case "GetWithETag":
				_, _, err = b.GetWithETag(ctx, "k")
			case "GetIfChanged":
				_, _, _, err = b.GetIfChanged(ctx, "k", "tag")
			default:
				_, err = b.GetRange(ctx, "k", 1, 2)
			}
			var provider smithy.APIError
			if !errors.Is(err, sentinel) || !errors.As(err, &provider) || provider.ErrorCode() != code {
				t.Fatalf("lost sentinel or provider cause: %v", err)
			}
		})
	}
}

// TestS3NotFoundCodeIsErrNotFound: a HEAD has no body, so S3 reports a
// missing object there as the code "NotFound", not "NoSuchKey".
func TestS3NotFoundCodeIsErrNotFound(t *testing.T) {
	b := fakeS3(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) })
	if _, err := b.Stat(t.Context(), "k"); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("Stat of a missing key: %v, want ErrNotFound", err)
	}
}

func TestS3MissingBucketPreservesCause(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	b := fakeS3(t, func(w http.ResponseWriter, _ *http.Request) {
		s3Error(w, http.StatusNotFound, "NoSuchBucket")
	})
	for _, op := range []string{"Get", "GetWithETag", "GetIfChanged", "GetRange", "ListPage", "ListMetaPage", "ListPrefixesPage", "Put", "PutIfAbsent", "PutIfMatch", "Delete", "DeleteMany"} {
		t.Run(op, func(t *testing.T) {
			var err error
			switch op {
			case "Get":
				_, err = b.Get(ctx, "k")
			case "GetWithETag":
				_, _, err = b.GetWithETag(ctx, "k")
			case "GetIfChanged":
				_, _, _, err = b.GetIfChanged(ctx, "k", "tag")
			case "GetRange":
				_, err = b.GetRange(ctx, "k", 0, 1)
			case "ListPage":
				_, _, err = b.ListPage(ctx, "", "", 10)
			case "ListMetaPage":
				_, _, err = b.ListMetaPage(ctx, "", "", 10)
			case "ListPrefixesPage":
				_, _, err = b.ListPrefixesPage(ctx, "", "", 10)
			case "Put":
				err = b.Put(ctx, "k", []byte("v"))
			case "PutIfAbsent":
				_, err = b.PutIfAbsent(ctx, "k", []byte("v"))
			case "PutIfMatch":
				_, err = b.PutIfMatch(ctx, "k", []byte("v"), "tag")
			case "Delete":
				err = b.Delete(ctx, "k")
			case "DeleteMany":
				err = b.DeleteMany(ctx, "k")
			}
			var provider smithy.APIError
			if !errors.Is(err, objstore.ErrNotFound) || !errors.As(err, &provider) || provider.ErrorCode() != "NoSuchBucket" {
				t.Fatalf("lost missing-bucket sentinel or provider cause: %v", err)
			}
		})
	}
}

func TestS3EnsureBucketLocationConstraint(t *testing.T) {
	for _, tc := range []struct {
		region string
		custom bool
	}{
		{"us-east-1", false}, {"eu-west-1", false}, {"eu-west-1", true},
	} {
		t.Run(tc.region+map[bool]string{true: "-custom", false: "-aws"}[tc.custom], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var body atomic.Value
			b := fakeS3(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				data, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				body.Store(string(data))
				w.WriteHeader(http.StatusOK)
			})
			// Keep transport pointed at the fake while selecting the AWS policy.
			endpoint := b.endpoint
			b.client = awss3.NewFromConfig(aws.Config{Region: tc.region, Credentials: b.client.Options().Credentials}, func(o *awss3.Options) {
				if tc.custom {
					o.BaseEndpoint = &endpoint
				} else {
					o.EndpointResolverV2 = fakeAWSResolver{endpoint}
				}
				o.UsePathStyle = true
			})
			if !tc.custom {
				b.endpoint = ""
			}
			if err := b.EnsureBucket(ctx); err != nil {
				t.Fatal(err)
			}
			got := body.Load().(string)
			want := !tc.custom && tc.region != "us-east-1"
			if strings.Contains(got, "<LocationConstraint>"+tc.region+"</LocationConstraint>") != want || (!want && got != "") {
				t.Fatalf("CreateBucket body = %q, want location constraint=%v", got, want)
			}
		})
	}
}

type fakeAWSResolver struct{ endpoint string }

func (r fakeAWSResolver) ResolveEndpoint(ctx context.Context, params awss3.EndpointParameters) (smithyendpoints.Endpoint, error) {
	params.Endpoint = &r.endpoint
	return awss3.NewDefaultEndpointResolverV2().ResolveEndpoint(ctx, params)
}

func TestS3EnsureBucketEnvironmentEndpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var body atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		body.Store(string(data))
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	awsCfg, err := config.LoadDefaultConfig(ctx, config.WithRegion("eu-west-1"), config.WithHTTPClient(srv.Client()),
		config.WithCredentialsProvider(aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		})))
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(ctx, Config{Bucket: "b", AWS: &awsCfg})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.EnsureBucket(ctx); err != nil {
		t.Fatal(err)
	}
	if got := body.Load().(string); got != "" {
		t.Fatalf("environment endpoint CreateBucket body = %q, want empty", got)
	}
}
