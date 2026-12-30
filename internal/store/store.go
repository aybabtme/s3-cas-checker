// Package store talks to one object in an S3-compatible bucket with conditional writes,
// and classifies every answer as acknowledged, refused, or unknown.
package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// ETagForm is how the ETag is written into If-Match. S3 returns it quoted;
// some stores were reported to enforce only one of the two forms.
type ETagForm string

const (
	Quoted   ETagForm = "quoted"
	Unquoted ETagForm = "unquoted"
)

// Sabotage deliberately breaks the client so a run can prove the checker catches a broken store.
type Sabotage string

const (
	NoSabotage     Sabotage = "none"
	DropConditions Sabotage = "drop-conditions" // send writes without If-Match / If-None-Match
)

// Config says where the object lives and how to talk to it.
type Config struct {
	Endpoint  string // e.g. https://nyc3.digitaloceanspaces.com
	Region    string
	Bucket    string
	Key       string
	AccessKey string
	SecretKey string
	PathStyle bool
	ETagForm  ETagForm
	Sabotage  Sabotage
	HTTP      *http.Client // carries fault injection; its own timeout is not used, contexts are
}

// Store is one object in one bucket. It never retries: a retried conditional write can be
// refused after the first attempt succeeded, so every attempt must be recorded as itself.
type Store struct {
	client *s3.Client
	cfg    Config
}

// New builds a Store from cfg.
func New(cfg Config) *Store {
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(cfg.Endpoint),
		Region:       cfg.Region,
		Credentials:  credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
		UsePathStyle: cfg.PathStyle,
		Retryer:      aws.NopRetryer{},
		HTTPClient:   cfg.HTTP,
		// checksums change the request between attempts on some stores; this test wants plain PUTs
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
	return &Store{client: client, cfg: cfg}
}

// Class is what a client may conclude from an answer.
type Class int

const (
	Acked   Class = iota // 2xx
	Refused              // 412: the store promises it did not write
	Unknown              // anything else: it may have written
)

// Result is one answer, classified.
type Result struct {
	Class  Class
	Status int // 0 when no response came back
	Err    error
}

// Get reads the object. Found is false on 404.
func (s *Store) Get(ctx context.Context) (body []byte, etag string, found bool, res Result) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.cfg.Bucket, Key: &s.cfg.Key})
	if err != nil {
		res = classify(err)
		if res.Status == http.StatusNotFound {
			return nil, "", false, Result{Class: Acked, Status: http.StatusNotFound}
		}
		return nil, "", false, res
	}
	defer out.Body.Close()
	body, err = io.ReadAll(out.Body)
	if err != nil {
		return nil, "", false, Result{Class: Unknown, Err: fmt.Errorf("reading object body: %w", err)}
	}
	return body, aws.ToString(out.ETag), true, Result{Class: Acked, Status: http.StatusOK}
}

// PutIfMatch writes body only if the object's ETag is still etag.
func (s *Store) PutIfMatch(ctx context.Context, body []byte, etag string) Result {
	in := s.put(body)
	if s.cfg.Sabotage != DropConditions {
		in.IfMatch = aws.String(s.form(etag))
	}
	return s.do(ctx, in)
}

// PutIfAbsent writes body only if the object does not exist.
func (s *Store) PutIfAbsent(ctx context.Context, body []byte) Result {
	in := s.put(body)
	if s.cfg.Sabotage != DropConditions {
		in.IfNoneMatch = aws.String("*")
	}
	return s.do(ctx, in)
}

// PutUnconditional writes body whatever the object holds. Used only to set up a run.
func (s *Store) PutUnconditional(ctx context.Context, body []byte) Result {
	return s.do(ctx, s.put(body))
}

func (s *Store) put(body []byte) *s3.PutObjectInput {
	return &s3.PutObjectInput{
		Bucket:        &s.cfg.Bucket,
		Key:           &s.cfg.Key,
		Body:          bytes.NewReader(body),
		ContentLength: aws.Int64(int64(len(body))),
	}
}

func (s *Store) do(ctx context.Context, in *s3.PutObjectInput) Result {
	if _, err := s.client.PutObject(ctx, in); err != nil {
		return classify(err)
	}
	return Result{Class: Acked, Status: http.StatusOK}
}

func (s *Store) form(etag string) string {
	if s.cfg.ETagForm == Unquoted {
		return strings.Trim(etag, `"`)
	}
	if strings.HasPrefix(etag, `"`) {
		return etag
	}
	return `"` + etag + `"`
}

// classify maps an SDK error to what the client may conclude. Only 412 is a promise that
// nothing was written; a 409 (AWS's ConditionalRequestConflict) and every 5xx are unknown.
func classify(err error) Result {
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) && re.Response != nil {
		status := re.Response.StatusCode
		if status == http.StatusPreconditionFailed {
			return Result{Class: Refused, Status: status, Err: err}
		}
		return Result{Class: Unknown, Status: status, Err: err}
	}
	var ae smithy.APIError
	if errors.As(err, &ae) && ae.ErrorCode() == "PreconditionFailed" {
		return Result{Class: Refused, Status: http.StatusPreconditionFailed, Err: err}
	}
	return Result{Class: Unknown, Err: err}
}
