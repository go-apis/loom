// Package gcs implements loom.BlobStore on Google Cloud Storage.
// Upload sessions are GCS resumable uploads: the runtime initiates the
// session server-side and hands the session URI to the browser, which
// PUTs chunks directly to storage — bytes never transit the service.
// Finalized objects reach the domain through the bucket's Pub/Sub
// notifications: run Watch with the notification subscription and
// loom's FinalizeUpload, and every finished upload dispatches its
// schema-declared `on uploaded` command.
//
// Wiring (once per bucket):
//
//	gcloud storage buckets notifications create gs://BUCKET \
//	  --topic=loom-uploads --event-types=OBJECT_FINALIZE
//	gcloud pubsub subscriptions create loom-uploads-SERVICE --topic=loom-uploads
//
// and a CORS rule allowing PUT from the UI origin. A lifecycle rule
// that deletes incomplete resumable sessions after a day keeps
// abandoned uploads from accumulating.
package gcs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	"github.com/go-apis/loom"
)

const scope = "https://www.googleapis.com/auth/devstorage.read_write"

type Config struct {
	Bucket string
	// Endpoint overrides the storage base URL (tests, emulators).
	// Default https://storage.googleapis.com.
	Endpoint string
	// PublicBaseURL is the browser-facing base for objects when the
	// bucket (or a CDN in front of it) serves them publicly — e.g.
	// https://storage.googleapis.com/BUCKET or a custom domain. Empty
	// means the store has no public surface and PublicURL returns "".
	PublicBaseURL string
	// TokenSource overrides application default credentials.
	TokenSource oauth2.TokenSource
	// HTTPClient bypasses auth entirely (tests against a fake endpoint).
	HTTPClient *http.Client
	Logger     *slog.Logger

	// DownloadTTL opts into signed downloads: when > 0, SignDownload
	// mints V4 signed GET URLs valid this long (capped at
	// loom.MaxDownloadTTL) and loom's ServeFile redirects authorized
	// GETs to them. It requires SignerEmail and SignBytes. Zero (the
	// default) streams bytes through the service.
	DownloadTTL time.Duration
	// SignerEmail is the service account the URLs are signed as; it
	// needs read access to the bucket.
	SignerEmail string
	// SignBytes signs as SignerEmail (RSASigner for a key file, or an
	// IAM signBlob call).
	SignBytes SignBytesFunc
	// DownloadEndpoint is the XML API base signed URLs point at.
	// Default https://storage.googleapis.com.
	DownloadEndpoint string
}

type Store struct {
	bucket   string
	endpoint string
	public   string
	http     *http.Client
	log      *slog.Logger

	dlTTL       time.Duration
	dlBase      *url.URL
	signerEmail string
	signBytes   SignBytesFunc
	now         func() time.Time
}

func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("gblob: Bucket is required")
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = "https://storage.googleapis.com"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	dlTTL := loom.ClampDownloadTTL(cfg.DownloadTTL)
	if dlTTL > 0 && (cfg.SignerEmail == "" || cfg.SignBytes == nil) {
		return nil, fmt.Errorf("gblob: DownloadTTL needs SignerEmail and SignBytes")
	}
	if cfg.DownloadEndpoint == "" {
		cfg.DownloadEndpoint = "https://storage.googleapis.com"
	}
	dlBase, err := url.Parse(cfg.DownloadEndpoint)
	if err != nil || dlBase.Host == "" {
		return nil, fmt.Errorf("gblob: bad DownloadEndpoint %q", cfg.DownloadEndpoint)
	}
	client := cfg.HTTPClient
	if client == nil {
		ts := cfg.TokenSource
		if ts == nil {
			var err error
			ts, err = google.DefaultTokenSource(ctx, scope)
			if err != nil {
				return nil, fmt.Errorf("gblob: credentials: %w", err)
			}
		}
		client = oauth2.NewClient(ctx, ts)
	}
	return &Store{bucket: cfg.Bucket, endpoint: cfg.Endpoint,
		public: strings.TrimSuffix(cfg.PublicBaseURL, "/"), http: client, log: cfg.Logger,
		dlTTL: dlTTL, dlBase: dlBase, signerEmail: cfg.SignerEmail, signBytes: cfg.SignBytes,
		now: time.Now}, nil
}

// PublicURL is the object's browser URL when the deployment made the
// bucket (or a CDN over it) public; "" without a configured base.
func (s *Store) PublicURL(key string) string {
	if s.public == "" {
		return ""
	}
	return s.public + "/" + key
}

// Put writes an object in one multipart-related request — metadata
// (content type, cache control, loom metadata) and media land together.
func (s *Store) Put(ctx context.Context, init loom.UploadInit, body io.Reader) error {
	return s.put(ctx, init, body, false)
}

// CreateArchive implements loom.ArchiveStore. Unlike regular file uploads,
// the GCS write must never replace an existing generation. Configure a
// separate private bucket without public URLs, signers or upload triggers.
func (s *Store) CreateArchive(ctx context.Context, key string, data []byte) error {
	if s.public != "" || s.dlTTL > 0 {
		return errors.New("gblob: archives require a private store without signed downloads")
	}
	if err := s.checkArchiveBucket(ctx); err != nil {
		return err
	}
	return s.put(ctx, loom.UploadInit{Key: key, ContentType: "application/octet-stream", CacheControl: "private, no-store"}, bytes.NewReader(data), true)
}

func (s *Store) checkArchiveBucket(ctx context.Context) error {
	// Fail closed on absent/inherited IAM settings. A blank PublicBaseURL
	// alone says nothing about the actual bucket or its legacy object ACLs.
	u := s.endpoint + "/storage/v1/b/" + url.PathEscape(s.bucket) + "?fields=iamConfiguration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer drain(resp)
	if resp.StatusCode != http.StatusOK {
		return apiErr("archive bucket", resp)
	}
	var bucket struct {
		IAM struct {
			Prevention string `json:"publicAccessPrevention"`
			Uniform    struct {
				Enabled bool `json:"enabled"`
			} `json:"uniformBucketLevelAccess"`
		} `json:"iamConfiguration"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&bucket); err != nil {
		return fmt.Errorf("gblob: archive bucket metadata: %w", err)
	}
	if bucket.IAM.Prevention != "enforced" || !bucket.IAM.Uniform.Enabled {
		return errors.New("gblob: archive bucket needs enforced public access prevention and uniform bucket-level access")
	}
	return nil
}

func (s *Store) put(ctx context.Context, init loom.UploadInit, body io.Reader, createOnly bool) error {
	meta := map[string]any{
		"name":        init.Key,
		"contentType": init.ContentType,
		"metadata":    init.Metadata,
	}
	if init.CacheControl != "" {
		meta["cacheControl"] = init.CacheControl
	}
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	part, err := mw.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/json; charset=UTF-8"}})
	if err != nil {
		return err
	}
	if _, err := part.Write(metaJSON); err != nil {
		return err
	}
	mediaHeader := textproto.MIMEHeader{}
	if init.ContentType != "" {
		mediaHeader.Set("Content-Type", init.ContentType)
	}
	media, err := mw.CreatePart(mediaHeader)
	if err != nil {
		return err
	}
	if _, err := io.Copy(media, body); err != nil {
		return err
	}
	if err := mw.Close(); err != nil {
		return err
	}
	u := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=multipart", s.endpoint, url.PathEscape(s.bucket))
	if createOnly {
		u += "&ifGenerationMatch=0"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, &buf)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "multipart/related; boundary="+mw.Boundary())
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer drain(resp)
	if resp.StatusCode != http.StatusOK {
		return apiErr("put "+init.Key, resp)
	}
	return nil
}

// CreateUpload initiates a resumable session. The returned URL is the
// session URI — it authenticates itself, so the browser PUTs chunks to
// it with no further credentials; Origin binds the session's CORS.
func (s *Store) CreateUpload(ctx context.Context, init loom.UploadInit) (*loom.UploadSession, error) {
	body, err := json.Marshal(map[string]any{
		"name":        init.Key,
		"contentType": init.ContentType,
		"metadata":    init.Metadata,
	})
	if err != nil {
		return nil, err
	}
	u := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=resumable&name=%s",
		s.endpoint, url.PathEscape(s.bucket), url.QueryEscape(init.Key))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json; charset=UTF-8")
	if init.ContentType != "" {
		req.Header.Set("X-Upload-Content-Type", init.ContentType)
	}
	if init.Size > 0 {
		req.Header.Set("X-Upload-Content-Length", strconv.FormatInt(init.Size, 10))
	}
	if init.Origin != "" {
		req.Header.Set("Origin", init.Origin)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer drain(resp)
	if resp.StatusCode != http.StatusOK {
		return nil, apiErr("create upload", resp)
	}
	loc := resp.Header.Get("Location")
	if loc == "" {
		return nil, fmt.Errorf("gblob: create upload: no session URI in response")
	}
	return &loom.UploadSession{URL: loc, Protocol: loom.ProtocolGCSResumable}, nil
}

func (s *Store) Stat(ctx context.Context, key string) (*loom.BlobInfo, error) {
	resp, err := s.do(ctx, http.MethodGet, s.objectURL(key), nil)
	if err != nil {
		return nil, err
	}
	defer drain(resp)
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, apiErr("stat "+key, resp)
	}
	var obj struct {
		Size        string            `json:"size"` // the JSON API renders int64 as string
		ContentType string            `json:"contentType"`
		Metadata    map[string]string `json:"metadata"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&obj); err != nil {
		return nil, fmt.Errorf("gblob: stat %s: %w", key, err)
	}
	size, err := strconv.ParseInt(obj.Size, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("gblob: stat %s: size: %w", key, err)
	}
	if obj.Metadata == nil {
		obj.Metadata = map[string]string{}
	}
	return &loom.BlobInfo{
		Key:         key,
		Name:        obj.Metadata["loom_name"],
		ContentType: obj.ContentType,
		Size:        size,
		Metadata:    obj.Metadata,
	}, nil
}

func (s *Store) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	resp, err := s.do(ctx, http.MethodGet, s.objectURL(key)+"?alt=media", nil)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer drain(resp)
		return nil, apiErr("open "+key, resp)
	}
	return resp.Body, nil
}

func (s *Store) Delete(ctx context.Context, key string) error {
	resp, err := s.do(ctx, http.MethodDelete, s.objectURL(key), nil)
	if err != nil {
		return err
	}
	defer drain(resp)
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotFound {
		return apiErr("delete "+key, resp)
	}
	return nil
}

func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	pageToken := ""
	for {
		u := fmt.Sprintf("%s/storage/v1/b/%s/o?prefix=%s&fields=items(name),nextPageToken",
			s.endpoint, url.PathEscape(s.bucket), url.QueryEscape(prefix))
		if pageToken != "" {
			u += "&pageToken=" + url.QueryEscape(pageToken)
		}
		resp, err := s.do(ctx, http.MethodGet, u, nil)
		if err != nil {
			return err
		}
		var list struct {
			Items         []struct{ Name string } `json:"items"`
			NextPageToken string                  `json:"nextPageToken"`
		}
		if resp.StatusCode != http.StatusOK {
			defer drain(resp)
			return apiErr("list "+prefix, resp)
		}
		err = json.NewDecoder(resp.Body).Decode(&list)
		drain(resp)
		if err != nil {
			return fmt.Errorf("gblob: list %s: %w", prefix, err)
		}
		for _, item := range list.Items {
			if err := s.Delete(ctx, item.Name); err != nil {
				return err
			}
		}
		if list.NextPageToken == "" {
			return nil
		}
		pageToken = list.NextPageToken
	}
}

// Watch consumes the bucket's OBJECT_FINALIZE notifications from a
// Pub/Sub subscription and hands each finished object to finalize —
// pass loom's Client.FinalizeUpload. Errors nack for redelivery, so a
// briefly-down service loses nothing; objects that aren't this
// service's uploads (loom.ErrForeignObject) are acked and skipped, and so
// are files the upload does not take (loom.ErrUploadRejected).
// Blocks until ctx is done.
func (s *Store) Watch(ctx context.Context, projectID, subscription string, finalize func(ctx context.Context, key string) error) error {
	client, err := pubsub.NewClient(ctx, projectID)
	if err != nil {
		return err
	}
	defer client.Close()
	sub := client.Subscriber(subscription)
	return sub.Receive(ctx, func(ctx context.Context, m *pubsub.Message) {
		if m.Attributes["eventType"] != "OBJECT_FINALIZE" || m.Attributes["bucketId"] != s.bucket {
			m.Ack()
			return
		}
		key := m.Attributes["objectId"]
		if s.settled(ctx, key, finalize(ctx, key)) {
			m.Ack()
		} else {
			m.Nack()
		}
	})
}

// settled reports whether a finalize is over with, so that its notification
// must not come again.
func (s *Store) settled(ctx context.Context, key string, err error) bool {
	switch {
	case err == nil, errors.Is(err, loom.ErrForeignObject):
		return true
	case errors.Is(err, loom.ErrUploadRejected):
		s.log.WarnContext(ctx, "gblob: upload rejected", "key", key, "error", err)
		return true
	default:
		s.log.WarnContext(ctx, "gblob: finalize nack", "key", key, "error", err)
		return false
	}
}

// --- plumbing ---

func (s *Store) objectURL(key string) string {
	return fmt.Sprintf("%s/storage/v1/b/%s/o/%s", s.endpoint, url.PathEscape(s.bucket), url.PathEscape(key))
}

func (s *Store) do(ctx context.Context, method, u string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return nil, err
	}
	return s.http.Do(req)
}

func apiErr(op string, resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	return fmt.Errorf("gblob: %s: %s: %s", op, resp.Status, raw)
}

func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
}
