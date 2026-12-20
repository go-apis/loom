package gblob

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/go-apis/loom"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

type archiveLister struct {
	bucket, endpoint string
	client           *http.Client
}

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*[a-z0-9]$`)

// NewArchiveLister constructs a metadata-only archive inventory reader. Its
// default credential scope is read-only. HTTPClient can supply a test transport.
func NewArchiveLister(ctx context.Context, cfg Config) (loom.ArchiveLister, error) {
	if !bucketName.MatchString(cfg.Bucket) {
		return nil, errors.New("gblob: expected a single bucket name")
	}
	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = "https://storage.googleapis.com"
	}
	client := cfg.HTTPClient
	if client == nil {
		ts := cfg.TokenSource
		if ts == nil {
			var err error
			ts, err = google.DefaultTokenSource(ctx, "https://www.googleapis.com/auth/devstorage.read_only")
			if err != nil {
				return nil, errors.New("gblob: could not configure archive list credentials")
			}
		}
		client = oauth2.NewClient(ctx, ts)
	}
	return &archiveLister{cfg.Bucket, strings.TrimRight(endpoint, "/"), client}, nil
}

func (l *archiveLister) ArchiveBucket() string { return l.bucket }

type archiveListItem struct {
	Bucket, Name string
	Generation   uint64 `json:"generation,string"`
	Size         int64  `json:"size,string"`
	TimeCreated  time.Time
}

var errArchiveList = errors.New("gblob: incomplete archive list")

func (l *archiveLister) ListArchives(ctx context.Context, visit func(loom.ArchiveObject) error) error {
	q := url.Values{"prefix": {"loom-archive/"}, "fields": {"kind,nextPageToken,items(bucket,name,generation,size,timeCreated)"}, "maxResults": {"1000"}}
	seen := map[string]bool{}
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, l.endpoint+"/storage/v1/b/"+url.PathEscape(l.bucket)+"/o?"+q.Encode(), nil)
		if err != nil {
			return errArchiveList
		}
		resp, err := l.client.Do(req)
		if err != nil {
			return errArchiveList
		}
		// Omitted items/token are valid on an empty/final page. Explicit null
		// is malformed and must not turn a partial list into a completed one.
		page := struct {
			Kind          string
			Items         []archiveListItem
			NextPageToken *string
		}{Items: []archiveListItem{}, NextPageToken: new(string)}
		dec := json.NewDecoder(resp.Body)
		dec.DisallowUnknownFields()
		valid := resp.StatusCode == http.StatusOK && dec.Decode(&page) == nil && page.Kind == "storage#objects" && dec.Decode(new(any)) == io.EOF
		resp.Body.Close()
		if !valid || page.Items == nil || page.NextPageToken == nil {
			return errArchiveList
		}
		for _, item := range page.Items {
			if item.Bucket != l.bucket || item.Name == "" || item.Generation == 0 || item.Size <= 0 || item.TimeCreated.IsZero() {
				return errArchiveList
			}
			if err := visit(loom.ArchiveObject{Key: item.Name, Generation: item.Generation, Size: item.Size, Created: item.TimeCreated}); err != nil {
				return err
			}
		}
		token := *page.NextPageToken
		if token == "" {
			return ctx.Err()
		}
		if seen[token] {
			return errArchiveList
		}
		seen[token] = true
		q.Set("pageToken", token)
	}
}
