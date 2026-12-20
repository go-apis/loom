package s3blob

import (
	"context"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
)

// OpenRange streams length bytes of key from offset with an HTTP Range
// request (loom.RangeOpener), so ServeFile can answer 206 without
// pulling the whole object.
func (s *Store) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length <= 0 {
		return io.NopCloser(http.NoBody), nil
	}
	h := http.Header{}
	h.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	resp, err := s.do(ctx, http.MethodGet, s.objectURL(key, nil), h, nil)
	if err != nil {
		return nil, err
	}
	switch {
	case resp.StatusCode == http.StatusPartialContent:
		return resp.Body, nil
	case resp.StatusCode == http.StatusOK && offset == 0:
		// the store ignored Range; trim the full body to the window
		return struct {
			io.Reader
			io.Closer
		}{io.LimitReader(resp.Body, length), resp.Body}, nil
	default:
		defer drain(resp)
		return nil, apiErr("open range "+key, resp)
	}
}

// SignDownload presigns a GET for one object (loom.DownloadSigner),
// valid for Config.DownloadTTL. Returns "" when signed downloads are not
// enabled. The filename is requested back as Content-Disposition via
// response-content-disposition, which is covered by the signature.
func (s *Store) SignDownload(ctx context.Context, key, filename string) (string, error) {
	if s.dlTTL <= 0 {
		return "", nil
	}
	q := url.Values{}
	if filename != "" {
		q.Set("response-content-disposition", mime.FormatMediaType("attachment", map[string]string{"filename": filename}))
	}
	u := s.objectURL(key, q)
	return s.sig.presign(http.MethodGet, *u, u.Host, s.dlTTL, s.now()), nil
}
