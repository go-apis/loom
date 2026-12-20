package loom

import (
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"time"
)

// RangeOpener is implemented by remote stores that can read a byte
// window of an object (an HTTP Range request against GCS or S3).
// ServeFile uses it to answer client Range requests with 206 without
// pulling the whole object through the service.
type RangeOpener interface {
	// OpenRange streams length bytes starting at offset. Callers stay
	// within the size Stat reported.
	OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
}

// DownloadSigner is implemented by remote stores that can mint a
// short-lived, key-scoped signed GET URL so large private downloads go
// straight to storage (which handles Range itself). Signing is opt-in
// per store: SignDownload returns "" when the store is not configured
// for it, and ServeFile then streams through the service. filename, if
// set, is asked back as the response's Content-Disposition.
//
// A signed URL is a bearer credential for one object until it expires:
// ServeFile only signs after the caller authorized the key and Stat
// found the object, and stores bound the TTL (MaxDownloadTTL).
type DownloadSigner interface {
	SignDownload(ctx context.Context, key, filename string) (string, error)
}

// MaxDownloadTTL caps signed download URLs; both GCS V4 and S3 SigV4
// accept up to 7 days, but downloads should be short-lived.
const MaxDownloadTTL = time.Hour

// ClampDownloadTTL bounds a configured signed-download TTL: <= 0 stays
// 0 (signing disabled), anything above MaxDownloadTTL is capped.
func ClampDownloadTTL(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return 0
	}
	return min(ttl, MaxDownloadTTL)
}

// cleanBlobKey rejects keys whose segments a store could normalize
// ("svc/ns1/../ns2/x" passes a gateway's ns1 check but a directory
// store resolves it to ns2): empty, "." and ".." segments, and
// backslashes, which are separators on Windows.
func cleanBlobKey(key string) bool {
	if key == "" || strings.ContainsAny(key, "\\\x00") {
		return false
	}
	for seg := range strings.SplitSeq(key, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

// rangeReader adapts a RangeOpener to the io.ReadSeeker
// http.ServeContent wants. Seeks are free; the first Read after a seek
// opens a window from the current offset — bounded to the request's
// single range when it starts there, else to the end of the object.
type rangeReader struct {
	ctx                context.Context
	store              RangeOpener
	key                string
	size, off          int64
	hintStart, hintLen int64
	body               io.ReadCloser
}

func newRangeReader(ctx context.Context, store RangeOpener, key string, size int64, rangeHeader string) *rangeReader {
	rr := &rangeReader{ctx: ctx, store: store, key: key, size: size, hintStart: -1}
	if start, n, ok := singleRange(rangeHeader, size); ok {
		rr.hintStart, rr.hintLen = start, n
	}
	return rr
}

func (r *rangeReader) Seek(offset int64, whence int) (int64, error) {
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = r.off + offset
	case io.SeekEnd:
		abs = r.size + offset
	default:
		return 0, errors.New("loom: bad whence")
	}
	if abs < 0 {
		return 0, errors.New("loom: negative seek")
	}
	if abs != r.off && r.body != nil {
		r.body.Close()
		r.body = nil
	}
	r.off = abs
	return abs, nil
}

func (r *rangeReader) Read(p []byte) (int, error) {
	if r.off >= r.size {
		return 0, io.EOF
	}
	if r.body == nil {
		n := r.size - r.off
		if r.off == r.hintStart && r.hintLen > 0 && r.hintLen < n {
			n = r.hintLen
		}
		body, err := r.store.OpenRange(r.ctx, r.key, r.off, n)
		if err != nil {
			return 0, err
		}
		r.body = body
	}
	n, err := r.body.Read(p)
	r.off += int64(n)
	if err == io.EOF && r.off < r.size {
		// the window ended; reopen from here on the next Read
		r.body.Close()
		r.body = nil
		err = nil
		if n == 0 {
			return r.Read(p)
		}
	}
	return n, err
}

func (r *rangeReader) Close() error {
	if r.body == nil {
		return nil
	}
	err := r.body.Close()
	r.body = nil
	return err
}

// singleRange parses a one-range "bytes=" header against size; ok is
// false for absent, multi-range, malformed or unsatisfiable headers
// (http.ServeContent still answers those correctly — this is only a
// hint for how much to fetch).
func singleRange(h string, size int64) (start, length int64, ok bool) {
	spec, found := strings.CutPrefix(h, "bytes=")
	if !found || strings.Contains(spec, ",") {
		return 0, 0, false
	}
	a, b, found := strings.Cut(strings.TrimSpace(spec), "-")
	if !found {
		return 0, 0, false
	}
	if a == "" { // suffix: last b bytes
		n, err := strconv.ParseInt(b, 10, 64)
		if err != nil || n <= 0 {
			return 0, 0, false
		}
		n = min(n, size)
		return size - n, n, true
	}
	s, err := strconv.ParseInt(a, 10, 64)
	if err != nil || s < 0 || s >= size {
		return 0, 0, false
	}
	end := size - 1
	if b != "" {
		e, err := strconv.ParseInt(b, 10, 64)
		if err != nil || e < s {
			return 0, 0, false
		}
		end = min(e, size-1)
	}
	return s, end - s + 1, true
}
