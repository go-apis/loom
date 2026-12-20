package gblob

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

// SignBytesFunc RSA-SHA256-signs a V4 string-to-sign as the service
// account named by Config.SignerEmail: RSASigner for a key file, or a
// call to the IAM Credentials signBlob API for keyless deployments.
type SignBytesFunc func(ctx context.Context, b []byte) ([]byte, error)

// RSASigner returns a SignBytesFunc over a PEM private key (the
// "private_key" of a service account JSON key; PKCS#8 or PKCS#1).
func RSASigner(pemKey []byte) (SignBytesFunc, error) {
	block, _ := pem.Decode(pemKey)
	if block == nil {
		return nil, errors.New("gblob: signer: no PEM block")
	}
	var key *rsa.PrivateKey
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rk, ok := k.(*rsa.PrivateKey)
		if !ok {
			return nil, errors.New("gblob: signer: not an RSA key")
		}
		key = rk
	} else if k, err2 := x509.ParsePKCS1PrivateKey(block.Bytes); err2 == nil {
		key = k
	} else {
		return nil, fmt.Errorf("gblob: signer: %w", err)
	}
	return func(_ context.Context, b []byte) ([]byte, error) {
		sum := sha256.Sum256(b)
		return rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	}, nil
}

// OpenRange streams length bytes of key from offset with an HTTP Range
// request (loom.RangeOpener), so ServeFile can answer 206 without
// pulling the whole object.
func (s *Store) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length <= 0 {
		return io.NopCloser(http.NoBody), nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.objectURL(key)+"?alt=media", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	switch {
	case resp.StatusCode == http.StatusPartialContent:
		return resp.Body, nil
	case resp.StatusCode == http.StatusOK && offset == 0:
		return struct {
			io.Reader
			io.Closer
		}{io.LimitReader(resp.Body, length), resp.Body}, nil
	default:
		defer drain(resp)
		return nil, apiErr("open range "+key, resp)
	}
}

// SignDownload mints a V4 signed GET URL (GOOG4-RSA-SHA256) for one
// object, valid for Config.DownloadTTL (loom.DownloadSigner). Returns ""
// when signed downloads are not enabled.
func (s *Store) SignDownload(ctx context.Context, key, filename string) (string, error) {
	if s.dlTTL <= 0 {
		return "", nil
	}
	now := s.now().UTC()
	date := now.Format("20060102")
	scope := date + "/auto/storage/goog4_request"
	q := url.Values{}
	q.Set("X-Goog-Algorithm", "GOOG4-RSA-SHA256")
	q.Set("X-Goog-Credential", s.signerEmail+"/"+scope)
	q.Set("X-Goog-Date", now.Format("20060102T150405Z"))
	q.Set("X-Goog-Expires", strconv.Itoa(int(s.dlTTL.Seconds())))
	q.Set("X-Goog-SignedHeaders", "host")
	if filename != "" {
		q.Set("response-content-disposition", mime.FormatMediaType("attachment", map[string]string{"filename": filename}))
	}
	path := "/" + v4Escape(s.bucket, false) + "/" + v4Escape(key, true)
	query := v4Query(q)
	canonical := "GET\n" + path + "\n" + query + "\n" +
		"host:" + s.dlBase.Host + "\n\nhost\nUNSIGNED-PAYLOAD"
	sum := sha256.Sum256([]byte(canonical))
	sts := "GOOG4-RSA-SHA256\n" + q.Get("X-Goog-Date") + "\n" + scope + "\n" + hex.EncodeToString(sum[:])
	sig, err := s.signBytes(ctx, []byte(sts))
	if err != nil {
		return "", fmt.Errorf("gblob: sign download %s: %w", key, err)
	}
	return s.dlBase.Scheme + "://" + s.dlBase.Host + path + "?" + query + "&X-Goog-Signature=" + hex.EncodeToString(sig), nil
}

// v4Escape percent-encodes everything but RFC 3986 unreserved
// characters (and '/' in object paths), as V4 canonical requests require.
func v4Escape(s string, keepSlash bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' ||
			c == '-' || c == '.' || c == '_' || c == '~' || (keepSlash && c == '/') {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func v4Query(q url.Values) string {
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, v4Escape(k, false)+"="+v4Escape(q.Get(k), false))
	}
	return strings.Join(parts, "&")
}
