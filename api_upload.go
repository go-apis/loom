package loom

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

func (c *Client) apiCreateUpload(w http.ResponseWriter, r *http.Request) {
	var req UploadRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Origin = r.Header.Get("Origin")
	ctx := WithMeta(r.Context(), Metadata{
		CorrelationID: r.Header.Get("X-Correlation-Id"),
		Actor:         r.Header.Get("X-Actor"),
	})
	up, err := c.CreateUpload(ctx, req)
	if err != nil {
		apiError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, up)
}

// apiUploadPart and apiUploadComplete are the s3-multipart dialect's
// service half: stores without a self-authenticating session URL
// (MultipartStore) sign each part on demand and assemble on completion.
// Completion is the finalize signal — server-side and Stat-verified,
// never the client's claim.
func (c *Client) apiUploadPart(w http.ResponseWriter, r *http.Request) {
	ms, ok := c.blobs.(MultipartStore)
	if !ok {
		apiError(w, http.StatusNotFound, "the blob store has no multipart dialect")
		return
	}
	n, err := strconv.Atoi(r.URL.Query().Get("n"))
	if err != nil || n < 1 {
		apiError(w, http.StatusBadRequest, "part number ?n= must be a positive integer")
		return
	}
	u, err := ms.SignPart(r.Context(), r.PathValue("session"), n)
	if err != nil {
		apiError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"url": u})
}

func (c *Client) apiUploadComplete(w http.ResponseWriter, r *http.Request) {
	ms, ok := c.blobs.(MultipartStore)
	if !ok {
		apiError(w, http.StatusNotFound, "the blob store has no multipart dialect")
		return
	}
	var body struct {
		Parts []CompletedPart `json:"parts"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	r, leave, ok := c.apiEnter(w, r, "finalize upload")
	if !ok {
		return
	}
	defer leave()
	key, err := ms.CompleteUpload(r.Context(), r.PathValue("session"), body.Parts)
	if err != nil {
		apiError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	ctx := WithMeta(r.Context(), Metadata{
		CorrelationID: r.Header.Get("X-Correlation-Id"),
		Actor:         r.Header.Get("X-Actor"),
	})
	if err := c.FinalizeUpload(ctx, key); err != nil {
		if errors.Is(err, ErrForeignObject) || errors.Is(err, ErrUploadRejected) {
			apiError(w, http.StatusUnprocessableEntity, err.Error())
			return
		}
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "uploaded", "key": key})
}

func (c *Client) apiGetFile(w http.ResponseWriter, r *http.Request) {
	c.ServeFile(w, r, r.URL.Query().Get("key"))
}

// ServeFile streams one stored file with its content type, length, and
// original filename. It backs the service's GET /files and the
// gateway's — services can stay private; the gateway reaches storage
// through the same client, and callers authorize the key (namespace)
// before calling.
//
// Byte ranges (Range / If-Range, 206 and 416) are honored for seekable
// stores (DirBlobStore) and stores implementing RangeOpener (gcs,
// s3), so large downloads can resume. When the store implements
// DownloadSigner and is configured for it, a GET is answered with a 307
// to a short-lived signed storage URL for this one key instead of
// copying bytes through the service; HEAD is always served locally.
// The object is Stat'ed first either way, so a shredded file is a 404,
// never a freshly signed dead link.
func (c *Client) ServeFile(w http.ResponseWriter, r *http.Request, key string) {
	if c.blobs == nil || !cleanBlobKey(key) {
		apiError(w, http.StatusNotFound, "not found")
		return
	}
	info, err := c.blobs.Stat(r.Context(), key)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if info == nil {
		apiError(w, http.StatusNotFound, "not found")
		return
	}
	name := info.Metadata[metaName]
	if ds, ok := c.blobs.(DownloadSigner); ok && r.Method == http.MethodGet {
		u, err := ds.SignDownload(r.Context(), key, name)
		if err != nil {
			apiError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if u != "" {
			w.Header().Set("Cache-Control", "no-store")
			http.Redirect(w, r, u, http.StatusTemporaryRedirect)
			return
		}
	}
	if info.ContentType != "" {
		w.Header().Set("Content-Type", info.ContentType)
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	if name != "" {
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", name))
	}
	if ro, ok := c.blobs.(RangeOpener); ok {
		rr := newRangeReader(r.Context(), ro, key, info.Size, r.Header.Get("Range"))
		defer rr.Close()
		http.ServeContent(w, r, "", time.Time{}, rr)
		return
	}
	body, err := c.blobs.Open(r.Context(), key)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	defer body.Close()
	if seeker, ok := body.(io.ReadSeeker); ok {
		http.ServeContent(w, r, "", time.Time{}, seeker)
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
	_, _ = io.Copy(w, body)
}
