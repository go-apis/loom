package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/mediatype"
)

// ErrForeignObject marks a finalize signal for an object that is not one
// of this service's uploads (buckets are often shared): watchers skip it
// instead of retrying it forever.
var ErrForeignObject = errors.New("loom: not an upload object of this service")

// ErrUploadRejected marks a file the upload's schema does not take: larger
// than its max_bytes, or none of its media_types. The object is gone by
// then, so watchers skip it too.
var ErrUploadRejected = errors.New("loom: upload rejected")

// Large files never enter the event log or cross the bus: the runtime
// brokers a resumable upload session against a BlobStore (GCS in
// production, a local directory in dev) and the client sends its chunks
// directly to storage. What the domain sees is the upload's lifecycle,
// as commands the schema declares:
//
//	upload W9 {
//	  on started  -> RequestW9   // optional: session created
//	  on uploaded -> AttachW9    // required: object finalized, verified
//	  max_bytes: 10485760        // optional: larger files are refused
//	  media_types: ["application/pdf"] // optional: so are other types
//	}
//
// Both are ordinary commands of the enclosing aggregate/record with one
// required `file` field; loom fills the FileRef and dispatches. The
// `uploaded` dispatch is driven by the store's finalize signal (a GCS
// Object Finalize notification, or the dev store's last chunk), never by
// the client claiming it finished — the object is Stat'ed and the
// FileRef records what storage actually holds.
//
// Object keys are stream-prefixed (service/namespace/streamID/…), so
// Shred can erase a stream's files the same way it erases its @pii.

// FileRef is what a `file` schema field holds: a pointer to an object in
// the service's blob store. Events and states carry references; bytes
// stay in storage.
type FileRef struct {
	ID          uuid.UUID `json:"id"`
	Key         string    `json:"key"`
	Name        string    `json:"name,omitempty"`
	ContentType string    `json:"content_type,omitempty"`
	Size        int64     `json:"size"`
}

// UploadInit is what a BlobStore needs to open a resumable session —
// and what Put takes for a server-side write.
type UploadInit struct {
	Key         string
	Name        string // original filename, kept as object metadata
	ContentType string
	Size        int64
	// Origin is the browser origin the session is created for (CORS);
	// stores that don't bind sessions to origins may ignore it.
	Origin   string
	Metadata map[string]string
	// CacheControl is stored on the object verbatim (public assets set
	// immutable forever-cache headers); stores may ignore it.
	CacheControl string
}

// Upload protocols — the chunk dialect the client must speak against
// the session URL. The domain contract is provider-agnostic; this one
// field is where the storage provider shows through, so clients switch
// on it instead of assuming a dialect.
const (
	// ProtocolGCSResumable: one self-authenticating session URL; PUT
	// chunks with Content-Range, probe/resume via 308 + Range. Spoken by
	// gcs and DirBlobStore.
	ProtocolGCSResumable = "gcs-resumable"
	// ProtocolS3Multipart: the session URL is service-relative
	// (uploads/{token}); POST {url}/parts?n= for a presigned per-part
	// PUT URL, then POST {url}/complete with the collected ETags — the
	// completion call is server-side, verified via Stat, and doubles as
	// the finalize signal. Spoken by s3 (S3, R2, MinIO).
	ProtocolS3Multipart = "s3-multipart"
)

// UploadSession is the client's half of a resumable upload: speak
// Protocol against URL until the store reports completion.
type UploadSession struct {
	URL      string `json:"url"`
	Protocol string `json:"protocol"`
}

// BlobInfo describes a stored object.
type BlobInfo struct {
	Key         string
	Name        string
	ContentType string
	Size        int64
	Metadata    map[string]string
}

// BlobStore is the storage seam behind uploads, mirroring the Bus seam:
// gcs implements it on Google Cloud Storage, DirBlobStore on a local
// directory for dev and tests.
type BlobStore interface {
	// CreateUpload opens a resumable upload session for the object.
	CreateUpload(ctx context.Context, init UploadInit) (*UploadSession, error)
	// Put writes an object server-side in one call — the path for bytes
	// the SERVICE already holds (fetched images, thumbnails, generated
	// documents). Uploads exist for browser-sized files; Put is not
	// resumable and should stay under memory-sized payloads.
	Put(ctx context.Context, init UploadInit, body io.Reader) error
	// Stat describes an object; (nil, nil) means it does not exist.
	Stat(ctx context.Context, key string) (*BlobInfo, error)
	// Open streams an object's bytes.
	Open(ctx context.Context, key string) (io.ReadCloser, error)
	// Delete removes one object; deleting a missing object is not an error.
	Delete(ctx context.Context, key string) error
	// DeletePrefix removes every object under prefix (Shred's lever).
	DeletePrefix(ctx context.Context, prefix string) error
}

// PublicURLer is implemented by stores that can serve objects directly
// to browsers (a public bucket, a CDN domain). PublicURL returns the
// object's browser URL, or "" when the store has no public base
// configured — callers needing public assets check for "" loudly rather
// than serving broken links.
type PublicURLer interface {
	PublicURL(key string) string
}

// MultipartStore is the server half of the s3-multipart upload dialect:
// stores whose sessions have no single self-authenticating URL (S3, R2)
// implement it, and the API surface exposes the two extra endpoints the
// client needs — a presigned URL per part, and a completion call. The
// session string is the store-issued token from CreateUpload's URL;
// implementations must reject tampered tokens.
type MultipartStore interface {
	// SignPart returns a presigned URL the client PUTs part n's bytes to.
	SignPart(ctx context.Context, session string, part int) (string, error)
	// CompleteUpload assembles the parts and returns the finished
	// object's key — the caller then runs the finalize path, verifying
	// via Stat before any command is dispatched.
	CompleteUpload(ctx context.Context, session string, parts []CompletedPart) (string, error)
}

// CompletedPart names one uploaded part in a completion call.
type CompletedPart struct {
	Number int    `json:"number"`
	ETag   string `json:"etag"`
}

// UploadNotifier is implemented by stores that can signal finalized
// uploads in-process (the dev store). New registers FinalizeUpload with
// it automatically. Stores with out-of-band signals (GCS → Pub/Sub) are
// wired explicitly in the deployment instead — see gcs.Watch.
type UploadNotifier interface {
	NotifyUploads(finalize func(ctx context.Context, key string) error)
}

// UploadDef is the generated wiring for one schema `upload` block.
type UploadDef struct {
	Name  string
	Owner string // enclosing aggregate/record name
	// OnStarted optionally names the command dispatched when a session is
	// created; OnUploaded names the one dispatched when the object
	// finalizes. StartedField/UploadedField are their `file` fields' json
	// names.
	OnStarted     string
	StartedField  string
	OnUploaded    string
	UploadedField string
	// MaxBytes is the largest object the upload takes, 0 for no limit;
	// MediaTypes are the types it takes, none for any. Both are checked
	// against the stored object before OnUploaded is dispatched.
	MaxBytes   int64
	MediaTypes []string
}

func (r *Registry) uploadDef(name string) *UploadDef {
	for _, u := range r.Uploads {
		if u.Name == name {
			return u
		}
	}
	return nil
}

// UploadRequest asks for a new upload session against a declared upload.
type UploadRequest struct {
	Upload      string    `json:"upload"`
	Namespace   string    `json:"namespace"`
	StreamID    uuid.UUID `json:"id"`
	Name        string    `json:"name"`
	ContentType string    `json:"content_type"`
	Size        int64     `json:"size"`
	Origin      string    `json:"-"`
}

// Upload is a created session: the file identity the domain will see,
// the URL the client uploads chunks to, and the protocol to speak at it.
type Upload struct {
	File     FileRef `json:"file"`
	URL      string  `json:"url"`
	Protocol string  `json:"protocol"`
}

const (
	metaUpload = "loom_upload"
	metaName   = "loom_name"
	metaFileID = "loom_file_id"
)

// uploadKey is the object key layout. The service/namespace/streamID
// prefix is load-bearing: Shred deletes by it.
func (c *Client) uploadKey(namespace string, streamID, fileID uuid.UUID, upload string) string {
	return fmt.Sprintf("%s/%s/%s/%s/%s", c.reg.Service, namespace, streamID, upload, fileID)
}

func (c *Client) shredPrefix(namespace string, streamID uuid.UUID) string {
	return fmt.Sprintf("%s/%s/%s/", c.reg.Service, namespace, streamID)
}

// CreateUpload opens a resumable session for a schema-declared upload
// and, if the upload declares `on started`, dispatches that command in
// the caller's metadata context. The session URL goes back to the
// client; nothing further happens until storage reports the object
// finalized.
func (c *Client) CreateUpload(ctx context.Context, req UploadRequest) (*Upload, error) {
	ctx, leave, err := c.enter(ctx, "create upload")
	if err != nil {
		return nil, err
	}
	defer leave()
	def := c.reg.uploadDef(req.Upload)
	if def == nil {
		return nil, fmt.Errorf("loom: unknown upload %q", req.Upload)
	}
	if c.blobs == nil {
		return nil, fmt.Errorf("loom: upload %s: Config.Blobs is not set", req.Upload)
	}
	if req.Namespace == "" || req.StreamID == uuid.Nil {
		return nil, fmt.Errorf("loom: upload %s needs a namespace and a stream id", req.Upload)
	}
	if req.Size <= 0 {
		return nil, fmt.Errorf("loom: upload %s needs a positive size", req.Upload)
	}
	// what the client says of the file only refuses it early: the stored
	// bytes are checked whatever was said here
	if err := def.checkSize(req.Size); err != nil {
		return nil, err
	}
	if req.ContentType != "" {
		if err := def.checkType(req.ContentType); err != nil {
			return nil, err
		}
	}

	fileID := uuid.New()
	ref := FileRef{
		ID:          fileID,
		Key:         c.uploadKey(req.Namespace, req.StreamID, fileID, def.Name),
		Name:        req.Name,
		ContentType: req.ContentType,
		Size:        req.Size,
	}
	sess, err := c.blobs.CreateUpload(ctx, UploadInit{
		Key:         ref.Key,
		Name:        req.Name,
		ContentType: req.ContentType,
		Size:        req.Size,
		Origin:      req.Origin,
		Metadata: map[string]string{
			metaUpload: def.Name,
			metaName:   req.Name,
			metaFileID: fileID.String(),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("loom: upload %s: %w", req.Upload, err)
	}
	if sess.Protocol == "" {
		return nil, fmt.Errorf("loom: upload %s: the blob store returned no protocol — clients must know the chunk dialect", req.Upload)
	}
	if def.OnStarted != "" {
		cmd, err := c.uploadCommand(def.OnStarted, def.StartedField, req.Namespace, req.StreamID, ref)
		if err != nil {
			return nil, err
		}
		if err := c.Dispatch(ctx, cmd); err != nil {
			return nil, fmt.Errorf("loom: upload %s: %s: %w", req.Upload, def.OnStarted, err)
		}
	}
	return &Upload{File: ref, URL: sess.URL, Protocol: sess.Protocol}, nil
}

// FinalizeUpload reacts to storage reporting an object complete: verify
// it exists and is a file the upload takes, rebuild the FileRef from what
// storage actually holds, and dispatch the upload's `on uploaded` command.
// At-least-once callers are expected (Pub/Sub redelivers); dispatches dedup
// on the object key like foreign-event deliveries do.
//
// An object over the upload's max_bytes, or whose bytes are none of its
// media_types, is deleted and answered with ErrUploadRejected, now and at
// every redelivery.
func (c *Client) FinalizeUpload(ctx context.Context, key string) error {
	ctx, leave, err := c.enter(ctx, "finalize upload")
	if err != nil {
		return err
	}
	defer leave()
	upload, namespace, streamID, err := c.parseUploadKey(key)
	if err != nil {
		return err
	}
	def := c.reg.uploadDef(upload)
	if def == nil {
		return fmt.Errorf("loom: finalize %s: unknown upload %q", key, upload)
	}
	info, err := c.blobs.Stat(ctx, key)
	if err != nil {
		return fmt.Errorf("loom: finalize %s: %w", key, err)
	}
	if info == nil {
		rejected, err := c.alreadyProcessed(ctx, rejectedUploads, key)
		if err != nil {
			return err
		}
		if rejected {
			return fmt.Errorf("loom: finalize %s: %w: %s refused it before", key, ErrUploadRejected, def.Name)
		}
		return fmt.Errorf("loom: finalize %s: object does not exist", key)
	}

	done, err := c.alreadyProcessed(ctx, "uploads", key)
	if err != nil || done {
		return err
	}

	contentType, err := c.checkStored(ctx, def, info)
	if errors.Is(err, ErrUploadRejected) {
		return c.rejectUpload(ctx, key, err)
	}
	if err != nil {
		return fmt.Errorf("loom: finalize %s: %w", key, err)
	}

	fileID, _ := uuid.Parse(info.Metadata[metaFileID])
	ref := FileRef{
		ID:          fileID,
		Key:         key,
		Name:        info.Metadata[metaName],
		ContentType: contentType,
		Size:        info.Size,
	}
	cmd, err := c.uploadCommand(def.OnUploaded, def.UploadedField, namespace, streamID, ref)
	if err != nil {
		return err
	}
	ctx = WithMeta(ctx, Metadata{
		CorrelationID: MetaFrom(ctx).CorrelationID,
		CausationID:   "upload:" + key,
		Actor:         MetaFrom(ctx).Actor,
	})
	if err := c.Dispatch(ctx, cmd); err != nil {
		return fmt.Errorf("loom: finalize %s: %s: %w", key, def.OnUploaded, err)
	}
	return c.markProcessed(ctx, "uploads", key)
}

// rejectedUploads is the loom_dedup process of refused objects: once the
// object is deleted, a redelivered signal has nothing else to know it by.
const rejectedUploads = "uploads-rejected"

// rejectUpload deletes a refused object and answers reason. The receipt goes
// first, so there is never an object missing without one.
func (c *Client) rejectUpload(ctx context.Context, key string, reason error) error {
	if err := c.markProcessed(ctx, rejectedUploads, key); err != nil {
		return err
	}
	if err := c.blobs.Delete(ctx, key); err != nil {
		return fmt.Errorf("loom: finalize %s: delete the rejected object: %w", key, err)
	}
	return fmt.Errorf("loom: finalize %s: %w", key, reason)
}

func (u *UploadDef) checkSize(size int64) error {
	if u.MaxBytes > 0 && size > u.MaxBytes {
		return fmt.Errorf("%w: %s takes at most %d bytes, got %d", ErrUploadRejected, u.Name, u.MaxBytes, size)
	}
	return nil
}

func (u *UploadDef) checkType(contentType string) error {
	if len(u.MediaTypes) > 0 && !mediatype.In(u.MediaTypes, contentType) {
		return fmt.Errorf("%w: %s takes %s, got %s", ErrUploadRejected, u.Name, strings.Join(u.MediaTypes, ", "), contentType)
	}
	return nil
}

// checkStored holds a stored object against its upload's limits: the size is
// the store's own count, the type is read off the leading bytes. It answers
// the content type to record, which is the one the client gave unless the
// bytes say otherwise.
func (c *Client) checkStored(ctx context.Context, def *UploadDef, info *BlobInfo) (string, error) {
	if err := def.checkSize(info.Size); err != nil {
		return "", err
	}
	if len(def.MediaTypes) == 0 {
		return info.ContentType, nil
	}
	head, err := c.blobHead(ctx, info)
	if err != nil {
		return "", fmt.Errorf("read the stored bytes: %w", err)
	}
	actual := mediatype.Sniff(head)
	if err := def.checkType(actual); err != nil {
		return "", err
	}
	if mediatype.Same(info.ContentType, actual) {
		return info.ContentType, nil
	}
	return actual, nil
}

// blobHead reads the leading bytes of an object that its type is told by.
func (c *Client) blobHead(ctx context.Context, info *BlobInfo) ([]byte, error) {
	head := make([]byte, min(info.Size, mediatype.SniffLen))
	if len(head) == 0 {
		return head, nil
	}
	var body io.ReadCloser
	var err error
	if ro, ok := c.blobs.(RangeOpener); ok {
		body, err = ro.OpenRange(ctx, info.Key, 0, int64(len(head)))
	} else {
		body, err = c.blobs.Open(ctx, info.Key)
	}
	if err != nil {
		return nil, err
	}
	defer body.Close()
	_, err = io.ReadFull(body, head)
	return head, err
}

// parseUploadKey inverts uploadKey: service/namespace/streamID/upload/fileID.
func (c *Client) parseUploadKey(key string) (upload, namespace string, streamID uuid.UUID, err error) {
	parts := strings.Split(key, "/")
	if len(parts) != 5 || parts[0] != c.reg.Service {
		return "", "", uuid.Nil, fmt.Errorf("%w: %q (service %s)", ErrForeignObject, key, c.reg.Service)
	}
	id, err := uuid.Parse(parts[2])
	if err != nil {
		return "", "", uuid.Nil, fmt.Errorf("%w: %q: bad stream id", ErrForeignObject, key)
	}
	return parts[3], parts[1], id, nil
}

// uploadCommand builds a lifecycle command: target plus the single
// `file` field the schema validated it to have.
func (c *Client) uploadCommand(name, field, namespace string, streamID uuid.UUID, ref FileRef) (Command, error) {
	raw, err := json.Marshal(map[string]any{
		"aggregate_id": streamID,
		"namespace":    namespace,
		field:          ref,
	})
	if err != nil {
		return nil, err
	}
	var def func() Command
	if _, cd := c.reg.aggregateForCommand(name); cd != nil {
		def = cd.New
	} else if _, rd := c.reg.recordForCommand(name); rd != nil {
		def = rd.New
	} else {
		return nil, fmt.Errorf("loom: upload dispatches unknown command %s", name)
	}
	cmd := def()
	return cmd, json.Unmarshal(raw, cmd)
}
