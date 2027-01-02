# Authorized large-file downloads

`Client.ServeFile` (behind the service's `GET /files` and the gateway's
`loomgraphql.Files`) now supports resumable and offloaded downloads.

## Byte ranges

- `DirBlobStore`: `Open` returns a seekable file, served with
  `http.ServeContent`, which handles `Range`, `If-Range`, multi-range,
  `206 Partial Content` and `416 Range Not Satisfiable`
  (`Content-Range: bytes */size`). `Accept-Ranges: bytes` is advertised.
- Remote stores implement `loom.RangeOpener` (`gcs`, `s3`):
  `OpenRange(ctx, key, offset, length)` issues an HTTP `Range` GET. A
  single-range request fetches exactly that window from storage. A 416
  reads nothing from storage, because the size comes from `Stat`.
- Other stores fall back to the old full-copy behaviour.

## Signed downloads (opt-in, off by default)

Stores implementing `loom.DownloadSigner` can redirect authorized GETs
to a short-lived signed URL for that one key. Storage then serves the
bytes and handles `Range` itself:

```go
s3.New(s3.Config{ /* … */ DownloadTTL: 5 * time.Minute })

sign, _ := gcs.RSASigner(serviceAccountPEM) // or an IAM signBlob call
gcs.New(ctx, gcs.Config{ /* … */
	DownloadTTL: 5 * time.Minute,
	SignerEmail: "loom@proj.iam.gserviceaccount.com",
	SignBytes:   sign,
})
```

- With `DownloadTTL` at 0, `SignDownload` returns `""` and `ServeFile`
  streams through the service as before. `gcs.New` returns an error
  if `DownloadTTL` is set without `SignerEmail`/`SignBytes`.
- TTL is capped at `loom.MaxDownloadTTL` (1h).
- The response is `307` with `Cache-Control: no-store`. The original
  filename travels as `response-content-disposition`, which the
  signature covers.
- HEAD is never redirected because a presigned GET does not validate
  HEAD.
- The signed URL is a bearer credential for one object until it
  expires.

## Authorization and shredding

- Callers must authorize the key before `ServeFile`. The gateway still
  checks the key's namespace segment with `decide` first, so URLs are
  only signed for readable keys.
- `ServeFile` rejects keys with empty, `.` or `..` segments (and
  backslashes or NUL bytes). Without this, `svc/ns1/../ns2/x` would
  pass an `ns1` check while a directory store resolved it into `ns2`.
- Every request `Stat`s first, so after `Shred` a download returns 404
  and no URL is signed for a deleted object.
- A URL signed before the shred stays valid until its TTL ends, but
  storage answers 404 because the object is gone.

## Limitations

- No ETag or Last-Modified is set yet, so `If-Range` validators never
  match and fall back to a full 200 (this is still correct).
- Signing uses the GCS XML endpoint (`DownloadEndpoint`, default
  `https://storage.googleapis.com`) and path-style S3 URLs. Bucket CORS
  must allow GET from UI origins for in-browser fetches. If the service has
  another origin than the UI, the redirected fetch says `Origin: null`, which
  a rule that names the UI refuses ([what to do](cors.md#what-it-does-not-do)).
- The gateway handler accepts only GET (not HEAD).
