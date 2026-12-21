# Provider imports: migration for developers and AI agents

This release removes four top-level packages. There are no compatibility
wrappers. Update Loom and its consumers together. The module is still
`github.com/go-apis/loom`; these are packages, not separate modules.

| Old import suffix | New suffix | Default identifier change |
| --- | --- | --- |
| `gblob` | `providers/gcs` | `gblob` → `gcs` |
| `gkms` | `providers/gkms` | `gkms` unchanged |
| `gpub` | `providers/pubsub` | `gpub` → `pubsub` |
| `s3blob` | `providers/s3` | `s3blob` → `s3` |

1. Search all Go modules, including tests, deployment tools, templates and
   scripts. Replace **exact** import paths. Do not rename a vendor SDK,
   bucket, subscription, environment variable, string data or database table.
2. Preserve explicit aliases. For a minimal patch, give each new import
   its previous local name. This also avoids collisions with cloud SDKs:

   ```go
   import (
       gblob "github.com/go-apis/loom/providers/gcs"
       "github.com/go-apis/loom/providers/gkms"
       gpub "github.com/go-apis/loom/providers/pubsub"
       s3blob "github.com/go-apis/loom/providers/s3"
   )
   ```

   Only import packages used by the file. Otherwise update qualifiers
   bound to that import, for example `gblob.New` becomes `gcs.New`.
3. Update paths such as `go test ./providers/gcs`. Fix generators at the
   source and regenerate; do not hand-edit their output. Run `gofmt`,
   `go mod tidy`, `go build ./...` and `go test ./...` in each module.

No storage migration, IAM changes or live cloud operations are required.
Existing log and error prefixes may retain the old names. Historical release
notes and measurements refer to packages as named at the time.
