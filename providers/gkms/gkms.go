// Package gkms implements loom.KeyWrapper on Cloud KMS. Per-stream data
// keys are envelope-wrapped by a KMS key that never leaves Google's
// infrastructure: the service holds only short-lived DEKs in memory, key
// use is IAM-gated per service account and audit-logged, and revoking a
// compromised service is an IAM change, not a key rotation.
//
// Wiring: create a keyring + symmetric key and grant the runtime service
// account roles/cloudkms.cryptoKeyEncrypterDecrypter, then
//
//	keys, err := gkms.New(ctx, "projects/P/locations/L/keyRings/R/cryptoKeys/K")
//	loom.New(loom.Config{ ..., Keys: keys })
//
// To move from one KMS key to another, NewMulti opens what any of several has
// wrapped. Together with keys of another kind, such as LocalKeys, use loom.MultiKeys. `loom rewrap`
// then wraps the stored DEKs again in place, and sealed fields are untouched. That alone is
// not safe while services run: loom.Rewrap has the steps, and docs/notes/key-move.md the runbook.
//
// On PostgreSQL Loom caches unwrapped DEKs, so KMS sees roughly one Decrypt per stream
// per process lifetime, and with several keys one for each that refuses before it. On SQLite it sees one for each use.
package gkms

import (
	"context"
	"fmt"

	kms "cloud.google.com/go/kms/apiv1"
	"cloud.google.com/go/kms/apiv1/kmspb"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/go-apis/loom"
)

// Keys wraps loom data keys with a Cloud KMS crypto key.
type Keys struct {
	client *kms.KeyManagementClient
	name   string // projects/P/locations/L/keyRings/R/cryptoKeys/K
}

// New connects to Cloud KMS with ambient credentials (ADC).
func New(ctx context.Context, cryptoKey string) (*Keys, error) {
	if cryptoKey == "" {
		return nil, fmt.Errorf("gkms: crypto key resource name is required")
	}
	client, err := kms.NewKeyManagementClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("gkms: %w", err)
	}
	return &Keys{client: client, name: cryptoKey}, nil
}

func (k *Keys) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	resp, err := k.client.Encrypt(ctx, &kmspb.EncryptRequest{Name: k.name, Plaintext: dek})
	if err != nil {
		return nil, fmt.Errorf("gkms: wrap: %w", marked(err))
	}
	return resp.Ciphertext, nil
}

func (k *Keys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	resp, err := k.client.Decrypt(ctx, &kmspb.DecryptRequest{Name: k.name, Ciphertext: wrapped})
	if err != nil {
		return nil, fmt.Errorf("gkms: unwrap: %w", marked(err))
	}
	return resp.Plaintext, nil
}

func (k *Keys) Close() error { return k.client.Close() }

// marked adds loom.ErrKeysUnavailable to err unless Cloud KMS has judged the request.
func marked(err error) error {
	if refused(err) {
		return err
	}
	return fmt.Errorf("%w: %w", loom.ErrKeysUnavailable, err)
}

// refused reports that Cloud KMS has judged the request and says no, so that the same one gets
// the same answer. Whatever is not known to be that counts as passing, such as UNAVAILABLE,
// DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED (a quota), CANCELLED, INTERNAL, an error without a
// status, and UNAUTHENTICATED, which is also what a failure to fetch a token gives.
func refused(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.InvalidArgument, // another key has wrapped it, or it is damaged
		codes.NotFound,         // no such key
		codes.PermissionDenied: // no right to use it
		return true
	case codes.FailedPrecondition: // the key version is disabled or destroyed, or see below
		return !externalFailure(st)
	}
	return false
}

// externalFailure reports that a key in an external key manager (Cloud EKM) could not be asked. Cloud KMS
// gives FAILED_PRECONDITION for that too, and only the type of a violation tells it apart:
// https://cloud.google.com/kms/docs/reference/ekm_errors and, for a manager in a VPC,
// https://cloud.google.com/kms/docs/troubleshoot-ekm-vpc
func externalFailure(st *status.Status) bool {
	for _, detail := range st.Details() {
		failure, ok := detail.(*errdetails.PreconditionFailure)
		if !ok {
			continue
		}
		for _, v := range failure.GetViolations() {
			switch v.GetType() {
			case "EXTERNAL_RESOURCE_EXHAUSTED", "UNREACHABLE_NETWORK", "OVERLOADED_EKM", "TIMEOUT", "REQUEST_CANCELLED", // "Retriable errors"
				"DNS", "SD_RESOURCE_PERMISSION_DENIED", "SD_RESOURCE_MALFORMED", "TLS_CERT", "UNEXPECTED_RESPONSE", "EXTERNAL_SERVER_ERROR", "UNEXPECTED_ERROR": // no answer about the key
				return true
			}
		}
	}
	return false
}
