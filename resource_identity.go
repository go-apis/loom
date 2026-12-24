package loom

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

const resourceIdentityVersion byte = 1

var errResourceIdentity = errors.New("loom: resource identity mismatch")

// resourceIdentityDigest encodes the version followed by the domain and
// individual components, each framed with an unsigned 64-bit big-endian
// byte length. String fields enter the digest exactly as supplied.
func resourceIdentityDigest(domain string, fields ...string) string {
	encoded := []byte{resourceIdentityVersion}
	encoded = appendResourceIdentityField(encoded, "loom-resource-"+domain)
	for _, field := range fields {
		encoded = appendResourceIdentityField(encoded, field)
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:])
}

func appendResourceIdentityField(dst []byte, field string) []byte {
	dst = binary.BigEndian.AppendUint64(dst, uint64(len(field)))
	return append(dst, field...)
}

func (c *Client) resourceScope(driver string) ResourceScope {
	return ResourceScope{InstallationID: c.resourceInstallationID.String(), Service: c.reg.Service, Driver: driver}
}

// newResourceKey derives the key from the attempt's provisioned scope and
// incarnation and the spec returned by prepareResourceSpec.
func newResourceKey(scope ResourceScope, incarnation uuid.UUID, aggregate, namespace string, id uuid.UUID, resource string, attempt int, validatedSpec json.RawMessage) (ResourceKey, error) {
	if incarnation == uuid.Nil || id == uuid.Nil || attempt < 1 {
		return ResourceKey{}, errResourceIdentity
	}
	canonical, err := canonicalResourceJSON(validatedSpec)
	if err != nil {
		return ResourceKey{}, err
	}
	owner := resourceIdentityDigest("owner", scope.InstallationID, scope.Service, scope.Driver,
		incarnation.String(), aggregate, namespace, id.String(), resource, strconv.Itoa(attempt))
	// Resource names in the schema already have a restricted alphabet. Use
	// only that component in the readable part, excluding namespace and spec.
	return ResourceKey{
		Scope: scope, Name: "loom-" + resource + "-" + owner,
		OwnerDigest: owner, SpecDigest: resourceIdentityDigest("spec", string(canonical)),
	}, nil
}

// verifyResourceHandle checks a newly started or found instance against the
// expected attempt. For first adoption the verified Ref is recorded under the
// current claim. Subsequent checks use verifyResourceInstance with that Ref.
// Drivers may shorten their backend display names. The Key they return must
// still carry the logical name and full digests from the instance's metadata.
func verifyResourceHandle(key ResourceKey, observed ResourceHandle) error {
	if observed.Key != key {
		return errResourceIdentity
	}
	_, err := canonicalResourceRef(observed.Ref)
	return err
}

// verifyResourceInstance requires an independently known instance as well as
// the exact attempt key. Use it before accepting observations or stopping an
// instance found again by a backend. Ref equality is JSON structural equality
// so serialization by a store does not change an instance's identity.
func verifyResourceInstance(expected, observed ResourceHandle) error {
	if expected.Key != observed.Key {
		return errResourceIdentity
	}
	want, err := canonicalResourceRef(expected.Ref)
	if err != nil {
		return err
	}
	got, err := canonicalResourceRef(observed.Ref)
	if err != nil || !bytes.Equal(want, got) {
		return errResourceIdentity
	}
	return nil
}

func canonicalResourceRef(raw json.RawMessage) ([]byte, error) {
	ref, err := canonicalResourceJSON(raw)
	if err != nil {
		return nil, errResourceIdentity
	}
	switch string(ref) {
	case "null", `""`, "{}", "[]": // names no instance
		return nil, errResourceIdentity
	}
	return ref, nil
}

// canonicalResourceJSON encodes equal JSON values as equal bytes: sorted
// fields, no insignificant space, one spelling of each string and number.
// The rules are fixed here, not left to encoding/json's escaping, because
// digests outlive a build. A jsonb round trip does not change the result.
func canonicalResourceJSON(raw json.RawMessage) ([]byte, error) {
	if !validResourceJSON(raw) {
		return nil, errResourceSpecJSON
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	out, err := appendCanonicalJSON(nil, dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errResourceSpecJSON
	}
	return out, nil
}

func appendCanonicalJSON(dst []byte, dec *json.Decoder) ([]byte, error) {
	token, err := dec.Token()
	if err != nil {
		return nil, errResourceSpecJSON
	}
	switch token := token.(type) {
	case nil:
		return append(dst, "null"...), nil
	case bool:
		return strconv.AppendBool(dst, token), nil
	case string:
		return appendCanonicalString(dst, token), nil
	case json.Number:
		return appendCanonicalNumber(dst, token.String())
	case json.Delim:
		if token == '[' {
			dst = append(dst, '[')
			for first := true; dec.More(); first = false {
				if !first {
					dst = append(dst, ',')
				}
				if dst, err = appendCanonicalJSON(dst, dec); err != nil {
					return nil, err
				}
			}
			return append(dst, ']'), closeResourceJSON(dec, ']')
		}
		fields := make(map[string][]byte)
		var names []string
		for dec.More() {
			token, err := dec.Token()
			name, ok := token.(string)
			if err != nil || !ok {
				return nil, errResourceSpecJSON
			}
			if _, duplicate := fields[name]; duplicate {
				return nil, errResourceSpecJSON
			}
			if fields[name], err = appendCanonicalJSON(nil, dec); err != nil {
				return nil, err
			}
			names = append(names, name)
		}
		slices.Sort(names)
		dst = append(dst, '{')
		for i, name := range names {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = append(appendCanonicalString(dst, name), ':')
			dst = append(dst, fields[name]...)
		}
		return append(dst, '}'), closeResourceJSON(dec, '}')
	}
	return nil, errResourceSpecJSON
}

// appendCanonicalString escapes only what JSON requires.
func appendCanonicalString(dst []byte, text string) []byte {
	const digits = "0123456789abcdef"
	dst = append(dst, '"')
	for i := range len(text) {
		switch b := text[i]; {
		case b == '"' || b == '\\':
			dst = append(dst, '\\', b)
		case b < 0x20:
			dst = append(dst, '\\', 'u', '0', '0', digits[b>>4], digits[b&0xf])
		default:
			dst = append(dst, b)
		}
	}
	return append(dst, '"')
}

// appendCanonicalNumber writes a number exactly, as an integer without
// trailing zeros and a decimal exponent: 1.50 is 15e-1. It never expands the
// exponent, so a short spec cannot ask for a huge number of digits.
func appendCanonicalNumber(dst []byte, text string) ([]byte, error) {
	exponent := new(big.Int)
	if i := strings.IndexAny(text, "eE"); i >= 0 {
		if _, ok := exponent.SetString(text[i+1:], 10); !ok {
			return nil, errResourceSpecJSON
		}
		text = text[:i]
	}
	text, negative := strings.CutPrefix(text, "-")
	whole, fraction, _ := strings.Cut(text, ".")
	digits := strings.TrimLeft(whole+fraction, "0")
	if digits == "" {
		return append(dst, '0'), nil
	}
	trimmed := strings.TrimRight(digits, "0")
	exponent.Add(exponent, big.NewInt(int64(len(digits)-len(trimmed)-len(fraction))))
	if negative {
		dst = append(dst, '-')
	}
	dst = append(dst, trimmed...)
	if exponent.Sign() != 0 {
		dst = exponent.Append(append(dst, 'e'), 10)
	}
	return dst, nil
}
