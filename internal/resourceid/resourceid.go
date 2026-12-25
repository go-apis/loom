// Package resourceid is the one source of the names and digests that identify
// held resources to a backend. The runtime writes and checks them with it, and
// loomtest plants instances with it. A change here orphans live work: it needs
// a new version.
package resourceid

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	version byte = 1
	prefix       = "loom-"
)

// MaxResourceName is the longest name of a resource, in bytes. It is the one
// definition of the limit: an instance under a longer name would be started,
// and then not be recognized as Loom's.
const MaxResourceName = 128

// ValidResourceName reports that a resource's name can be part of an outside
// name. The schema language allows less: lowercase, with a letter first.
func ValidResourceName(name string) bool {
	return name != "" && len(name) <= MaxResourceName &&
		strings.Trim(name, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") == ""
}

// ValidLabel reports that a service or driver name comes back unchanged from
// the labels and records in which drivers keep an instance's scope. JSON
// replaces what is not UTF-8, and then the instance belongs to another scope.
func ValidLabel(text string) bool {
	return text != "" && utf8.ValidString(text) && !strings.ContainsRune(text, 0)
}

// Digest encodes the version followed by the domain and individual
// components, each framed with an unsigned 64-bit big-endian byte length.
// String fields enter the digest exactly as supplied.
func Digest(domain string, fields ...string) string {
	encoded := appendField([]byte{version}, "loom-resource-"+domain)
	for _, field := range fields {
		encoded = appendField(encoded, field)
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:])
}

func appendField(dst []byte, field string) []byte {
	dst = binary.BigEndian.AppendUint64(dst, uint64(len(field)))
	return append(dst, field...)
}

// Attempt is everything that makes one attempt's identity unique.
type Attempt struct {
	Installation, Service, Driver    string
	Incarnation                      string
	Aggregate, Namespace, InstanceID string
	Resource                         string
	Number                           int
}

// Identity is the outside name of the attempt's instance and the digests its
// metadata carries. spec is canonical JSON. Only the resource's name, whose
// alphabet the schema restricts, is readable in the outside name.
func (a Attempt) Identity(spec string) (name, owner, specDigest string) {
	owner = Digest("owner", a.Installation, a.Service, a.Driver, a.Incarnation,
		a.Aggregate, a.Namespace, a.InstanceID, a.Resource, strconv.Itoa(a.Number))
	return prefix + a.Resource + "-" + owner, owner, Digest("spec", spec)
}

// Complete reports that an instance's metadata has every part of what Identity
// answers, and that they agree. A name alone never does.
func Complete(name, owner, spec string) bool {
	digest := func(s string) bool { return len(s) == 64 && strings.Trim(s, "0123456789abcdef") == "" }
	resource, ok := strings.CutPrefix(name, prefix)
	if !ok || !digest(owner) || !digest(spec) {
		return false
	}
	resource, ok = strings.CutSuffix(resource, "-"+owner)
	return ok && ValidResourceName(resource)
}
