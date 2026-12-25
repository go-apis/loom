package loom

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxResourceSpecBytes = 64 << 10

var (
	errResourceSpecSize   = errors.New("loom: resource spec exceeds 64 KiB")
	errResourceSpecJSON   = errors.New("loom: resource spec must be a valid JSON object with distinct fields")
	errResourceSpecMarker = errors.New("loom: resource spec contains a Loom secret or PII marker")
	errResourceSpecRef    = errors.New("loom: resource spec contains an invalid or unauthorized secret reference")
	errResourceSpecSchema = errors.New("loom: resource spec does not match the driver's schema")
	resourceReferenceName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_.-]{0,127}$`)
)

// ResourceSecretRef names a configured alias the driver resolves at launch.
// Its JSON representation is {"secret_ref":"alias"}. The object must contain
// only this field. Use it in a typed spec wherever a secret is needed.
type ResourceSecretRef struct {
	Name string `json:"secret_ref"`
}

func (r *ResourceSecretRef) UnmarshalJSON(raw []byte) error {
	type reference ResourceSecretRef
	var ref reference
	if err := DecodeResourceSpec(raw, &ref); err != nil || !resourceReferenceName.MatchString(ref.Name) {
		return errResourceSpecRef
	}
	*r = ResourceSecretRef(ref)
	return nil
}

// DecodeResourceSpec decodes a JSON object into a typed driver spec and
// rejects unknown fields. Drivers should use typed structs for nested objects
// and validate required fields and trusted template names in ValidateSpec.
func DecodeResourceSpec(spec json.RawMessage, dst any) error {
	v := reflect.ValueOf(dst)
	if v.Kind() != reflect.Pointer || v.IsNil() || v.Elem().Kind() != reflect.Struct {
		return errResourceSpecSchema
	}
	if raw := bytes.TrimSpace(spec); len(raw) == 0 || raw[0] != '{' || !validResourceJSON(spec) {
		return errResourceSpecJSON
	}
	dec := json.NewDecoder(bytes.NewReader(spec))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return errResourceSpecSchema
	}
	return nil
}

func resourceReferenceSet(names []string) (map[string]struct{}, error) {
	if len(names) == 0 {
		return nil, nil
	}
	refs := make(map[string]struct{}, len(names))
	for _, name := range names {
		if !resourceReferenceName.MatchString(name) {
			return nil, errors.New("loom: invalid alias in Config.ResourceSecretRefs")
		}
		refs[name] = struct{}{}
	}
	return refs, nil
}

// prepareResourceSpec is the validation boundary before an intent can be
// persisted. The returned bytes are owned by Loom. No driver I/O takes place.
func (c *Client) prepareResourceSpec(driver string, spec any) (json.RawMessage, error) {
	return validateResourceSpec(c.resourceDrivers[driver], c.resourceSecretRefs, spec)
}

func validateResourceSpec(d ResourceDriver, refs map[string]struct{}, spec any) (json.RawMessage, error) {
	if d == nil {
		return nil, errors.New("loom: resource driver is not registered for this service")
	}
	// Measure raw input before json.Marshal can compact it.
	var raw []byte
	switch spec := spec.(type) {
	case json.RawMessage:
		raw = spec
	case *json.RawMessage:
		if spec != nil {
			raw = *spec
		}
	default:
		var err error
		raw, err = json.Marshal(spec)
		if err != nil {
			return nil, errResourceSpecJSON
		}
	}
	if len(raw) > maxResourceSpecBytes {
		return nil, errResourceSpecSize
	}
	if !validResourceJSON(raw) {
		return nil, errResourceSpecJSON
	}
	raw = bytes.Clone(raw)
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return nil, errResourceSpecJSON
	}
	if err := checkResourceObject(dec, refs); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errResourceSpecJSON
	}
	if err := d.ValidateSpec(bytes.Clone(raw)); err != nil {
		return nil, errResourceSpecSchema
	}
	return raw, nil
}

// PostgreSQL jsonb requires surrogate escapes to be paired. encoding/json
// accepts lone surrogates and replaces them when decoding strings.
func validResourceJSON(raw []byte) bool {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return false
	}
	for {
		i := bytes.IndexByte(raw, '\\')
		if i < 0 {
			return true
		}
		escape := raw[i+1]
		raw = raw[i+2:]
		if escape != 'u' {
			continue
		}
		code, _ := strconv.ParseUint(string(raw[:4]), 16, 16)
		raw = raw[4:]
		switch {
		case code >= 0xdc00 && code <= 0xdfff:
			return false
		case code >= 0xd800 && code <= 0xdbff:
			if len(raw) < 6 || raw[0] != '\\' || raw[1] != 'u' {
				return false
			}
			low, _ := strconv.ParseUint(string(raw[2:6]), 16, 16)
			if low < 0xdc00 || low > 0xdfff {
				return false
			}
			raw = raw[6:]
		}
	}
}

func checkResourceObject(dec *json.Decoder, refs map[string]struct{}) error {
	seen := make(map[string]struct{})
	hasRef := false
	for dec.More() {
		token, err := dec.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return errResourceSpecJSON
		}
		if err := checkResourceString(key); err != nil {
			return err
		}
		folded := strings.Map(foldResourceField, key)
		if _, duplicate := seen[folded]; duplicate {
			return errResourceSpecJSON
		}
		seen[folded] = struct{}{}
		if strings.EqualFold(key, "secret_ref") {
			token, err := dec.Token()
			alias, ok := token.(string)
			if key != "secret_ref" || err != nil || !ok {
				return errResourceSpecRef
			}
			if _, allowed := refs[alias]; !allowed {
				return errResourceSpecRef
			}
			hasRef = true
			continue
		}
		if err := checkResourceValue(dec, refs); err != nil {
			return err
		}
	}
	if hasRef && len(seen) != 1 {
		return errResourceSpecRef
	}
	return closeResourceJSON(dec, '}')
}

func checkResourceValue(dec *json.Decoder, refs map[string]struct{}) error {
	token, err := dec.Token()
	if err != nil {
		return errResourceSpecJSON
	}
	switch token := token.(type) {
	case string:
		return checkResourceString(token)
	case json.Delim:
		switch token {
		case '{':
			return checkResourceObject(dec, refs)
		case '[':
			for dec.More() {
				if err := checkResourceValue(dec, refs); err != nil {
					return err
				}
			}
			return closeResourceJSON(dec, ']')
		default:
			return errResourceSpecJSON
		}
	}
	return nil
}

func closeResourceJSON(dec *json.Decoder, end json.Delim) error {
	if token, err := dec.Token(); err != nil || token != end {
		return errResourceSpecJSON
	}
	return nil
}

func checkResourceString(text string) error {
	if strings.Contains(text, piiPrefix) || strings.Contains(text, "secret:sha256:") {
		return errResourceSpecMarker
	}
	if strings.ContainsRune(text, 0) {
		return errResourceSpecJSON
	}
	return nil
}

// encoding/json accepts case-insensitive field names. Fold names when checking
// duplicates so two spellings cannot set the same typed field.
func foldResourceField(r rune) rune {
	for {
		next := unicode.SimpleFold(r)
		if next <= r {
			return next
		}
		r = next
	}
}
