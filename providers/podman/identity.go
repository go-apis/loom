package podman

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/go-apis/loom"
)

const (
	containers = "containers"
	pods       = "pods"
)

// The labels of everything the driver creates. Together they are the whole
// resource key. They hold neither the spec nor the namespace of its loop.
const (
	labelPrefix       = "io.github.go-apis.loom."
	labelVersion      = labelPrefix + "version"
	labelInstallation = labelPrefix + "installation"
	labelService      = labelPrefix + "service"
	labelDriver       = labelPrefix + "driver"
	labelName         = labelPrefix + "name"
	labelOwner        = labelPrefix + "owner"
	labelSpec         = labelPrefix + "spec"
	// labelPart is what the object is to the resource: "container" or "pod"
	// for the resource itself, "main" or "sidecar-N" for a container in a pod.
	labelPart = labelPrefix + "part"
	// labelLaunch is unique to one call of Start, which thereby knows its own
	// work when a reply is lost.
	labelLaunch = labelPrefix + "launch"

	identityVersion = "1"
	partContainer   = "container"
	partPod         = "pod"
	partMain        = "main"
	partSidecar     = "sidecar-"
)

var (
	objectID   = regexp.MustCompile(`^[0-9a-f]{64}$`)
	digest     = objectID
	sidecar    = regexp.MustCompile(`^sidecar-[0-9]+$`)
	outside    = regexp.MustCompile(`^loom-[a-zA-Z0-9_.-]+$`)
	errKey     = errors.New("podman: invalid resource key")
	errHandle  = errors.New("podman: invalid resource handle")
	errForeign = errors.New("podman: the labels, name or ID do not match the resource")
)

// identity is a handle's Ref: one immutable object.
type identity struct {
	Kind string `json:"kind"` // "container" or "pod"
	ID   string `json:"id"`
}

func (i identity) path() string { return i.Kind + "s" }

func validKey(key loom.ResourceKey) error {
	s := key.Scope
	if s.InstallationID == "" || s.Service == "" || s.Driver == "" || !outside.MatchString(key.Name) ||
		!digest.MatchString(key.OwnerDigest) || !digest.MatchString(key.SpecDigest) {
		return errKey
	}
	return nil
}

func labelsFor(key loom.ResourceKey, part, launch string) map[string]string {
	return map[string]string{
		labelVersion:      identityVersion,
		labelInstallation: key.Scope.InstallationID,
		labelService:      key.Scope.Service,
		labelDriver:       key.Scope.Driver,
		labelName:         key.Name,
		labelOwner:        key.OwnerDigest,
		labelSpec:         key.SpecDigest,
		labelPart:         part,
		labelLaunch:       launch,
	}
}

func scopeOf(labels map[string]string) loom.ResourceScope {
	return loom.ResourceScope{InstallationID: labels[labelInstallation], Service: labels[labelService], Driver: labels[labelDriver]}
}

func nameFor(key loom.ResourceKey, part string) string {
	if part == partContainer || part == partPod {
		return key.Name
	}
	return key.Name + "-" + part
}

// claimed reads the key and part an object's labels claim. Labels can be
// copied, by a commit or a clone, so the object must also bear the name.
func claimed(o object) (key loom.ResourceKey, part string, err error) {
	key = loom.ResourceKey{Scope: scopeOf(o.labels), Name: o.labels[labelName], OwnerDigest: o.labels[labelOwner], SpecDigest: o.labels[labelSpec]}
	part = o.labels[labelPart]
	valid := validKey(key) == nil && o.labels[labelVersion] == identityVersion && o.name == nameFor(key, part)
	switch {
	case part == partPod:
		valid = valid && o.kind == pods
	case part == partContainer:
		valid = valid && o.kind == containers && o.pod == ""
	case part == partMain || sidecar.MatchString(part):
		valid = valid && o.kind == containers && o.pod != ""
	default:
		valid = false
	}
	if !valid {
		return loom.ResourceKey{}, "", errForeign
	}
	return key, part, nil
}

// inDoubt has a refusal name the objects it is about, by nothing but their
// kind and ID.
func inDoubt(err error, objects ...object) error {
	var refused loom.ResourceInventoryRefused
	for _, o := range objects {
		if id := o.identity(); objectID.MatchString(id.ID) {
			refused.Objects = append(refused.Objects, loom.ResourceObject{Kind: id.Kind, ID: id.ID})
		}
	}
	if len(refused.Objects) == 0 {
		return err
	}
	return fmt.Errorf("%w: %w", err, &refused)
}

// verify checks that an object is the given part of the resource.
func verify(o object, key loom.ResourceKey, part string) error {
	if k, p, err := claimed(o); err != nil || k != key || p != part {
		return errForeign
	}
	return nil
}

// mayBeMain reports that a container in a pod claims to be a main container,
// whatever its name, or bears labels of ours and does not say what else it is.
// One without any was added by somebody else.
func mayBeMain(o object) bool {
	for label := range o.labels {
		if strings.HasPrefix(label, labelPrefix) {
			return !sidecar.MatchString(o.labels[labelPart])
		}
	}
	return false
}

// handle names an object that is a resource itself.
func handle(o object, key loom.ResourceKey) (loom.ResourceHandle, error) {
	ref, err := json.Marshal(o.identity())
	return loom.ResourceHandle{Key: key, Ref: ref}, err
}

func (o object) identity() identity {
	return identity{Kind: strings.TrimSuffix(o.kind, "s"), ID: o.id}
}

func parseHandle(h loom.ResourceHandle) (identity, error) {
	var id identity
	if err := validKey(h.Key); err != nil {
		return id, err
	}
	dec := json.NewDecoder(bytes.NewReader(h.Ref))
	dec.DisallowUnknownFields()
	if dec.Decode(&id) != nil || dec.More() || id.Kind != partContainer && id.Kind != partPod || !objectID.MatchString(id.ID) {
		return id, errHandle
	}
	return id, nil
}
