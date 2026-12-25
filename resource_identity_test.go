package loom

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// shortNameBackend stores instances under a name cut to fit, so different
// owners land on one name. Only its metadata tells them apart.
type shortNameBackend struct {
	ResourceDriver
	limit     int
	instances map[string]ResourceHandle
}

func (b *shortNameBackend) short(key ResourceKey) string {
	return strings.ToLower(key.Name[:min(b.limit, len(key.Name))])
}

func (b *shortNameBackend) Find(_ context.Context, key ResourceKey) (ResourceHandle, bool, error) {
	h, ok := b.instances[b.short(key)]
	return h, ok, nil
}

type resourceOwner struct {
	installation, incarnation, id uuid.UUID
	service, driver               string
	aggregate, namespace          string
	resource                      string
	attempt                       int
}

func (o resourceOwner) key(t *testing.T, spec string) ResourceKey {
	t.Helper()
	c := &Client{reg: &Registry{Service: o.service}, resourceInstallationID: o.installation}
	key, err := newResourceKey(c.resourceScope(o.driver), o.incarnation, o.aggregate, o.namespace, o.id, o.resource, o.attempt, json.RawMessage(spec))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestResourceScope(t *testing.T) {
	base := resourceOwner{
		installation: uuid.MustParse("11111111-1111-4111-8111-111111111111"),
		incarnation:  uuid.MustParse("22222222-2222-4222-8222-222222222222"),
		id:           uuid.MustParse("33333333-3333-4333-8333-333333333333"),
		service:      "mesh", driver: "pod", aggregate: "Lease", namespace: "team-a", resource: "pod", attempt: 1,
	}
	const spec = `{"template":"worker","cpus":2}`
	own := base.key(t, spec)

	t.Run("encoding is pinned", func(t *testing.T) {
		// Computed outside Go. A change here orphans live work: it needs a
		// new version in internal/resourceid, not a new expected value.
		const owner = "e6365238809e85462e3cc0b646cdbdb00e3c42221d311c8fc3c40b697a37bfbd"
		const specDigest = "5115d808fcd7f464980b5f1beb680c3c7c0aa6500dd6d239fdbcc87528261e41"
		if own.OwnerDigest != owner || own.SpecDigest != specDigest || own.Name != "loom-pod-"+owner {
			t.Fatalf("identity changed: %+v", own)
		}
		want := ResourceScope{InstallationID: base.installation.String(), Service: "mesh", Driver: "pod"}
		if own.Scope != want {
			t.Fatalf("scope %+v", own.Scope)
		}
	})

	owners := map[string]resourceOwner{"base": base}
	vary := func(name string, change func(*resourceOwner)) {
		o := base
		change(&o)
		owners[name] = o
	}
	vary("namespace", func(o *resourceOwner) { o.namespace = "team-b" })
	vary("namespace case", func(o *resourceOwner) { o.namespace = "Team-A" })
	vary("namespace underscore", func(o *resourceOwner) { o.namespace = "team_a" })
	vary("namespace dot", func(o *resourceOwner) { o.namespace = "team.a" })
	vary("namespace slash", func(o *resourceOwner) { o.namespace = "team/a" })
	vary("namespace space", func(o *resourceOwner) { o.namespace = "team-a " })
	vary("namespace empty", func(o *resourceOwner) { o.namespace = "" })
	vary("installation", func(o *resourceOwner) { o.installation = uuid.New() })
	vary("incarnation", func(o *resourceOwner) { o.incarnation = uuid.New() })
	vary("service", func(o *resourceOwner) { o.service = "mesh2" })
	vary("service case", func(o *resourceOwner) { o.service = "Mesh" })
	vary("driver", func(o *resourceOwner) { o.driver = "proc" })
	vary("driver case", func(o *resourceOwner) { o.driver = "Pod" })
	vary("aggregate case", func(o *resourceOwner) { o.aggregate = "lease" })
	vary("aggregate", func(o *resourceOwner) { o.id = uuid.New() })
	vary("resource", func(o *resourceOwner) { o.resource = "egress" })
	vary("attempt", func(o *resourceOwner) { o.attempt = 2 })
	// The same text split at another boundary.
	vary("boundary", func(o *resourceOwner) { o.aggregate, o.namespace = "Leaseteam", "-a" })
	vary("delimiter in aggregate", func(o *resourceOwner) { o.aggregate, o.namespace = "Lease/team", "a" })
	vary("delimiter in namespace", func(o *resourceOwner) { o.aggregate, o.namespace = "Lease", "team/a/" })

	t.Run("owners never share an identity", func(t *testing.T) {
		names, digests := map[string]string{}, map[string]string{}
		for name, o := range owners {
			key := o.key(t, spec)
			if other, ok := digests[key.OwnerDigest]; ok {
				t.Errorf("%s and %s share an owner digest", name, other)
			}
			if other, ok := names[strings.ToLower(key.Name)]; ok {
				t.Errorf("%s and %s share an outside name", name, other)
			}
			digests[key.OwnerDigest], names[strings.ToLower(key.Name)] = name, name
			if len(key.OwnerDigest) != 64 || len(key.SpecDigest) != 64 {
				t.Errorf("%s: shortened digest: %+v", name, key)
			}
			if strings.Contains(strings.ToLower(key.Name), "team") {
				t.Errorf("%s: namespace in the outside name %q", name, key.Name)
			}
			if key != o.key(t, spec) {
				t.Errorf("%s: identity is not repeatable", name)
			}
		}
	})

	t.Run("a shared backend name is not ownership", func(t *testing.T) {
		// "loom-pod-" is common to every owner of a pod.
		backend := &shortNameBackend{limit: len("loom-pod-"), instances: map[string]ResourceHandle{}}
		live := ResourceHandle{Key: own, Ref: json.RawMessage(`{"uid":"a"}`)}
		backend.instances[backend.short(own)] = live
		for name, o := range owners {
			key := o.key(t, spec)
			found, ok, err := backend.Find(t.Context(), key)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				if o.resource == base.resource {
					t.Fatalf("%s: the names should collide", name)
				}
				continue
			}
			adopt := verifyResourceHandle(key, found)
			// A stop has the handle recorded for its own attempt, here with
			// the same Ref, as a backend that reuses a name or PID gives.
			stop := verifyResourceInstance(ResourceHandle{Key: key, Ref: live.Ref}, found)
			if name == "base" {
				if adopt != nil || stop != nil {
					t.Errorf("own instance refused: adopt=%v stop=%v", adopt, stop)
				}
			} else if !errors.Is(adopt, errResourceIdentity) || !errors.Is(stop, errResourceIdentity) {
				t.Errorf("%s took another owner's instance: adopt=%v stop=%v", name, adopt, stop)
			}
		}
	})

	t.Run("mismatched metadata", func(t *testing.T) {
		ref := json.RawMessage(`{"uid":"a","pid":7}`)
		expected := ResourceHandle{Key: own, Ref: ref}
		for name, change := range map[string]func(*ResourceKey){
			"installation":    func(k *ResourceKey) { k.Scope.InstallationID = uuid.NewString() },
			"service":         func(k *ResourceKey) { k.Scope.Service = "Mesh" },
			"driver":          func(k *ResourceKey) { k.Scope.Driver = "proc" },
			"shortened name":  func(k *ResourceKey) { k.Name = k.Name[:20] },
			"shortened owner": func(k *ResourceKey) { k.OwnerDigest = k.OwnerDigest[:63] },
			"owner case":      func(k *ResourceKey) { k.OwnerDigest = strings.ToUpper(k.OwnerDigest) },
			"no owner":        func(k *ResourceKey) { k.OwnerDigest = "" },
			"changed spec":    func(k *ResourceKey) { k.SpecDigest = base.key(t, `{"template":"other"}`).SpecDigest },
			"no spec":         func(k *ResourceKey) { k.SpecDigest = "" },
		} {
			observed := expected
			change(&observed.Key)
			if err := verifyResourceHandle(own, observed); !errors.Is(err, errResourceIdentity) {
				t.Errorf("%s: adopted: %v", name, err)
			}
			if err := verifyResourceInstance(expected, observed); !errors.Is(err, errResourceIdentity) {
				t.Errorf("%s: accepted for stop: %v", name, err)
			}
		}
	})

	t.Run("backend identity", func(t *testing.T) {
		expected := ResourceHandle{Key: own, Ref: json.RawMessage(`{"uid":"a","pid":70}`)}
		for _, same := range []string{`{"uid":"a","pid":70}`, `{ "pid": 7e1, "uid": "\u0061" }`} {
			if err := verifyResourceInstance(expected, ResourceHandle{Key: own, Ref: json.RawMessage(same)}); err != nil {
				t.Errorf("same instance %s refused: %v", same, err)
			}
		}
		for _, other := range []string{
			`{"uid":"b","pid":70}`, `{"uid":"A","pid":70}`, `{"uid":"a","pid":71}`, `{"uid":"a","pid":"70"}`,
			`{"uid":"a"}`, `{"uid":"a","pid":70,"x":null}`, `{"uid":"b","uid":"a","pid":70}`,
		} {
			if err := verifyResourceInstance(expected, ResourceHandle{Key: own, Ref: json.RawMessage(other)}); !errors.Is(err, errResourceIdentity) {
				t.Errorf("replacement %s accepted: %v", other, err)
			}
		}
		for _, none := range []string{``, `null`, `""`, `{}`, `[]`, `{`, `{"uid":"\ud800"}`} {
			h := ResourceHandle{Key: own, Ref: json.RawMessage(none)}
			if err := verifyResourceHandle(own, h); !errors.Is(err, errResourceIdentity) {
				t.Errorf("adopted without an instance identity %q: %v", none, err)
			}
			if err := verifyResourceInstance(h, h); !errors.Is(err, errResourceIdentity) {
				t.Errorf("stop without an instance identity %q: %v", none, err)
			}
		}
	})

	t.Run("spec digest", func(t *testing.T) {
		digest := func(spec string) string { return base.key(t, spec).SpecDigest }
		for _, pair := range [][2]string{
			{`{"a":1,"b":[true,null]}`, " {\"b\" : [true, null],\n\"a\":1}"},
			{`{"a":"<é\/\n"}`, `{"a":"\u003c\u00e9/\u000a"}`},
			// jsonb expands exponents.
			{`{"a":1.5e3,"b":-0,"c":12E-1}`, `{"a":1500,"b":0,"c":1.2}`},
			{`{"a":1e400}`, `{"a":10e399}`},
		} {
			if digest(pair[0]) != digest(pair[1]) {
				t.Errorf("equal specs differ: %s %s", pair[0], pair[1])
			}
		}
		distinct := map[string]string{}
		for _, spec := range []string{
			`{}`, `{"a":1}`, `{"a":-1}`, `{"a":10}`, `{"a":0.1}`, `{"a":"1"}`, `{"A":1}`, `{"a":[1]}`, `{"a":null}`, `{"a":{}}`, `{"a":[]}`,
			`{"a":9007199254740993}`, `{"a":9007199254740992}`, `{"a":[1,2]}`, `{"a":[2,1]}`, `{"a":[12]}`,
			`{"a":"x\",\"b\":\"y"}`, `{"a":"x","b":"y"}`, `{"a":1e99999999999999999999}`, `{"a":1e99999999999999999998}`,
		} {
			d := digest(spec)
			if other, ok := distinct[d]; ok {
				t.Errorf("%s and %s share a digest", spec, other)
			}
			distinct[d] = spec
		}
	})

	t.Run("incomplete owner", func(t *testing.T) {
		for name, o := range map[string]resourceOwner{
			"incarnation": {id: base.id, attempt: 1},
			"aggregate":   {incarnation: base.incarnation, attempt: 1},
			"attempt":     {incarnation: base.incarnation, id: base.id},
		} {
			if _, err := newResourceKey(own.Scope, o.incarnation, "Lease", "ns", o.id, "pod", o.attempt, json.RawMessage(spec)); err == nil {
				t.Errorf("made a key without %s", name)
			}
		}
	})
}
