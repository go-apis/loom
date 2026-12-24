package podman

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/go-apis/loom"
)

// Watch follows the events of the scope's containers. A hint has the key of
// the resource and no Ref: only Alive says how it stands. The channel closes
// when the stream ends or cannot be read, and the caller subscribes anew.
func (d *Driver) Watch(ctx context.Context, scope loom.ResourceScope) (<-chan loom.ResourceHandle, error) {
	filters, err := json.Marshal(map[string][]string{
		"type":  {"container"}, // events of pods have no labels
		"label": {labelInstallation + "=" + scope.InstallationID},
	})
	if err != nil {
		return nil, err
	}
	res, err := d.api.send(ctx, "events", http.MethodGet, "/events", url.Values{"stream": {"true"}, "filters": {string(filters)}}, nil)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != http.StatusOK {
		res.Body.Close()
		return nil, &refusal{op: "events", status: res.StatusCode}
	}
	hints := make(chan loom.ResourceHandle, 64)
	go func() {
		defer close(hints)
		defer res.Body.Close() // ctx ends the read, too
		follow(ctx, res.Body, scope, hints)
	}()
	return hints, nil
}

func follow(ctx context.Context, stream io.Reader, scope loom.ResourceScope, hints chan<- loom.ResourceHandle) {
	dec := json.NewDecoder(stream)
	for {
		var event struct {
			Action string
			Actor  struct{ Attributes map[string]string }
		}
		if dec.Decode(&event) != nil {
			return
		}
		// Checks and commands run in a container do not change its state.
		if strings.HasPrefix(event.Action, "exec") || strings.HasPrefix(event.Action, "health_status") {
			continue
		}
		labels := event.Actor.Attributes
		key := loom.ResourceKey{Scope: scopeOf(labels), Name: labels[labelName], OwnerDigest: labels[labelOwner], SpecDigest: labels[labelSpec]}
		if key.Scope != scope || validKey(key) != nil {
			continue
		}
		select {
		case hints <- loom.ResourceHandle{Key: key}:
		case <-ctx.Done():
			return
		}
	}
}
