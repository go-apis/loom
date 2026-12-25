package podman

import (
	"context"
	"errors"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/go-apis/loom"
)

// Container is a trusted container, configured by the service.
type Container struct {
	// Image must be present: it is never pulled. Name it by digest or ID to
	// keep the template from changing with a tag.
	Image      string
	Entrypoint []string // the image's by default
	Command    []string // the image's by default. Anyone who can inspect the container sees it: put no secret here
	Dir        string   // absolute working directory, the image's by default
	User       string   // the image's by default
	// SecretEnv maps variables of the container to the Podman secrets that
	// hold their values. The driver never sees the values.
	SecretEnv map[string]string
	Mounts    []Mount
}

// Mount binds a path of the host.
type Mount struct {
	Source, Target string // absolute
	ReadOnly       bool
}

// ContainerTemplate is a resource that is a single container.
type ContainerTemplate struct {
	Container
	NoNetwork bool
}

// PodTemplate is a resource that is a pod. The main container's state is the
// resource's: sidecars may end before it, or outlive it until the pod is
// stopped.
type PodTemplate struct {
	Main      Container
	Sidecars  []Container
	NoNetwork bool
}

// template is either kind, as the driver keeps it.
type template struct {
	pod       bool
	noNetwork bool
	main      Container
	sidecars  []Container
}

func (t template) containers() []Container { return append([]Container{t.main}, t.sidecars...) }

var (
	imageName  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/@-]{0,511}$`)
	secretName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,252}$`)
	variable   = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
)

func (c Container) validate() error {
	if !imageName.MatchString(c.Image) {
		return errors.New("an invalid image")
	}
	for _, text := range slices.Concat(c.Entrypoint, c.Command, []string{c.User}) {
		if strings.ContainsRune(text, 0) {
			return errors.New("a NUL byte in the command")
		}
	}
	if c.Dir != "" && !cleanPath(c.Dir) {
		return errors.New("Dir must be an absolute, clean path")
	}
	for name, secret := range c.SecretEnv {
		if !variable.MatchString(name) || !secretName.MatchString(secret) {
			return errors.New("an invalid secret reference")
		}
	}
	for _, m := range c.Mounts {
		if !cleanPath(m.Source) || !cleanPath(m.Target) || m.Target == "/" {
			return errors.New("mounts must have absolute, clean paths")
		}
	}
	return nil
}

func cleanPath(p string) bool {
	return path.IsAbs(p) && path.Clean(p) == p && !strings.ContainsRune(p, 0)
}

func (c Container) clone() Container {
	c.Entrypoint, c.Command = slices.Clone(c.Entrypoint), slices.Clone(c.Command)
	c.SecretEnv, c.Mounts = maps.Clone(c.SecretEnv), slices.Clone(c.Mounts)
	return c
}

type namespace struct {
	Mode string `json:"nsmode"`
}

type mount struct {
	Type        string   `json:"type"`
	Source      string   `json:"source"`
	Destination string   `json:"destination"`
	Options     []string `json:"options"`
}

// containerSpec and podSpec are the parts used of Podman's create requests.
type containerSpec struct {
	Name          string            `json:"name"`
	Pod           string            `json:"pod,omitempty"`
	Labels        map[string]string `json:"labels"`
	Image         string            `json:"image"`
	Entrypoint    []string          `json:"entrypoint,omitempty"`
	Command       []string          `json:"command,omitempty"`
	WorkDir       string            `json:"work_dir,omitempty"`
	User          string            `json:"user,omitempty"`
	SecretEnv     map[string]string `json:"secret_env,omitempty"`
	Mounts        []mount           `json:"mounts,omitempty"`
	RestartPolicy string            `json:"restart_policy"`
	Network       *namespace        `json:"netns,omitempty"`
}

type podSpec struct {
	Name          string            `json:"name"`
	Labels        map[string]string `json:"labels"`
	Hostname      string            `json:"hostname"`
	RestartPolicy string            `json:"restart_policy"`
	Network       *namespace        `json:"netns,omitempty"`
}

func network(none bool) *namespace {
	if none {
		return &namespace{Mode: "none"}
	}
	return nil
}

// specFor is the request for one container, without its image's ID.
func (c Container) specFor(key loom.ResourceKey, part, launch string) containerSpec {
	spec := containerSpec{
		Name: nameFor(key, part), Labels: labelsFor(key, part, launch),
		Entrypoint: c.Entrypoint, Command: c.Command, WorkDir: c.Dir, User: c.User, SecretEnv: c.SecretEnv,
		RestartPolicy: "no", // an exited container is never run again
	}
	for _, m := range c.Mounts {
		options := []string{"rbind"}
		if m.ReadOnly {
			options = append(options, "ro")
		}
		spec.Mounts = append(spec.Mounts, mount{Type: "bind", Source: m.Source, Destination: m.Target, Options: options})
	}
	return spec
}

// resolve finds the images and secrets of a template, and answers the images'
// IDs in the order of containers.
func (t template) resolve(ctx context.Context, a *api) ([]string, error) {
	var images []string
	for _, c := range t.containers() {
		id, err := a.imageID(ctx, c.Image)
		if err != nil {
			return nil, err
		}
		images = append(images, id)
		for _, secret := range c.SecretEnv {
			if err := a.secretExists(ctx, secret); err != nil {
				return nil, err
			}
		}
	}
	return images, nil
}
