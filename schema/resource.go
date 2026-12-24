package schema

import (
	"cmp"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Resource describes an external resource owned by a @loop aggregate.
type Resource struct {
	Name         string `yaml:"name" json:"name"`
	Driver       string `yaml:"driver" json:"driver"`
	StartTimeout string `yaml:"start_timeout,omitempty" json:"start_timeout,omitempty"`
	StopTimeout  string `yaml:"stop_timeout,omitempty" json:"stop_timeout,omitempty"`
}

const (
	DefaultResourceStartTimeout = "5m"
	DefaultResourceStopTimeout  = "1m"
	ResourceNamePattern         = "[a-z][a-z0-9_]*"
)

var resourceName = regexp.MustCompile("^" + ResourceNamePattern + "$")

func ValidResourceName(name string) bool {
	return resourceName.MatchString(name)
}

// ParseResourceTimeout accepts positive durations, including the day suffix
// used by schedules and deadlines.
func ParseResourceTimeout(text string) (time.Duration, error) {
	value, unit := text, time.Duration(1)
	if days, ok := strings.CutSuffix(text, "d"); ok {
		value, unit = days+"h", 24
	}
	d, err := time.ParseDuration(value)
	if err != nil || d <= 0 || d > time.Duration(1<<63-1)/unit {
		return 0, fmt.Errorf("%q is not a positive duration (e.g. 30s, 5m, 1h, 1d)", text)
	}
	return d * unit, nil
}

// Timeouts returns the start and stop durations, applying defaults to
// omitted values in a compiled schema.
func (r Resource) Timeouts() (start, stop time.Duration, err error) {
	start, err = ParseResourceTimeout(cmp.Or(r.StartTimeout, DefaultResourceStartTimeout))
	if err != nil {
		return 0, 0, fmt.Errorf("resource %s start_timeout: %w", r.Name, err)
	}
	stop, err = ParseResourceTimeout(cmp.Or(r.StopTimeout, DefaultResourceStopTimeout))
	if err != nil {
		return 0, 0, fmt.Errorf("resource %s stop_timeout: %w", r.Name, err)
	}
	return start, stop, nil
}

func (a *Aggregate) validateResources() error {
	if len(a.Resources) == 0 {
		return nil
	}
	if !a.Loop {
		return fmt.Errorf("a resource belongs to a @loop aggregate")
	}
	seen := make(map[string]bool, len(a.Resources))
	for _, r := range a.Resources {
		if !ValidResourceName(r.Name) {
			return fmt.Errorf("resource name %q must match %s", r.Name, ResourceNamePattern)
		}
		if seen[r.Name] {
			return fmt.Errorf("resource %s is declared twice", r.Name)
		}
		if r.Driver == "" {
			return fmt.Errorf("resource %s requires a driver", r.Name)
		}
		if _, _, err := r.Timeouts(); err != nil {
			return err
		}
		seen[r.Name] = true
	}
	for _, ag := range a.Agents {
		if seen[ag.Name] {
			return fmt.Errorf("agent %s clashes with resource %s", ag.Name, ag.Name)
		}
	}
	return nil
}
