package compat

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// Write renders a complete report in human or json format.
func (r Report) Write(w io.Writer, format string) error {
	switch format {
	case "json":
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(r)
	case "human":
		var out strings.Builder
		status := "compatible"
		if r.Breaking {
			status = "breaking"
		}
		fmt.Fprintf(&out, "%s (%d changes)\n", status, len(r.Changes))
		for _, c := range r.Changes {
			target := c.Declaration
			if c.Path != "" {
				target += "." + c.Path
			}
			fmt.Fprintf(&out, "%s %s %s", c.Severity, target, c.Rule)
			if c.Before != "" {
				fmt.Fprintf(&out, " from %q", c.Before)
			}
			if c.After != "" {
				fmt.Fprintf(&out, " to %q", c.After)
			}
			out.WriteByte('\n')
			if len(c.Impact) > 0 {
				fmt.Fprintf(&out, "  downstream: %s\n", strings.Join(c.Impact, ", "))
			}
		}
		_, err := io.WriteString(w, out.String())
		return err
	default:
		return fmt.Errorf("unknown compat format %q", format)
	}
}
