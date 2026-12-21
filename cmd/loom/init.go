package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-apis/loom/skill"
)

func runInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("init wants exactly one argument: the service name")
	}
	service := fs.Arg(0)

	if _, err := os.Stat("loom.yml"); err == nil {
		return fmt.Errorf("loom.yml already exists")
	}
	if err := os.MkdirAll("schema", 0o755); err != nil {
		return err
	}
	cfgYaml := "schema: schema/\n" // every *.loom under schema/; a new aggregate is a new file
	if err := os.WriteFile("loom.yml", []byte(cfgYaml), 0o644); err != nil {
		return err
	}
	skeleton := fmt.Sprintf(`service %s

// Declare aggregates, events, and reactions, then run: loom generate
//
// aggregate Thing {
//   state {
//     status: string
//   }
//   command CreateThing -> ThingCreated
//   event ThingCreated { status: string! }
// }
`, service)
	schemaPath := filepath.Join("schema", service+".loom")
	if err := os.WriteFile(schemaPath, []byte(skeleton), 0o644); err != nil {
		return err
	}
	fmt.Printf("initialised %s: loom.yml + %s\n", service, schemaPath)
	if err := pinGenerator("go.mod", os.Stdout); err != nil {
		return err
	}
	// and the agent skill, unless the repository already carries one
	root := repoRoot(".")
	if _, err := os.Stat(filepath.Join(root, skill.Path)); os.IsNotExist(err) {
		return writeSkill(root, os.Stdout)
	}
	return nil
}
