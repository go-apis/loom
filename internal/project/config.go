package project

// Config describes loom.yml. Everything except schema has a default.
type Config struct {
	// Schema is a directory of .loom files, a single file, or a glob.
	Schema    string `yaml:"schema"`
	Module    string `yaml:"module,omitempty"`
	Package   string `yaml:"package,omitempty"`
	Generated string `yaml:"generated,omitempty"`
	// Layout: "flat" (default) or "folders" (stubs in aggregates/,
	// records/, policies/, processes/ packages).
	Layout string `yaml:"layout,omitempty"`
	// Wire, with layout folders, names a directory for a generated
	// package that wires implementations into the registry by
	// convention, one file per declaration (`wire: wire`).
	Wire string `yaml:"wire,omitempty"`
	// SplitGenerated isolates shared model declarations and table DDL by name.
	SplitGenerated bool `yaml:"split_generated,omitempty"`
	// Target picks the SQL dialect tables_gen.sql is generated for:
	// "postgres" (default) or "sqlite".
	Target string `yaml:"target,omitempty"`
}
