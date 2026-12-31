package gen

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/go-apis/loom/schema"
)

// GraphQL renders the service as a GraphQL SDL fragment for a gqlgen
// gateway: state types, command inputs → mutations, list/get queries with a
// generic filter input, entity watches → subscriptions. The gateway's
// resolvers are thin calls to the service's Loom HTTP API.
func GraphQL(s *schema.Schema) ([]byte, error) {
	enums := map[string]bool{}
	for _, e := range s.Enums {
		enums[e.Name] = true
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Generated from the %s service's .loom schema by loom graphql. DO NOT EDIT.\n\n", s.Service)
	b.WriteString("scalar UUID\nscalar Time\nscalar Map\n")
	if usesPayload(s, (*schema.Payload).IsJSON) {
		b.WriteString("\"\"\"any JSON value, its numbers kept as they were written\"\"\"\nscalar JSON\n")
	}
	b.WriteString("scalar Long\n\n\"\"\"a namespace name; list fields also accept * for every namespace (needs all-namespace access)\"\"\"\nscalar Namespace\n\n")

	b.WriteString(`input FilterInput {
  field: String!
  op: FilterOp!
  value: String!
}

enum FilterOp {
  EQ
  NE
  GT
  GTE
  LT
  LTE
  LIKE
}

enum LiveChangeKind {
  ADDED
  CHANGED
  REMOVED
}

type DispatchResult {
  status: String!
}

`)

	if usesRoles(s) {
		// @role mirrors the schema's command gating: the caller must hold
		// one of the named roles in the target namespace (Access.Roles).
		b.WriteString("\"\"\"the caller needs one of these roles in the target namespace\"\"\"\ndirective @role(anyOf: [String!]!) on FIELD_DEFINITION\n\n")
	}

	if usesFiles(s) {
		// FileRef is what a `file` field holds; UploadSession is what the
		// upload mutations return. size rides Long: GraphQL Int is 32-bit.
		b.WriteString(`type FileRef {
  id: UUID!
  key: String!
  name: String
  contentType: String
  size: Long!
  downloadUrl: String!
}

input FileRefInput {
  id: UUID!
  key: String!
  name: String
  contentType: String
  size: Long!
}

type UploadSession {
  file: FileRef!
  url: String!
  protocol: String!
}

`)
	}

	for _, e := range s.Enums {
		fmt.Fprintf(&b, "enum %s {\n", e.Name)
		for _, v := range e.Values {
			fmt.Fprintf(&b, "  %s\n", v)
		}
		b.WriteString("}\n\n")
	}
	gqlReadInputs(&b, s)
	readTypes, pages := readOutputs(s)
	for _, t := range s.Types {
		if readTypes[t.Name] {
			gqlReadType(&b, t, pages[t.Name], enums)
		} else {
			gqlType(&b, "type", t.Name, t.Payload, enums)
		}
		gqlType(&b, "input", t.Name+"Input", t.Payload, enums)
	}
	for _, a := range s.Aggregates {
		gqlType(&b, "type", a.Name, a.State, enums)
		if a.Table {
			gqlLiveTypes(&b, a.Name)
		}
	}
	for _, r := range s.Records {
		gqlType(&b, "type", r.Name, r.State, enums)
		gqlLiveTypes(&b, r.Name)
	}
	for _, e := range s.Entities {
		gqlType(&b, "type", e.Name, e.State, enums)
		gqlLiveTypes(&b, e.Name)
	}
	if len(s.Series) > 0 {
		// the shared series shapes: bucketed aggregation rows and the
		// append/retract results
		b.WriteString(`enum SeriesBucketInterval {
  HOUR
  DAY
  WEEK
  MONTH
  YEAR
  ALL
}

type SeriesBucket {
  t: Time!
  group: Map
  count: Long!
  avg: Float
  min: Float
  max: Float
  last: Float
  percentiles: Map
}

type SeriesAppendResult {
  inserted: Long!
  total: Long!
}

type SeriesRetractResult {
  deleted: Long!
  total: Long!
}

`)
	}
	for _, sr := range s.Series {
		// row output fields stay nullable like entity rows (a column added
		// later is NULL for older rows); the append input carries the
		// schema's required markers
		gqlType(&b, "type", sr.Name, &schema.Payload{Type: "object", Properties: sr.State.Properties}, enums)
		gqlType(&b, "input", sr.Name+"Input", sr.State, enums)
	}

	var mutations []string
	addCommands := func(cmds []*schema.Command, keyed string) {
		for _, c := range cmds {
			gqlCommandInput(&b, c, keyed, enums)
			// a @plan command's mutation answers what it would do; runPlan runs it
			result := "DispatchResult"
			if c.Plan {
				result = "Plan"
			}
			mutations = append(mutations, fmt.Sprintf("  %s(input: %sInput!): %s!%s", lowerFirst(c.Name), c.Name, result, roleDirective(c)))
		}
	}
	addUploads := func(uploads []*schema.Upload) {
		for _, u := range uploads {
			fmt.Fprintf(&b, "input Create%sUploadInput {\n  namespace: Namespace!\n  id: UUID!\n  name: String\n  contentType: String\n  size: Long!\n}\n\n", u.Name)
			mutations = append(mutations, fmt.Sprintf("  create%sUpload(input: Create%sUploadInput!): UploadSession!", u.Name, u.Name))
		}
	}
	for _, a := range s.Aggregates {
		addCommands(a.Commands, gqlNaturalKey(&b, a.Name, a.Key, a.State, enums))
		addUploads(a.Uploads)
	}
	for _, r := range s.Records {
		addCommands(r.Commands, gqlNaturalKey(&b, r.Name, r.Key, r.State, enums))
		addUploads(r.Uploads)
	}

	var queries, subscriptions []string
	for _, a := range s.Aggregates {
		gate := rolesDirective(a.ReadRoles)
		queries = append(queries, fmt.Sprintf("  %s(namespace: Namespace!, %s): %s%s", lowerFirst(a.Name), gqlIdentity(a.Name, a.Key), a.Name, gate))
		subscriptions = append(subscriptions, fmt.Sprintf("  %sChanged(namespace: Namespace!, %s): %s%s", lowerFirst(a.Name), gqlIdentity(a.Name, a.Key), a.Name, gate))
		if a.Table {
			// @table: the state mirror serves entity-style list reads
			queries = append(queries, fmt.Sprintf("  %ss(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int, after: String): [%s!]!%s", lowerFirst(a.Name), a.Name, gate))
			subscriptions = append(subscriptions, fmt.Sprintf("  %ssChanged(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int, after: String): [%s!]!%s", lowerFirst(a.Name), a.Name, gate))
			subscriptions = append(subscriptions, fmt.Sprintf("  %ssPaged(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int): %sLivePage!%s", lowerFirst(a.Name), a.Name, gate))
			subscriptions = append(subscriptions, fmt.Sprintf("  %ssDelta(namespace: Namespace!, where: [FilterInput!], limit: Int): %sLiveDelta!%s", lowerFirst(a.Name), a.Name, gate))
			subscriptions = append(subscriptions, fmt.Sprintf("  %ssAdded(namespace: Namespace!, where: [FilterInput!], limit: Int, after: String): [%s!]!%s", lowerFirst(a.Name), a.Name, gate))
		}
	}
	for _, r := range s.Records {
		gate := rolesDirective(r.ReadRoles)
		queries = append(queries,
			fmt.Sprintf("  %s(namespace: Namespace!, %s): %s%s", lowerFirst(r.Name), gqlIdentity(r.Name, r.Key), r.Name, gate),
			fmt.Sprintf("  %ss(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int, after: String): [%s!]!%s", lowerFirst(r.Name), r.Name, gate))
		subscriptions = append(subscriptions,
			fmt.Sprintf("  %ssChanged(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int, after: String): [%s!]!%s", lowerFirst(r.Name), r.Name, gate),
			fmt.Sprintf("  %ssPaged(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int): %sLivePage!%s", lowerFirst(r.Name), r.Name, gate),
			fmt.Sprintf("  %ssDelta(namespace: Namespace!, where: [FilterInput!], limit: Int): %sLiveDelta!%s", lowerFirst(r.Name), r.Name, gate))
	}
	for _, e := range s.Entities {
		gate := rolesDirective(e.ReadRoles)
		queries = append(queries,
			fmt.Sprintf("  %s(namespace: Namespace!, id: UUID!): %s%s", lowerFirst(e.Name), e.Name, gate),
			fmt.Sprintf("  %ss(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int, after: String): [%s!]!%s", lowerFirst(e.Name), e.Name, gate))
		subscriptions = append(subscriptions,
			fmt.Sprintf("  %sChanged(namespace: Namespace!, id: UUID!): %s%s", lowerFirst(e.Name), e.Name, gate),
			fmt.Sprintf("  %ssChanged(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int, after: String): [%s!]!%s", lowerFirst(e.Name), e.Name, gate),
			fmt.Sprintf("  %ssPaged(namespace: Namespace!, where: [FilterInput!], order: String, limit: Int): %sLivePage!%s", lowerFirst(e.Name), e.Name, gate),
			fmt.Sprintf("  %ssDelta(namespace: Namespace!, where: [FilterInput!], limit: Int): %sLiveDelta!%s", lowerFirst(e.Name), e.Name, gate))
	}

	queries = append(queries, gqlReads(s, enums)...)

	for _, sr := range s.Series {
		queries = append(queries,
			fmt.Sprintf("  %ss(namespace: Namespace!, where: [FilterInput!], since: Time, until: Time, order: String, limit: Int, offset: Int): [%s!]!", lowerFirst(sr.Name), sr.Name),
			fmt.Sprintf("  %sBuckets(namespace: Namespace!, value: String!, bucket: SeriesBucketInterval!, by: [String!], percentiles: [Float!], where: [FilterInput!], since: Time, until: Time, limit: Int): [SeriesBucket!]!", lowerFirst(sr.Name)))
		mutations = append(mutations,
			fmt.Sprintf("  append%ss(namespace: Namespace!, rows: [%sInput!]!): SeriesAppendResult!", sr.Name, sr.Name),
			fmt.Sprintf("  retract%ss(namespace: Namespace!, rows: [%sInput!]!): SeriesRetractResult!", sr.Name, sr.Name))
	}

	if usesPlans(s) {
		b.WriteString(`"""one command a reaction decided to dispatch when the plan ran it"""
type PlannedDispatch {
  command: String!
  data: Map
  namespace: Namespace!
  targetId: UUID!
  how: String!
  at: Time
}

"""one thing that reacts to a planned event, and what it decided when the plan ran it"""
type PlannedReaction {
  kind: String!
  name: String!
  service: String
  dispatches: [String!]!
  effects: [String!]!
  entity: String
  outcome: String
  detail: String
  commands: [PlannedDispatch!]!
  calls: [String!]!
}

"""one event running a planned command would lead to"""
type PlannedEvent {
  type: String!
  data: Map
  aggregate: String!
  aggregateId: UUID!
  command: String!
  cause: String
  published: Boolean!
  reactions: [PlannedReaction!]!
}

"""a command held back: what it would do, and the id that runs it (runPlan)"""
type Plan {
  id: UUID!
  command: String!
  namespace: Namespace!
  targetId: UUID!
  version: Int!
  events: [PlannedEvent!]!
  expiresAt: Time!
}

`)
		mutations = append(mutations, "  runPlan(namespace: Namespace!, id: UUID!): DispatchResult!")
	}

	writeBlock(&b, "type Mutation", mutations)
	writeBlock(&b, "type Query", queries)
	writeBlock(&b, "type Subscription", subscriptions)
	return []byte(b.String()), nil
}

func gqlType(b *strings.Builder, kind, name string, pl *schema.Payload, enums map[string]bool) {
	fmt.Fprintf(b, "%s %s {\n", kind, name)
	suffix := ""
	if kind == "input" {
		suffix = "Input"
	}
	for _, field := range sortedFieldNames(pl) {
		fmt.Fprintf(b, "  %s: %s\n", gqlFieldName(field), gqlFieldType(pl.Properties[field], pl, field, suffix, enums))
	}
	b.WriteString("}\n\n")
}

// gqlLiveTypes writes what {x}sPaged and {x}sDelta send.
func gqlLiveTypes(b *strings.Builder, name string) {
	fmt.Fprintf(b, "type %sLivePage {\n  page: Int!\n  rows: [%s!]!\n  more: Boolean!\n}\n\n", name, name)
	fmt.Fprintf(b, "type %sLiveChange {\n  change: LiveChangeKind!\n  namespace: Namespace!\n  id: UUID!\n  row: %s\n}\n\n", name, name)
	fmt.Fprintf(b, "type %sLiveDelta {\n  changes: [%sLiveChange!]!\n  more: Boolean!\n}\n\n", name, name)
}

// gqlNaturalKey writes the input a @key type is addressed by and answers its
// name, "" when the type declares no key.
func gqlNaturalKey(b *strings.Builder, name string, key []string, state *schema.Payload, enums map[string]bool) string {
	if len(key) == 0 {
		return ""
	}
	fmt.Fprintf(b, "input %sNaturalKey {\n", name)
	for _, part := range key {
		fmt.Fprintf(b, "  %s: %s!\n", gqlFieldName(part), gqlTypeCore(state.Properties[part], "Input", enums))
	}
	b.WriteString("}\n\n")
	return name + "NaturalKey"
}

// gqlIdentity is the arguments a get names one thing by.
func gqlIdentity(name string, key []string) string {
	if len(key) == 0 {
		return "id: UUID!"
	}
	return "id: UUID, key: " + name + "NaturalKey"
}

// gqlCommandInput writes a command's input; keyed is the natural key type of
// what it addresses, "" when only an id does.
func gqlCommandInput(b *strings.Builder, c *schema.Command, keyed string, enums map[string]bool) {
	identity := "aggregateId: UUID!"
	if keyed != "" {
		identity = "aggregateId: UUID\n  key: " + keyed
	}
	fmt.Fprintf(b, "input %sInput {\n  %s\n  namespace: Namespace!\n", c.Name, identity)
	if c.Payload != nil {
		for _, field := range sortedFieldNames(c.Payload) {
			if c.Payload.Properties[field].Server {
				continue // the gateway takes it from nobody
			}
			fmt.Fprintf(b, "  %s: %s\n", gqlFieldName(field), gqlFieldType(c.Payload.Properties[field], c.Payload, field, "Input", enums))
		}
	}
	b.WriteString("}\n\n")
}

func gqlFieldType(p *schema.Payload, parent *schema.Payload, field, refSuffix string, enums map[string]bool) string {
	t := gqlTypeCore(p, refSuffix, enums)
	required := false
	for _, r := range parent.Required {
		if r == field {
			required = true
		}
	}
	if required && !(p != nil && p.Nullable) {
		t += "!"
	}
	return t
}

func gqlTypeCore(p *schema.Payload, refSuffix string, enums map[string]bool) string {
	if p == nil {
		return "Map"
	}
	if p.Ref != "" {
		if enums[p.Ref] {
			return p.Ref // enums are shared between type and input positions
		}
		return p.Ref + refSuffix
	}
	switch p.Type {
	case "string":
		switch p.Format {
		case "uuid":
			return "UUID"
		case "date-time":
			return "Time"
		default:
			return "String"
		}
	case "integer":
		// schema int is int64 — money in cents overflows GraphQL's
		// 32-bit Int, so every int rides Long
		return "Long"
	case "number":
		return "Float"
	case "boolean":
		return "Boolean"
	case "array":
		return "[" + gqlTypeCore(p.Items, refSuffix, enums) + "!]"
	case "object":
		if p.Format == "file" {
			return "FileRef" + refSuffix
		}
		return "Map"
	default:
		if p.IsJSON() {
			return "JSON"
		}
		return "Map"
	}
}

// roleDirective renders a command's @role gate as the SDL directive, or
// "" when the command is ungated.
func roleDirective(c *schema.Command) string {
	return rolesDirective(c.Roles)
}

// rolesDirective renders any @role list (command or read gate).
func rolesDirective(roles []string) string {
	if len(roles) == 0 {
		return ""
	}
	quoted := make([]string, len(roles))
	for i, r := range roles {
		quoted[i] = strconv.Quote(r)
	}
	return fmt.Sprintf(" @role(anyOf: [%s])", strings.Join(quoted, ", "))
}

// usesPlans reports whether any command is marked @plan.
func usesPlans(s *schema.Schema) bool {
	for _, a := range s.Aggregates {
		for _, c := range a.Commands {
			if c.Plan {
				return true
			}
		}
	}
	for _, r := range s.Records {
		for _, c := range r.Commands {
			if c.Plan {
				return true
			}
		}
	}
	return false
}

// usesRoles reports whether any command or read model declares @role.
func usesRoles(s *schema.Schema) bool {
	for _, r := range s.Reads {
		if len(r.Roles) > 0 {
			return true
		}
	}
	for _, e := range s.Entities {
		if len(e.ReadRoles) > 0 {
			return true
		}
	}
	for _, a := range s.Aggregates {
		if len(a.ReadRoles) > 0 {
			return true
		}
		for _, c := range a.Commands {
			if len(c.Roles) > 0 {
				return true
			}
		}
	}
	for _, r := range s.Records {
		if len(r.ReadRoles) > 0 {
			return true
		}
		for _, c := range r.Commands {
			if len(c.Roles) > 0 {
				return true
			}
		}
	}
	return false
}

// usesFiles reports whether any payload has a `file` field or any
// aggregate/record declares an upload.
func usesFiles(s *schema.Schema) bool {
	for _, a := range s.Aggregates {
		if len(a.Uploads) > 0 {
			return true
		}
	}
	for _, r := range s.Records {
		if len(r.Uploads) > 0 {
			return true
		}
	}
	return usesPayload(s, (*schema.Payload).IsFile)
}

// usesPayload reports whether any payload of s, at any depth, is one.
func usesPayload(s *schema.Schema, is func(*schema.Payload) bool) bool {
	var found bool
	var walk func(pl *schema.Payload)
	walk = func(pl *schema.Payload) {
		if pl == nil || found {
			return
		}
		if is(pl) {
			found = true
			return
		}
		walk(pl.Items)
		for _, sub := range pl.Properties {
			walk(sub)
		}
	}
	for _, a := range s.Aggregates {
		walk(a.State)
		for _, c := range a.Commands {
			walk(c.Payload)
		}
	}
	for _, r := range s.Records {
		walk(r.State)
		for _, c := range r.Commands {
			walk(c.Payload)
		}
	}
	for _, e := range s.Entities {
		walk(e.State)
	}
	for _, e := range s.Events {
		walk(e.Payload)
	}
	for _, t := range s.Types {
		walk(t.Payload)
	}
	for _, sr := range s.Series {
		walk(sr.State)
	}
	for _, r := range s.Reads {
		walk(r.Args)
	}
	return found
}

func gqlFieldName(snake string) string {
	parts := strings.Split(snake, "_")
	out := parts[0]
	for _, p := range parts[1:] {
		if p == "" {
			continue
		}
		out += strings.ToUpper(p[:1]) + p[1:]
	}
	return out
}

func lowerFirst(s string) string {
	if s == "" {
		return s
	}
	return strings.ToLower(s[:1]) + s[1:]
}

func sortedFieldNames(pl *schema.Payload) []string {
	if pl == nil {
		return nil
	}
	out := make([]string, 0, len(pl.Properties))
	for name := range pl.Properties {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func writeBlock(b *strings.Builder, header string, lines []string) {
	if len(lines) == 0 {
		return
	}
	sort.Strings(lines)
	fmt.Fprintf(b, "%s {\n%s\n}\n\n", header, strings.Join(lines, "\n"))
}
