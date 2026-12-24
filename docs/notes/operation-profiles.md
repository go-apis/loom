# Operation profiles for verified jobs

Use `opprofile` to restrict the set of **root operations** available to a job
across the GraphQL and MCP gateways. A binding is a ceiling, not a grant. It
is independent of the MCP tool list and of GraphQL document/operation names.
A profile is not a persisted-query allowlist: it permits different arguments
and selections, subject to the normal gateway policy.

## Wiring

Construct profiles once on the server, not from a request. The tuple is the
**calling** product and its certified job kind. The product hosting this gateway
chooses the list. The following snippets use application-provided callbacks:

```go
profiles, err := opprofile.New(opprofile.Config{
    Bindings: []opprofile.Binding{{
        Product: "runsheet", Kind: "build",
        Operations: []string{"query:myTask", "mutation:recordProgress"},
    }},
    LeaseActive: leases.Active,  // func(context.Context, opprofile.Job) bool
    OnDeny: audit.RecordDenial,  // func(context.Context, opprofile.Denial)
})
if err != nil { return err }
```

In trusted middleware covering **all** mounts, verify the caller first. For a
verified job, construct `opprofile.Job` from verified `Product`, `Kind`, `ID`,
`Tenant`, `LeaseID` and `ExpiresAt` claims. Verify the issuer, intended audience,
job/lease association and tenant. Derive a least-privilege `graphql.Access` for
that tenant separately. Tenant IDs are not automatically namespace names.
Never take a profile, job kind or permissions directly from request input.

```go
// job and access have already been authenticated by the application.
ctx, err := profiles.Bind(r.Context(), job)
if err != nil {
    http.Error(w, "access denied", http.StatusForbidden)
    return
}
next.ServeHTTP(w, r.WithContext(graphql.WithAccess(ctx, access)))
```

`WithAccess` takes precedence over `Config.Auth`. Alternatively pass just the
bound context and keep a gateway `Auth` hook that verifies the **same** caller.
Without Access a restricted caller cannot execute on an open gateway. On any
verification or binding error reject the request; never retry as an unbound
user. Unbound requests retain existing behavior, including open mounts. Keep
job credentials off any route not covered by this middleware. An authenticated
human continues to use normal product policy, not a job profile.

## Enforcement and limits

- Exact `query:field` and `mutation:field` entries only. Validate names against
  the product schema when deploying: `New` validates syntax, not schema existence.
- HTTP GraphQL and `Executor.Exec` check the selected operation before execution,
  including aliases, named and inline fragments and conditionally skipped roots.
  A disallowed root rejects the document before any writes. This does **not**
  make multiple mutations transactional. Normal policy failures or a lease
  change during execution cannot roll back an already committed command.
- Each gateway decision checks the profile before the built-in or custom policy,
  including a planned command at `runPlan` time. To execute a held plan, include
  **both** `mutation:runPlan` and the original mutation, e.g.
  `mutation:discardParcel`. Keep tenant, resource, nested
  field and workflow checks in product policy. A custom policy still replaces
  default role and namespace rules unless it delegates to `DefaultPolicy`.
- MCP filters operation discovery and checks direct calls. Restricted callers
  describe operations, not standalone types. GraphQL root introspection and
  subscriptions are unavailable. Raw `Client.HTTPHandler()`, `graphql.Files`
  and `graphql.Streams` refuse restricted contexts rather than guessing a
  mapping to GraphQL authorisation. This is not a sandbox for trusted Go code,
  custom handlers, direct client method calls or separate credentials.
- `LeaseActive` runs synchronously at bind and on checks, including catalogue
  probes. Use a fast, concurrency-safe source of current lease state and fail
  closed when it cannot confirm the lease. Expiry and cancellation are checked
  on return. This is not a transaction fence or cancellation of work in flight.
- `OnDeny` is optional, synchronous and concurrency-safe on the application's
  side. Log the structured denial, not the request context. Profile denials
  omit lease ID, arguments, raw paths and headers. Unknown GraphQL fields and
  raw mounts have an empty operation label. Discovery probes are silent. This
  hook passes verified identity labels through unchanged, so validate those
  values in the authenticator. It is not a durable audit sink or a feed of all product policy failures.

See the [integration test](../../internal/e2e/operation_profile_test.go) and
[GraphQL admission tests](../../graphql/operation_profile_test.go).

## Caller-specific GraphQL introspection

For interactive callers, opt in when building the gateway:

```go
gateway, err := graphql.New(graphql.Config{
    Services: []*loom.Client{client},
    Auth: authenticateUser,
    FilterIntrospection: true,
})
```

The default remains the full schema for existing clients and code generators.
The option affects `__schema` and `__type` on HTTP and `Executor.Exec`.
For example, a read-only caller sees `mutationType: null`; a type reachable
only from a denied command is absent from `types` and a direct `__type`
lookup returns `null`. GraphQL subscriptions have their own policy probes.
Declared output field `@allow` rules also hide those fields in the schema.
The server builds the view per request. Do not share discovery responses
between principals. The trusted, context-free `Executor.Introspect()` is
still the complete catalogue for server-side tooling, not a user endpoint.
Restricted jobs still cannot introspect GraphQL; use scoped MCP discovery.

Discovery means **potentially callable in at least one granted namespace**.
With a custom policy, handle `Decision.Probe` without reading arguments,
a target or a selection. Return a denial for operations the caller should
not discover. The real resolver still checks each invocation, including
namespace, arguments, selected fields and ownership. The filter does not
infer field restrictions from arbitrary Go policy or scrub descriptions,
validation errors or other application output. It is not an access control
boundary. A document mixing introspection and data is validated against
the filtered view; send discovery separately to avoid validation errors
when requesting a hidden field. Ordinary operations retain the usual
resolver and field-redaction behaviour.
