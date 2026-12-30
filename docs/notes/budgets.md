# GraphQL work budgets and tenant throttling

`graphql.Config.Limits` adds optional per-request bounds on top of
`MaxDepth`. The zero value adds none.

```go
gw, err := graphql.New(graphql.Config{
	Services: services,
	Auth:     auth,
	Limits: graphql.Limits{
		MaxFields:        500,    // selected fields, after fragment expansion; aliases count
		MaxCost:          20_000, // list fan-out: a list's selection costs limit× (default 100)
		DefaultListSize:  100,    // assumed size of a list field without limit/first/last
		MaxSubscriptions: 5,      // open SSE streams per tenant, per gateway instance
		Throttle:         graphql.RateLimit(20, 40), // 20 req/s per tenant, burst 40
		// Tenant: func(ctx context.Context) string { ... } // default: graphql.DefaultTenant
	},
})
```

## What is counted

- **Fields:** each field node once per place it is reached. A fragment
  spread three times counts three times, and so does each alias.
- **Cost:** a field costs 1. A list field's subselection is multiplied by
  the list's `limit`, `first` or `last` argument. The argument can be a
  literal, a variable or a variable's default. Without one,
  `DefaultListSize` is used. Nested lists multiply.
- Fragments are measured once and charged at each spread, so a fragment
  bomb is priced without expanding it. This change also memoizes the
  existing depth check, which previously expanded such a query
  exponentially before refusing it.
- Introspection fields (`__schema`, `__type`, `__typename`) are free, so
  GraphiQL and schema tooling still work under tight budgets.

## Where it is enforced

Everything runs before any resolver: the throttle first, then depth,
fields and cost. Coverage:

- `POST`/`GET /graphql`: `400` for a budget, `429` plus `Retry-After` for
  the throttle.
- SSE subscriptions: the same checks. Each open stream also holds one of
  the tenant's `MaxSubscriptions` slots until it ends, and a stream past
  the limit gets `429`. Queries and mutations hold none, whatever their
  `Accept` header: only subscriptions stream.
- `Executor.Exec`, which MCP uses: the same checks, reported as result
  errors.

## Tenants and throttling

`DefaultTenant` resolves the tenant in this order:

1. `actor:<Access.Actor>`
2. `ns:*` for All access
3. `ns:<sorted namespaces>`
4. `addr:<client IP>` on an open gateway

The in-process `Exec` has no client IP. On an open gateway an
`Exec` caller without one of the first three keys gets the empty tenant,
which is one shared bucket.

`RateLimit` is a token bucket per tenant, local to the process. With N
replicas, each one enforces the rate on its own. For a global limit,
supply a `Throttle` backed by a shared store or by the ingress. Any
returned error refuses the request, and a `*ThrottledError` sets
`Retry-After`.

## Limitations

- Cost is an estimate made before execution. Real row counts are never
  inspected, and a resolver that ignores `limit` can return more than
  was charged.
- The subscription count is per gateway instance. It bounds open streams,
  not the events a stream delivers.
