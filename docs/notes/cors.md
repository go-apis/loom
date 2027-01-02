---
summary: Let a browser app of another origin call a service with one wrapper around its mux, and what to set for cookies, uploads and signed downloads.
---

# Browser apps of another origin (CORS)

A browser lets a page read what a service of another origin answers, and send it most requests, only if the service says so. `cors.New` says it for every surface at once: the GraphQL gateway with its
subscriptions, the MCP server, files, streams and `cli.HTTPHandler()`. **An app that the service's own origin serves needs none of this.**

```go
mux := http.NewServeMux()
mux.Handle("/", gateway) // graphql.New
mux.Handle("/files", graphql.Protect(auth, graphql.Files(cli)))

h, err := cors.New(cors.Config{
    Origins: []string{"https://app.example.com", "http://localhost:5173"},
}, mux)
if err != nil {
    log.Fatal(err)
}
log.Fatal(http.ListenAndServe(":8080", h))
```

**Put it outside everything, the authentication included, and serve the handler that it returns.** Before a request with a header such as `Authorization`, the browser asks whether
it may send it (the preflight), and that question carries no token. For the origins that you name, `cors.New` answers it, and the service never sees it. An answer that refuses the
caller also needs the headers, or the app sees a network error and not the 401. `graphql.AsExecutor` and `mcp.New` take the gateway itself, and not the wrapper.

## What to set

| Field | Meaning |
| --- | --- |
| `Origins` | The apps, as the browser sends them: scheme, host, and the port unless it is the usual one of the scheme. `"*"`, alone, is every origin. With none, nothing is added. |
| `Credentials` | The apps' requests may carry cookies ([more](#with-cookies)). Leave it off if callers show a bearer token, which the app adds itself. |
| `Headers` | Request headers of the service's own, such as `X-Tenant`. |

`cors.New` returns an error for the usual mistakes, so that they stop the service at the start: an origin with a path or a slash at the end, in capitals, with the usual port
(`https://…:443`), or a pattern like `https://*.example.com`; `null`, which a browser sends for many different pages; and `"*"` together with `Credentials`, which no browser takes. It cannot
know a name with a spelling mistake. An empty string is refused: `strings.Split("", ",")` gives one, so leave `Origins` empty if your variable is. The scheme may be another than http, as
`capacitor://localhost` of an app in a shell.

The apps may send the headers that Loom reads, `Authorization`, `Idempotency-Key`, `X-Correlation-Id`, `Last-Event-ID`, `Range`, `If-Range` and those of MCP among them. **`X-Actor` is not
one of them**, since it names who did something in the caller's own words. Add it to `Headers` if your app has to send it. The apps may read `Retry-After`, `WWW-Authenticate`, `Allow`,
`Content-Disposition`, `Accept-Ranges`, `Content-Range`, `Range` and `Mcp-Session-Id`.

## With cookies

`Credentials` is the service's half. **The app has to ask for it as well:** `fetch(url, {credentials: "include"})`, or `new EventSource(url, {withCredentials: true})`.

The cookie's `SameSite` then decides, and it goes by the site and not by the origin:

- **App and service on one site**, such as `https://app.example.com` and `https://api.example.com`: give the cookie `SameSite=Strict`. The app's requests carry it, and those of a page
  of another site do not. `Lax` is not enough: a link from any page carries such a cookie, and the gateway also takes a mutation by `GET`. Every other host of your site is trusted with it: a
  page on `https://blog.example.com` can send such a request too, whatever `Origins` says, and only not read the answer.
- **On two sites**, a `fetch` carries no `Strict` or `Lax` cookie. Only `SameSite=None; Secure` does, if the browser lets it through at all, and then any page can send a simple request
  with it, which a browser does not ask about first. CORS keeps only the answer from that page, and the request is still carried out. **Use a bearer token there.**

`http.CrossOriginProtection` of Go lets every `GET` pass, so it does not change this for the gateway.

## What it does not do

- **It is no access check.** Any other program can call the service, so keep `Auth`.
- **Another origin is passed on, not refused.** The service answers it as it does without `cors.New`, without the headers. Two things in Loom answer every origin themselves:
  the sign-in document of MCP, which is public, and `DirBlobStore`, which is for development. A page reads them with `credentials: "omit"`.
- **It does not reach the store of the files**, where the app sends the bytes of an upload. Allow the app there, in the way that your store has for it:
  - **With `providers/s3`**, allow the app's origin to send `PUT` with the headers that it uses, and to read `ETag`: the app needs the one of each part to complete the upload.
  - **With `providers/gcs`**, an upload belongs to the origin that opened it, and Loom passes that on **if the app opens it by GraphQL over HTTP or by REST** (`POST /uploads`). Do not open
    one through MCP for a page to send: it has no origin, and the browser refuses the upload.
- **A [signed download](downloads.md#signed-downloads-opt-in-off-by-default) is a redirect to the store.** If the service has another origin than the app, a redirected `fetch` sends `Origin: null`, and
  a rule of the store that names your app refuses it. If callers are known by a cookie, open the file with a link, which needs no CORS. A link carries no bearer token: with one, leave
  `DownloadTTL` at 0, so that the service sends the bytes itself, and `fetch` them with the token. `downloadUrl` in GraphQL is a path on the service, and not on the app.
- **The origins are fixed when the service starts.** A service whose tenants each name their own origins needs its own code.
