package e2e_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/go-apis/loom"
	ledgercli "github.com/go-apis/loom/cli/ledger"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// TestLedgerGateway: what a caller from outside gets of a ledger over REST, GraphQL and MCP.
func TestLedgerGateway(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		run := func(name string, test func(t *testing.T, o *outside)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, openOutside(t, store.Own(t)))
			})
		}
		run("reads", testGatewayReads)
		run("who may read", testGatewayWhoMayRead)
		run("transfer", testGatewayTransfer)
		run("commands", testGatewayCommands)
		run("exact amounts", testGatewayExact)
		run("codes", testGatewayCodes)
		run("nothing learned", testGatewayNothingLearned)
		run("through a policy", testGatewayThroughPolicy)
		run("plan", testGatewayPlan)
		run("log and batches", testGatewayLog)
		run("operator", testGatewayOperator)
		run("every namespace", testGatewayEveryNamespace)
		run("an id that is taken", testGatewayTakenID)
		run("a hidden account", testGatewayHiddenAccount)
		run("several transfers", testGatewaySeveralTransfers)
		run("a refused batch", testGatewayBatchRefusal)
		run("another build", testGatewayAnotherBuild)
		run("a build without ledgers", testGatewayNoLedgerBuild)
		run("amounts of another build", testGatewayOtherAmounts)
		run("open mount", testGatewayOpenMount)
		run("the GraphQL document", testGatewayGraphQLDocument)
		run("the HTTP document", testGatewayHTTPDocument)
		run("the access document", testGatewayAccess)
		t.Run("a ledger that comes later", func(t *testing.T) {
			t.Parallel()
			testGatewayLateLedger(t, store.Own(t))
		})
	})
}

// outside is the books service as callers from outside reach it.
type outside struct {
	*ledgerBooks
	who               map[string]loomgql.Access
	rest, graph       *httptest.Server
	gateway           http.Handler
	open              *httptest.Server // the service's own HTTP API without anything before it
	org, payee, buyer uuid.UUID
}

// firstGateway: the first gateway of a process fills in the GraphQL types that all of them share
// (DispatchResult), without a lock.
var firstGateway sync.Mutex

func openOutside(t *testing.T, store e2e.ResourceStore) *outside {
	t.Helper()
	return openOutsideWith(t, store, books.NewRegistry())
}

func openOutsideWith(t *testing.T, store e2e.ResourceStore, reg *loom.Registry) *outside {
	t.Helper()
	o := &outside{ledgerBooks: openBooksWith(t, store, booksClient(t, store, 0, reg)), org: uuid.New(), payee: uuid.New(), buyer: uuid.New()}
	member := func(role string, attrs map[string]string) loomgql.Access {
		return loomgql.Access{Namespaces: []string{"eu"}, Mutate: true, Roles: map[string]string{"eu": role}, Attrs: attrs}
	}
	o.who = map[string]loomgql.Access{
		"finance":  member("finance", map[string]string{"kind": "staff"}),
		"clerk":    member("clerk", map[string]string{"kind": "clerk"}),
		"payee":    member("", map[string]string{"payee": o.payee.String()}),
		"customer": member("", map[string]string{"customer": o.buyer.String()}),
		"foreign":  {Namespaces: []string{"us"}, Mutate: true, Roles: map[string]string{"us": "finance"}, Attrs: map[string]string{"kind": "staff"}},
		"operator": {All: true, Mutate: true},
	}
	auth := func(r *http.Request) (loomgql.Access, error) {
		a, ok := o.who[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
		if !ok {
			return a, errors.New("nobody")
		}
		return a, nil
	}
	firstGateway.Lock() // two that are the first of their process may not be built at the same time
	gateway, err := loomgql.New(loomgql.Config{Services: []*loom.Client{o.Client}, Auth: auth})
	firstGateway.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	serve := func(h http.Handler) *httptest.Server {
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		return srv
	}
	o.gateway = gateway
	o.graph, o.rest, o.open = serve(gateway), serve(loomgql.Protect(auth, o.HTTPHandler())), serve(o.HTTPHandler())
	return o
}

// answerLimit is how long a request may take, to the end of its answer. An event stream that is
// served has no end: a caller who may not have it is refused at once.
const answerLimit = 10 * time.Second

func (o *outside) http(srv *httptest.Server, who, method, path, body string) (int, string) {
	o.t.Helper()
	ctx, cancel := context.WithTimeout(o.t.Context(), answerLimit)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, srv.URL+path, strings.NewReader(body))
	if err != nil {
		o.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+who)
	res, err := srv.Client().Do(req)
	if err != nil {
		o.t.Fatalf("waited up to %s for an answer to %s %s as %q: %v", answerLimit, method, path, who, err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		o.t.Fatalf("waited up to %s for the end of the answer to %s %s as %q, which began with %d %.200s: %v", answerLimit, method, path, who, res.StatusCode, raw, err)
	}
	return res.StatusCode, strings.TrimSpace(string(raw))
}

// get is a GET of the REST API as status and body.
func (o *outside) get(who, path string) string {
	o.t.Helper()
	status, body := o.http(o.rest, who, http.MethodGet, path, "")
	return fmt.Sprint(status, " ", body)
}

func (o *outside) post(who, command, body string) string {
	o.t.Helper()
	status, answer := o.http(o.rest, who, http.MethodPost, "/commands/"+command, body)
	return fmt.Sprint(status, " ", answer)
}

func (o *outside) query(who, query string) string {
	o.t.Helper()
	raw, err := json.Marshal(map[string]any{"query": query})
	if err != nil {
		o.t.Fatal(err)
	}
	_, body := o.http(o.graph, who, http.MethodPost, "/graphql", string(raw))
	return body
}

// tool calls a tool of the MCP server. args is JSON, so that a test says how a number is written.
func (o *outside) tool(who, tool, name, args string) string {
	o.t.Helper()
	ctx, cancel := context.WithTimeout(o.t.Context(), answerLimit)
	defer cancel()
	c := sdk.NewClient(&sdk.Implementation{Name: "test"}, nil)
	session, err := c.Connect(ctx, &sdk.StreamableClientTransport{Endpoint: o.graph.URL + "/mcp", HTTPClient: &http.Client{Transport: bearer{who}}, DisableStandaloneSSE: true}, nil)
	if err != nil {
		o.t.Fatalf("waited up to %s for a session of MCP as %q: %v", answerLimit, who, err)
	}
	defer session.Close()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: tool, Arguments: json.RawMessage(fmt.Sprintf(`{"name":%q,"args":%s}`, name, args))})
	if err != nil {
		o.t.Fatalf("waited up to %s for the tool %s of %s as %q: %v", answerLimit, tool, name, who, err)
	}
	text := res.Content[0].(*sdk.TextContent).Text
	if res.IsError {
		return "refused: " + text
	}
	return text
}

// eventStream is an event stream that a test reads. Each wait for it may take answerLimit, and
// what the test does in between does not count.
type eventStream struct {
	*bufio.Reader
	limit *time.Timer // ends the stream
}

// stream is the event stream of a server from now on.
func (o *outside) stream(srv *httptest.Server, who string) *eventStream {
	o.t.Helper()
	ctx, cancel := context.WithCancel(o.t.Context())
	limit := time.AfterFunc(answerLimit, cancel)
	o.t.Cleanup(func() { limit.Stop(); cancel() })
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/events/stream", nil)
	if err != nil {
		o.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+who)
	res, err := srv.Client().Do(req)
	if err != nil {
		o.t.Fatalf("waited up to %s for an event stream as %q: %v", answerLimit, who, err)
	}
	limit.Stop()
	o.t.Cleanup(func() { res.Body.Close() })
	if res.StatusCode != http.StatusOK {
		o.t.Fatalf("an event stream as %q: %s", who, res.Status)
	}
	return &eventStream{bufio.NewReader(res.Body), limit}
}

// streamed reads the stream to the line that has the text.
func (o *outside) streamed(stream *eventStream, text string) {
	o.t.Helper()
	stream.limit.Reset(answerLimit)
	defer stream.limit.Stop()
	for line := ""; !strings.Contains(line, text); {
		var err error
		if line, err = stream.ReadString('\n'); err != nil {
			o.t.Fatalf("waited up to %s for an event with %s: %v", answerLimit, text, err)
		}
	}
}

// streamEnds fails unless the server ends the stream, and says nothing with the text before.
func (o *outside) streamEnds(stream *eventStream, text string) {
	o.t.Helper()
	stream.limit.Reset(answerLimit)
	defer stream.limit.Stop()
	rest, err := io.ReadAll(stream)
	if err != nil {
		o.t.Errorf("waited up to %s for the end of a stream that comes to an event with %s: %v", answerLimit, text, err)
	}
	if strings.Contains(string(rest), text) {
		o.t.Errorf("the stream goes on with\n%s", rest)
	}
}

// says fails unless the answer has all of the texts, and none that starts with "!".
func (o *outside) says(what, answer string, texts ...string) {
	o.t.Helper()
	for _, text := range texts {
		if not, is := strings.CutPrefix(text, "!"); is == strings.Contains(answer, not) {
			o.t.Errorf("%s: got %.700s\nwant it with %q", what, answer, text)
		}
	}
}

func account(ledger, name string, id uuid.UUID, read, more string) string {
	path := "/ledgers/" + ledger + "/accounts/" + name + "/" + read + "?namespace=eu" + more
	if id != uuid.Nil {
		path += "&id=" + id.String()
	}
	return path
}

const large = 9007199254740993 // a float has no such number

func testGatewayReads(t *testing.T, o *outside) {
	one, two := pay(o.org, o.payee, large), pay(o.org, o.payee, 7)
	o.must(one, two)
	o.must(settle(one.TransferID))
	worker := uuid.New()
	o.must(&booksgen.PostBonus{Namespace: "eu", TransferID: uuid.New(), Employer: booksgen.WagesEmployer(uuid.New()), Worker: booksgen.WagesWorker(worker),
		Amount: large, Unit: "USD", At: time.Date(2025, 7, 1, 12, 0, 0, 0, time.UTC)})

	o.says("REST balance", o.get("finance", account("Payouts", "payee", o.payee, "balance", "&unit=USD")),
		"200 ", `"available":"9007199254740993","balance":"9007199254741000","pending_in":"7","pending_out":"0"`, `"unit":"USD"`, o.payee.String())
	o.says("GraphQL balance", o.query("finance", fmt.Sprintf(`{payoutsPayeeBalance(namespace:"eu",id:%q,unit:"USD"){available balance pendingIn pendingOut unit account{ledger name id}}}`, o.payee)),
		`"available":"9007199254740993"`, `"balance":"9007199254741000"`, `"pendingIn":"7"`, `"pendingOut":"0"`, o.payee.String(), "!errors")
	o.says("MCP balance", o.tool("finance", "get", "payoutsPayeeBalance", fmt.Sprintf(`{"namespace":"eu","id":%q,"unit":"USD"}`, o.payee)),
		`"available":"9007199254740993"`, `"balance":"9007199254741000"`, "!refused")

	o.says("REST statement", o.get("finance", account("Payouts", "org", o.org, "statement", "")),
		"200 ", `"change":{"available":"-9007199254740993","balance":"-9007199254740993","pending_in":"0","pending_out":"9007199254740993"}`, one.TransferID.String(), two.TransferID.String())
	first := o.get("finance", account("Payouts", "org", o.org, "statement", "&limit=1"))
	o.says("REST first page", first, one.TransferID.String(), "!"+two.TransferID.String())
	o.says("GraphQL statement", o.query("finance", fmt.Sprintf(`{payoutsOrgStatement(namespace:"eu",id:%q,limit:1){transferId step available pendingOut at countsFrom recordedAt}}`, o.org)),
		`"available":"-9007199254740993"`, `"pendingOut":"9007199254740993"`, one.TransferID.String(), "!"+two.TransferID.String(), "!errors")
	o.says("MCP statement", o.tool("finance", "list", "payoutsOrgStatement", fmt.Sprintf(`{"namespace":"eu","id":%q}`, o.org)),
		`"available":"-9007199254740993"`, "!refused")

	o.says("REST total", o.get("finance", account("Wages", "worker", worker, "totals/paid", "&unit=USD&year=2025")),
		"200 ", `"counted":"9007199254740993","taken_off":"0","net":"9007199254740993"`)
	o.says("GraphQL total", o.query("finance", fmt.Sprintf(`{wagesWorkerPaidTotal(namespace:"eu",id:%q,unit:"USD",year:2025){counted takenOff net}}`, worker)),
		`"net":"9007199254740993"`, `"takenOff":"0"`, "!errors")
	o.says("MCP total", o.tool("finance", "get", "wagesWorkerPaidTotal", fmt.Sprintf(`{"namespace":"eu","id":%q,"unit":"USD","year":2025}`, worker)),
		`"net":"9007199254740993"`, "!refused")

	// an account that a namespace has one of takes no id, and a ledger with one unit needs none
	o.must(purchase(o.buyer, 40))
	o.says("REST one account", o.get("finance", account("Credits", "sales", uuid.Nil, "balance", "")), `"available":"-40"`, `"unit":"credit"`)
	o.says("GraphQL one account", o.query("finance", `{creditsSalesBalance(namespace:"eu"){available unit account{id}}}`), `"available":"-40"`, `"unit":"credit"`, `"id":null`)

	for what, path := range map[string]string{
		"no such ledger": account("Nothing", "org", o.org, "balance", ""), "no such account": account("Payouts", "nobody", o.org, "balance", ""),
		"no id": account("Payouts", "org", uuid.Nil, "balance", "&unit=USD"), "no unit": account("Payouts", "org", o.org, "balance", ""),
		"another unit": account("Credits", "customer", o.buyer, "balance", "&unit=USD"), "no year": account("Wages", "worker", worker, "totals/paid", "&unit=USD"),
		"a limit in words": account("Payouts", "org", o.org, "statement", "&limit=ten"), "a page that is too long": account("Payouts", "org", o.org, "statement", "&limit=1001"),
		"every namespace": strings.Replace(account("Payouts", "org", o.org, "balance", "&unit=USD"), "=eu", "=*", 1),
	} {
		o.says(what, o.get("operator", path), "400 ", `"error"`)
	}
}

// reads are the reads of one account, each over every surface, by a name for it.
func (o *outside) reads(who, ledger, name string, id uuid.UUID, unit string) map[string]string {
	o.t.Helper()
	first := strings.ToLower(ledger[:1]) + ledger[1:] + strings.ToUpper(name[:1]) + name[1:]
	args, query, more := `"namespace":"eu"`, `namespace:"eu"`, ""
	if id != uuid.Nil {
		args, query = args+fmt.Sprintf(`,"id":%q`, id), query+fmt.Sprintf(`,id:%q`, id)
	}
	if unit != "" {
		args, query, more = args+fmt.Sprintf(`,"unit":%q`, unit), query+fmt.Sprintf(`,unit:%q`, unit), "&unit="+unit
	}
	return map[string]string{
		"REST balance":      o.get(who, account(ledger, name, id, "balance", more)),
		"REST statement":    o.get(who, account(ledger, name, id, "statement", more)),
		"GraphQL balance":   o.query(who, `{`+first+`Balance(`+query+`){available}}`),
		"GraphQL statement": o.query(who, `{`+first+`Statement(`+query+`){available}}`),
		"MCP balance":       o.tool(who, "get", first+"Balance", `{`+args+`}`),
		"MCP statement":     o.tool(who, "list", first+"Statement", `{`+args+`}`),
	}
}

func testGatewayWhoMayRead(t *testing.T, o *outside) {
	other := uuid.New()
	paid := pay(o.org, o.payee, 4242)
	o.must(paid, pay(uuid.New(), other, 4242), purchase(o.buyer, 4242))
	o.must(settle(paid.TransferID))
	unknown := uuid.New() // no transfer has named it
	for _, c := range []struct {
		who, ledger, name string
		id                uuid.UUID
		unit              string
		may               bool
	}{
		{"finance", "Payouts", "org", o.org, "USD", true},
		{"operator", "Payouts", "org", o.org, "USD", true},
		{"clerk", "Payouts", "org", o.org, "USD", false},    // another role
		{"foreign", "Payouts", "org", o.org, "USD", false},  // the role in another namespace
		{"payee", "Payouts", "payee", o.payee, "USD", true}, // its own
		{"payee", "Payouts", "payee", other, "USD", false},  // that of another
		{"payee", "Payouts", "org", o.org, "USD", false},
		{"customer", "Credits", "customer", o.buyer, "", true},
		{"payee", "Credits", "customer", o.buyer, "", false},
		{"clerk", "Credits", "sales", uuid.Nil, "", true}, // the schema asks for nothing
		{"foreign", "Credits", "sales", uuid.Nil, "", false},
	} {
		got := o.reads(c.who, c.ledger, c.name, c.id, c.unit)
		var none map[string]string
		if !c.may && c.id != uuid.Nil {
			none = o.reads(c.who, c.ledger, c.name, unknown, c.unit)
		}
		for what, answer := range got {
			what = fmt.Sprintf("%s: %s of %s %s", c.who, what, c.ledger, c.name)
			if c.may {
				o.says(what, answer, "4242", "!denied")
				continue
			}
			o.says(what, answer, "denied", "!4242")
		}
		for what, answer := range none {
			if got[what] != answer {
				t.Errorf("%s tells an account from one that there is not: %s\n%s", c.who, got[what], answer)
			}
		}
	}
	// a total is read as the balance is
	worker := uuid.New()
	o.who["worker"] = loomgql.Access{Namespaces: []string{"eu"}, Attrs: map[string]string{"worker": worker.String()}}
	for who, want := range map[string][2]string{"worker": {"200 ", `"net":"0"`}, "clerk": {"403 ", "denied"}} {
		o.says(who+" REST total", o.get(who, account("Wages", "worker", worker, "totals/paid", "&unit=USD&year=2025")), want[:]...)
		o.says(who+" GraphQL total", o.query(who, fmt.Sprintf(`{wagesWorkerPaidTotal(namespace:"eu",id:%q,unit:"USD",year:2025){net}}`, worker)), want[1])
		o.says(who+" MCP total", o.tool(who, "get", "wagesWorkerPaidTotal", fmt.Sprintf(`{"namespace":"eu","id":%q,"unit":"USD","year":2025}`, worker)), want[1])
	}
	status, body := o.http(o.rest, "nobody", http.MethodGet, account("Payouts", "org", o.org, "balance", "&unit=USD"), "")
	if status != http.StatusUnauthorized {
		t.Errorf("without a token: %d %s", status, body)
	}
}

// transfer is a transfer as each surface gives it.
func (o *outside) transfer(who, ledger string, id uuid.UUID) map[string]string {
	field := strings.ToLower(ledger[:1]) + ledger[1:] + "Transfer"
	return map[string]string{
		"REST":    o.get(who, "/ledgers/"+ledger+"/transfers/"+id.String()+"?namespace=eu"),
		"GraphQL": o.query(who, fmt.Sprintf(`{%s(namespace:"eu",id:%q){name amount left returned state replaces fields from{id} to{id} steps{step amount reason returnId}}}`, field, id)),
		"MCP":     o.tool(who, "get", field, fmt.Sprintf(`{"namespace":"eu","id":%q}`, id)),
	}
}

func testGatewayTransfer(t *testing.T, o *outside) {
	paid := pay(o.org, o.payee, large)
	paid.Method = booksgen.PayMethodWire
	o.must(paid)
	o.must(settle(paid.TransferID))
	o.must(giveBack(paid.TransferID, 1))
	for what, answer := range o.transfer("finance", "Payouts", paid.TransferID) {
		o.says(what, answer, `"amount":"9007199254740993"`, `"left":"9007199254740992"`, `"returned":"1"`, `"state":"settled"`, `"name":"Pay"`, paid.PaymentID.String(), `"method":"wire"`, "!errors")
	}
	// the payee may read one of the two accounts, be it what is paid from or into, which is not the
	// whole transfer
	out := &booksgen.PostPayOut{Namespace: "eu", TransferID: uuid.New(), Payee: booksgen.PayoutsPayee(o.payee), Provider: booksgen.PayoutsProvider(uuid.New()), Unit: "USD", Amount: 9007}
	o.must(out)
	for _, who := range []string{"clerk", "payee", "customer"} {
		for _, id := range []uuid.UUID{paid.TransferID, out.TransferID} {
			there, not := o.transfer(who, "Payouts", id), o.transfer(who, "Payouts", uuid.New())
			for what, answer := range there {
				if strings.ReplaceAll(answer, id.String(), "") != not[what] || strings.Contains(answer, "9007") {
					t.Errorf("%s, %s: a transfer that they may not read answers %s, and none at all %s", who, what, answer, not[what])
				}
			}
			o.says(who, there["REST"], "404 ")
		}
	}
	// a buyer may read both sides of their own purchase, and of no other
	own, other := purchase(o.buyer, 5), purchase(uuid.New(), 6)
	o.must(own, other)
	for what, answer := range o.transfer("customer", "Credits", own.TransferID) {
		o.says("own "+what, answer, `"amount":"5"`)
	}
	for what, answer := range o.transfer("customer", "Credits", other.TransferID) {
		o.says("other "+what, answer, `!"6"`)
	}
	// what a transfer replaces is said to who may read that one too
	ownOld, foreignOld := purchase(o.buyer, 7), purchase(uuid.New(), 7)
	for _, old := range []*booksgen.PostPurchase{ownOld, foreignOld} {
		o.must(old)
		o.must(&booksgen.ReturnCredits{Namespace: "eu", TransferID: old.TransferID, ReturnID: uuid.New(), Amount: 7, Reason: "x"})
		instead := purchase(o.buyer, 8)
		instead.Replaces = old.TransferID
		o.must(instead)
		for who, may := range map[string]bool{"finance": true, "operator": true, "customer": old == ownOld} {
			for what, answer := range o.transfer(who, "Credits", instead.TransferID) {
				want := `"replaces":"` + old.TransferID.String() + `"`
				if !may {
					o.says(who+" "+what, answer, `"amount":"8"`, "!"+old.TransferID.String(), `!"replaces":"`)
					continue
				}
				o.says(who+" "+what, answer, `"amount":"8"`, want)
			}
		}
	}
	for what, answer := range o.transfer("foreign", "Payouts", paid.TransferID) {
		o.says("foreign "+what, answer, "denied")
	}

	// each declared field arrives as it was given, also a number with more digits than a float has
	received := &booksgen.PostReceive{Namespace: "eu", TransferID: uuid.New(), Shelf: booksgen.StockShelf(uuid.New()), Amount: 3, OrderID: uuid.New(), Line: large, Seals: []int64{large}}
	o.must(received)
	for what, answer := range o.transfer("finance", "Stock", received.TransferID) {
		o.says("fields over "+what, answer, `"line":9007199254740993`, `"seals":[9007199254740993]`)
	}
}

// payBody is a PostPay in JSON, with the amount as it is written.
func (o *outside) payBody(id uuid.UUID, amount string) string {
	return fmt.Sprintf(`{"namespace":"eu","transfer_id":%q,"org":%q,"payee":%q,"unit":"USD","payment_id":%q,"amount":%s}`, id, o.org, o.payee, uuid.UUID{15: 7}, amount)
}

func (o *outside) payInput(id uuid.UUID, amount string) string {
	return fmt.Sprintf(`{namespace:"eu",transferId:%q,org:%q,payee:%q,unit:"USD",paymentId:%q,amount:%s}`, id, o.org, o.payee, uuid.UUID{15: 7}, amount)
}

// pays is PostPay over each surface, each with a transfer of its own unless id says one.
func (o *outside) pays(who string, id uuid.UUID, amount string) map[string]string {
	own := func() uuid.UUID {
		if id == uuid.Nil {
			return uuid.New()
		}
		return id
	}
	mcp := fmt.Sprintf(`{"input":{"namespace":"eu","transferId":%q,"org":%q,"payee":%q,"unit":"USD","paymentId":%q,"amount":%s}}`, own(), o.org, o.payee, uuid.UUID{15: 7}, amount)
	return map[string]string{
		"REST":    o.post(who, "PostPay", o.payBody(own(), amount)),
		"GraphQL": o.query(who, `mutation{postPay(input:`+o.payInput(own(), amount)+`){status}}`),
		"MCP":     o.tool(who, "dispatch", "postPay", mcp),
	}
}

func testGatewayCommands(t *testing.T, o *outside) {
	for _, who := range []string{"clerk", "finance", "operator"} {
		for what, answer := range o.pays(who, uuid.Nil, `"5"`) {
			o.says(who+" over "+what, answer, `"status":"ok"`)
		}
	}
	for _, who := range []string{"payee", "foreign"} {
		for what, answer := range o.pays(who, uuid.Nil, `"5"`) {
			o.says(who+" over "+what, answer, "denied", `!"status"`)
		}
	}
	if got := o.balance(booksgen.PayoutsOrg(o.org), "USD"); got != "-45 -45 0 45" {
		t.Errorf("the org has %s", got)
	}
	// nobody outside gives a command that the schema does not open, whoever it is
	before := o.everything()
	for name, body := range map[string]string{
		"PostFee":     fmt.Sprintf(`{"namespace":"eu","transfer_id":%q,"org":%q,"unit":"USD","amount":"5"}`, uuid.New(), o.org),
		"FailPayouts": fmt.Sprintf(`{"namespace":"eu","transfer_id":%q,"reason":"x"}`, uuid.New()), "PostPurchase": `{}`, "PostBonus": `{}`, "loom:timeout:Payouts": `{}`,
	} {
		for _, srv := range []*httptest.Server{o.rest, o.open} {
			status, answer := o.http(srv, "operator", http.MethodPost, "/commands/"+name, body)
			none, nothing := o.http(srv, "operator", http.MethodPost, "/commands/Nothing", body)
			if status != http.StatusNotFound || status != none || answer != strings.ReplaceAll(nothing, "Nothing", name) {
				t.Errorf("%s: got %d %s, and a command that there is not gets %d %s", name, status, answer, none, nothing)
			}
			status, answer = o.http(srv, "operator", http.MethodPost, "/batches", fmt.Sprintf(`{"namespace":"eu","commands":[{"command":%q,"body":%s}]}`, name, body))
			if status < 400 || !strings.Contains(answer, "unknown command") {
				t.Errorf("%s in a batch: got %d %s", name, status, answer)
			}
		}
		field := strings.ToLower(name[:1]) + name[1:]
		o.says(name+" over MCP", o.tool("operator", "dispatch", field, `{"input":{}}`), "no operation is named")
	}
	o.says("GraphQL", o.query("operator", `mutation{postFee(input:{}){status}}`), "Cannot query field")
	if after := o.everything(); after != before {
		t.Errorf("a closed command did something: before\n%s\nafter\n%s", before, after)
	}
	// a rule compares the accounts that the command names
	o.must(purchase(o.buyer, 50))
	spend := func(who string, customer uuid.UUID) string {
		return o.post(who, "PostUnlock", fmt.Sprintf(`{"namespace":"eu","transfer_id":%q,"customer":%q,"amount":"5"}`, uuid.New(), customer))
	}
	o.says("own credits", spend("customer", o.buyer), "202 ")
	o.says("the credits of another", spend("customer", uuid.New()), "403 ", "denied")
	o.says("no attribute", spend("finance", o.buyer), "403 ", "denied")
	// a later step
	paid := pay(o.org, o.payee, 9)
	o.must(paid)
	o.says("settle", o.query("clerk", fmt.Sprintf(`mutation{settlePayouts(input:{namespace:"eu",transferId:%q}){status}}`, paid.TransferID)), `"ok"`)
	back := fmt.Sprintf(`{"namespace":"eu","transfer_id":%q,"return_id":%q,"reason":"sent back","amount":"4"}`, paid.TransferID, uuid.New())
	o.says("a role that may not return", o.post("clerk", "ReturnPayouts", back), "403 ")
	o.says("return", o.post("finance", "ReturnPayouts", back), "202 ")
	o.says("what is left", o.transfer("finance", "Payouts", paid.TransferID)["REST"], `"left":"5"`)
	o.sound()
}

func testGatewayExact(t *testing.T, o *outside) {
	for what, answer := range o.pays("finance", uuid.Nil, `"9007199254740993"`) {
		o.says(what, answer, `"status":"ok"`)
	}
	if got := o.lines(`SELECT amount FROM (SELECT pending_in AS amount FROM loom_ledger_entries WHERE pending_in>0) AS e`); strings.Join(got, " ") != "9007199254740993 9007199254740993 9007199254740993" {
		t.Errorf("the ledger has %v", got)
	}
	before := o.everything()
	for _, amount := range []string{
		`10.9`, `"10.9"`, `10`, `9007199254740993`, `"1e3"`, `1e3`, `"-5"`, `"+5"`, `"05"`, `" 5"`, `"5 "`, `""`, `"five"`, `null`, `true`, `["5"]`, `"0"`, `"9223372036854775808"`, `"٣"`,
	} {
		for what, answer := range o.pays("finance", uuid.Nil, amount) {
			o.says(amount+" over "+what, answer, "amount", `!"status":"ok"`)
			if what == "REST" {
				o.says(amount, answer, "400 ")
			}
		}
	}
	// JSON names are taken as they are: Go would read this number for amount
	o.says("Amount", o.post("finance", "PostPay", strings.Replace(o.payBody(uuid.New(), `10`), `"amount"`, `"Amount"`, 1)), "400 ", "Amount")
	o.says("no amount", o.post("finance", "PostPay", strings.Replace(o.payBody(uuid.New(), `10`), `,"amount":10`, ``, 1)), "400 ", "amount is missing")
	// a variable is read by another way than a literal
	raw := fmt.Sprintf(`{"query":"mutation($i:PostPayInput!){postPay(input:$i){status}}","variables":{"i":{"namespace":"eu","transferId":%q,"org":%q,"payee":%q,"unit":"USD","paymentId":%q,"amount":10.9}}}`, uuid.New(), o.org, o.payee, uuid.New())
	_, answer := o.http(o.graph, "finance", http.MethodPost, "/graphql", raw)
	o.says("a variable", answer, "errors", `!"ok"`)
	// an int field is whole too, and text is what was sent
	receive := func(who, more string) string {
		return o.query(who, fmt.Sprintf(`mutation{postReceive(input:{namespace:"eu",transferId:%q,shelf:%q,orderId:%q,amount:"5",%s}){status}}`, uuid.New(), uuid.New(), uuid.New(), more))
	}
	o.says("a part of a line", receive("clerk", `line:10.9`), "errors", `!"ok"`)
	o.says("a sign for wrong bytes", receive("clerk", `note:"a\uFFFD"`), "errors", "UTF-8", `!"ok"`)
	if after := o.everything(); after != before {
		t.Errorf("something was posted: before\n%s\nafter\n%s", before, after)
	}
	o.says("a long line", receive("clerk", `line:"9007199254740993",method:wire`), `"ok"`)
	if got := o.lines(`SELECT transfer FROM loom_ledger_entries WHERE ledger='Stock' AND version=1`); len(got) != 2 {
		t.Errorf("the stock has %v", got)
	}
}

func testGatewayCodes(t *testing.T, o *outside) {
	paid := pay(o.org, o.payee, 100)
	o.must(paid)
	// each surface answers the code, and what the Go API says with it
	all := func(who, command, body, code string, status int, details ...string) {
		t.Helper()
		var fields map[string]any
		if err := json.Unmarshal([]byte(body), &fields); err != nil {
			t.Fatal(err)
		}
		input := map[string]any{}
		for name, v := range fields {
			parts := strings.Split(name, "_")
			for i := 1; i < len(parts); i++ {
				parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
			}
			input[strings.Join(parts, "")] = v
		}
		raw, _ := json.Marshal(input)
		field := strings.ToLower(command[:1]) + command[1:]
		o.says("REST "+code, o.post(who, command, body), append(details, fmt.Sprint(status, " "), `"code":"`+code+`"`)...)
		query, _ := json.Marshal(map[string]any{"query": "mutation($i:" + command + "Input!){" + field + "(input:$i){status}}", "variables": map[string]any{"i": input}})
		_, answer := o.http(o.graph, who, http.MethodPost, "/graphql", string(query))
		o.says("GraphQL "+code, answer, append(details, `"extensions":{"code":"`+code+`"`)...)
		o.says("MCP "+code, o.tool(who, "dispatch", field, `{"input":`+string(raw)+`}`), "refused: "+code+": ")
	}
	step := func(id uuid.UUID, more string) string {
		return fmt.Sprintf(`{"namespace":"eu","transfer_id":%q%s}`, id, more)
	}
	o.must(purchase(o.buyer, 5))
	o.who["customer"].Attrs["kind"] = "customer"
	all("customer", "PostUnlock", step(uuid.New(), fmt.Sprintf(`,"customer":%q,"amount":"9007199254740993"`, o.buyer)), "INSUFFICIENT", 422,
		`"available":"5"`, `"asked":"9007199254740993"`, `"min":"0"`, "all in smallest parts", `"account_id":"`+o.buyer.String()+`"`)
	hold := func(id string) { o.exec(`UPDATE loom_ledger_balances SET held=` + id + ` WHERE account='customer'`) }
	hold(`'` + uuid.NewString() + `'`)
	all("customer", "PostUnlock", step(uuid.New(), fmt.Sprintf(`,"customer":%q,"amount":"1"`, o.buyer)), "ACCOUNT_HELD", 409,
		`"account":"customer"`, `"unit":"credit"`, `"account_id":"`+o.buyer.String()+`"`)
	hold("NULL")
	all("finance", "ReturnPayouts", step(paid.TransferID, fmt.Sprintf(`,"return_id":%q,"reason":"r","amount":"1"`, uuid.New())), "TRANSFER_STATE", 409, `"state":"pending"`, `"asked":"returned"`)
	none := uuid.New()
	all("finance", "SettlePayouts", step(none, ""), "TRANSFER_NOT_FOUND", 404, none.String())
	all("finance", "PostPay", o.payBody(paid.TransferID, `"100"`), "TRANSFER_MISMATCH", 409, `"fields":"payment_id"`)
	all("finance", "PostPay", o.payBody(uuid.New(), `"9223372036854775807"`), "LEDGER_RANGE", 422, `"amount":"9223372036854775807"`)
	o.must(settle(paid.TransferID))
	all("finance", "ReturnPayouts", step(paid.TransferID, fmt.Sprintf(`,"return_id":%q,"reason":"r","amount":"101"`, uuid.New())), "TRANSFER_STATE", 409, `"left":"100"`, `"amount":"101"`)
	// a total that is not filled yet
	o.exec(`UPDATE loom_ledger_total_rules SET filled=` + map[bool]string{true: "0", false: "false"}[o.lite != nil])
	path := account("Wages", "worker", uuid.New(), "totals/paid", "&unit=USD&year=2025")
	o.says("total", o.get("finance", path), "409 ", `"code":"TOTAL_NOT_FILLED"`)
	o.says("total", o.query("finance", fmt.Sprintf(`{wagesWorkerPaidTotal(namespace:"eu",id:%q,unit:"USD",year:2025){net}}`, uuid.New())), `"code":"TOTAL_NOT_FILLED"`)
}

// testGatewayNothingLearned: a caller who may give a command and not read the accounts gets the
// same answer, whatever the accounts and the transfers are.
func testGatewayNothingLearned(t *testing.T, o *outside) {
	same := func(what string, answers ...string) {
		t.Helper()
		for _, answer := range answers {
			if answer != answers[0] {
				t.Errorf("%s: one answer is\n%s\nand another\n%s", what, answers[0], answer)
			}
			for _, word := range []string{"available", "INSUFFICIENT", "MISMATCH", "STATE", "RANGE", "held", "HELD", "differs", "pending", "settled", "-1152"} {
				if strings.Contains(answer, word) {
					t.Errorf("%s: %q is said: %s", what, word, answer)
				}
			}
		}
	}
	// settle: no transfer, one that failed, one that settled otherwise
	failed, settled := pay(o.org, o.payee, 3), pay(o.org, o.payee, 4)
	o.must(failed, settled)
	o.must(fail(failed.TransferID), settle(settled.TransferID))
	var rest, graph, tool []string
	for _, id := range []uuid.UUID{uuid.New(), failed.TransferID, settled.TransferID} {
		clean := func(answer string) string { return strings.ReplaceAll(answer, id.String(), "ID") }
		at := `2020-01-02T03:04:05Z`
		rest = append(rest, clean(o.post("clerk", "SettlePayouts", fmt.Sprintf(`{"namespace":"eu","transfer_id":%q,"at":%q}`, id, at))))
		graph = append(graph, clean(o.query("clerk", fmt.Sprintf(`mutation{settlePayouts(input:{namespace:"eu",transferId:%q,at:%q}){status}}`, id, at))))
		tool = append(tool, clean(o.tool("clerk", "dispatch", "settlePayouts", fmt.Sprintf(`{"input":{"namespace":"eu","transferId":%q,"at":%q}}`, id, at))))
	}
	same("settle over REST", rest...)
	same("settle over GraphQL", graph...)
	same("settle over MCP", tool...)
	o.says("settle", rest[0], "404 ", "TRANSFER_NOT_FOUND")

	// post: the id is taken, the org has too little, it is held, the balance has no room. The org keeps
	// -2^60 or more
	o.exec(`UPDATE loom_ledger_accounts SET minimum=-10 WHERE ledger='Payouts' AND account='org'`)
	taken, short := o.pays("clerk", settled.TransferID, `"5"`), o.pays("clerk", uuid.Nil, `"9"`)
	o.exec(`UPDATE loom_ledger_balances SET held='` + uuid.NewString() + `' WHERE account='org'`)
	held := o.pays("clerk", uuid.Nil, `"5"`)
	o.exec(`UPDATE loom_ledger_balances SET held=NULL`)
	o.exec(`UPDATE loom_ledger_accounts SET minimum=NULL WHERE ledger='Payouts' AND account='org'`)
	full := o.pays("clerk", uuid.Nil, `"4611686018427387903"`)
	for what := range taken {
		same("post over "+what, taken[what], short[what], held[what], full[what])
		o.says("post over "+what, taken[what], "TRANSFER_REFUSED")
	}
	// what is wrong by itself is said, and the same if the id is taken
	bad := func(id uuid.UUID) string {
		return o.post("clerk", "PostPay", strings.Replace(o.payBody(id, `"5"`), `"USD"`, `" "`, 1))
	}
	o.says("no unit", bad(uuid.New()), "400 ", "unit is missing")
	same("a command that is wrong by itself", bad(uuid.New()), bad(settled.TransferID))
	// who may read them is told
	o.says("finance", o.post("finance", "PostPay", o.payBody(settled.TransferID, `"5"`)), "TRANSFER_MISMATCH", "differs in")
	// a transfer in place of another one says nothing of that either
	instead := func(id uuid.UUID) string {
		return strings.ReplaceAll(o.post("clerk", "PostPay", strings.Replace(o.payBody(uuid.New(), `"5"`), `"unit"`, fmt.Sprintf(`"replaces":%q,"unit"`, id), 1)), id.String(), "ID")
	}
	same("replaces", instead(uuid.New()), instead(settled.TransferID))
}

// testGatewayThroughPolicy: a command of the service that posts a transfer in a policy fails with
// what the ledger says, which is not for each caller either.
func testGatewayThroughPolicy(t *testing.T, o *outside) {
	o.exec(`UPDATE loom_ledger_accounts SET minimum=-10 WHERE ledger='Payouts' AND account='org'`)
	approve := func(who string) (string, string, string) {
		return o.post(who, "Approve", fmt.Sprintf(`{"namespace":"eu","aggregate_id":%q,"org":%q,"payee":%q,"amount":4242}`, uuid.New(), o.org, o.payee)),
			o.query(who, fmt.Sprintf(`mutation{approve(input:{namespace:"eu",aggregateId:%q,org:%q,payee:%q,amount:4242}){status}}`, uuid.New(), o.org, o.payee)),
			o.tool(who, "dispatch", "approve", fmt.Sprintf(`{"input":{"namespace":"eu","aggregateId":%q,"org":%q,"payee":%q,"amount":4242}}`, uuid.New(), o.org, o.payee))
	}
	rest, graph, tool := approve("finance")
	for what, answer := range map[string]string{"REST": rest, "GraphQL": graph, "MCP": tool} {
		o.says(what+" to who may read", answer, "INSUFFICIENT", "4242", "-10")
	}
	rest, graph, tool = approve("customer")
	for what, answer := range map[string]string{"REST": rest, "GraphQL": graph, "MCP": tool} {
		o.says(what+" to who may not", answer, "TRANSFER_REFUSED", "!4242", "!-10", "!available", "!"+o.org.String())
	}
}

func testGatewayPlan(t *testing.T, o *outside) {
	reg := books.NewRegistry()
	for _, a := range reg.Aggregates {
		for _, cmd := range a.Commands {
			cmd.Plan = cmd.Name == "Approve"
		}
	}
	o = openOutsideWith(t, o.store, reg)
	plan := func(who string, amount int64) string {
		return o.query(who, fmt.Sprintf(`mutation{approve(input:{namespace:"eu",aggregateId:%q,org:%q,payee:%q,amount:%d}){events{type aggregateId data reactions{name outcome detail commands{command targetId data}}}}}`, uuid.New(), o.org, o.payee, amount))
	}
	o.says("who may read", plan("finance", 4242), `"type":"PayoutsPending"`, `"amount":"4242"`, `"command":"PostPay"`, `"from_id":"`+o.org.String()+`"`, "!errors")
	// Approve and its event are the caller's own words, and have the amount as a number
	o.says("who may not", plan("customer", 4242), `"type":"PayoutsPending"`, `"command":"PostPay"`, `"data":null`, `!"4242"`, "!from_id", "!errors")

	// a policy may name transfers of its own. Which they are is for who may read them
	old, open, own := purchase(uuid.New(), 9), pay(o.org, o.payee, 5), purchase(o.buyer, 8)
	o.must(old, open)
	o.must(&booksgen.ReturnCredits{Namespace: "eu", TransferID: old.TransferID, ReturnID: uuid.New(), Amount: 9, Reason: "x"})
	own.Replaces = old.TransferID
	for _, p := range reg.Policies {
		if p.Name == "payApproved" {
			p.React = func(context.Context, *loom.Event) (loom.Commands, error) {
				return loom.Issue(settle(open.TransferID), own)
			}
		}
	}
	o.says("a policy's transfers to who may read", plan("finance", 1), `"aggregateId":"`+open.TransferID.String()+`"`, `"targetId":"`+open.TransferID.String()+`"`, `"replaces":"`+old.TransferID.String()+`"`, "!errors")
	o.says("a policy's transfers to who may not", plan("customer", 1), `"type":"PayoutsSettled"`, "!"+open.TransferID.String(), "!"+old.TransferID.String(),
		`"aggregateId":"`+own.TransferID.String()+`"`, `"targetId":"`+own.TransferID.String()+`"`, `"amount":"8"`, "!errors")
}

// testGatewayLog: what an operator gets of the log has amounts as strings, and is not for a
// caller who may not read every account.
func testGatewayLog(t *testing.T, o *outside) {
	if err := o.Start(t.Context(), 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	paid := pay(o.org, o.payee, large)
	o.must(paid)
	o.must(settle(paid.TransferID), giveBack(paid.TransferID, 1))
	o.says("events", o.get("operator", "/events?limit=10"), "200 ", `"amount":"9007199254740993"`, `"left":"9007199254740992"`, `"returned":"1"`, `!:9007199254740993`)

	// a batch asks who may, as the command itself does
	other := uuid.New()
	batch := func(srv *httptest.Server, who string, id uuid.UUID, amount string) (int, string) {
		return o.http(srv, who, http.MethodPost, "/batches", fmt.Sprintf(`{"namespace":"eu","commands":[{"command":"PostPay","body":%s}]}`, o.payBody(id, amount)))
	}
	for _, amount := range []string{`5`, `10.9`, `"10.9"`} {
		if status, answer := batch(o.open, "", other, amount); status != 400 {
			t.Errorf("a batch with %s: %d %s", amount, status, answer)
		}
	}
	// the transfer has another payment, so the batch fails with its command
	status, answer := batch(o.open, "", paid.TransferID, `"9007199254740993"`)
	var made struct{ ID string }
	if err := json.Unmarshal([]byte(answer), &made); err != nil || status != http.StatusAccepted {
		t.Fatal(status, answer, err)
	}
	waitFor(t, t.Context(), "the batch", func() bool { return strings.Contains(o.get("operator", "/batches/"+made.ID), `"failed":1`) })
	o.says("failures", o.get("operator", "/batches/"+made.ID+"/failures"), `"amount":"9007199254740993"`, "!:9007199254740993",
		`"code":"TRANSFER_MISMATCH"`, `"fields":"payment_id"`, `"transfer_id":"`+paid.TransferID.String()+`"`)

	letter := map[bool]string{true: `CAST('%s' AS blob)`, false: `'%s'`}[o.lite != nil]
	for _, envelope := range []string{`{"aggregate_type":"Payouts","type":"PayoutsPending","data":{"amount":9007199254740993}}`, `{"command_type":"PostPay","command":{"amount":9007199254740993}}`} {
		o.exec(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('books', 'x', ` + fmt.Sprintf(letter, envelope) + `, 'e', 1)`)
	}
	letters := o.get("operator", "/dead_letters")
	if got := strings.Count(letters, `"amount":"9007199254740993"`); got != 2 {
		t.Errorf("the dead letters have %d amounts as text: %s", got, letters)
	}
	// a letter stays as it is once it is dismissed
	var parked struct{ Items []struct{ ID int64 } }
	if err := json.Unmarshal([]byte(strings.TrimPrefix(letters, "200 ")), &parked); err != nil || len(parked.Items) != 2 {
		t.Fatal(letters, err)
	}
	for _, letter := range parked.Items {
		path := fmt.Sprintf("/dead_letters/%d/dismiss", letter.ID)
		dismiss := httptest.NewRequestWithContext(loom.WithMeta(t.Context(), loom.Metadata{Actor: "op"}), http.MethodPost, path, strings.NewReader(`{"reason":"x"}`))
		answer := httptest.NewRecorder()
		o.HTTPHandler().ServeHTTP(answer, dismiss)
		o.says(path, fmt.Sprint(answer.Code, " ", answer.Body), "200 ", `"amount":"9007199254740993"`, "!:9007199254740993")
	}
	gone := o.get("operator", "/dead_letters/dismissed")
	if got := strings.Count(gone, `"amount":"9007199254740993"`); got != 2 || strings.Contains(gone, ":9007199254740993") {
		t.Errorf("the dismissed letters have %d amounts as text: %s", got, gone)
	}
	// what a ledger refuses in a redrive has its code too
	o.exec(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('books', 'timer', ` +
		fmt.Sprintf(letter, fmt.Sprintf(`{"command_type":"SettlePayouts","command":{"namespace":"eu","transfer_id":"%s"}}`, other)) + `, 'e', 1)`)
	if err := json.Unmarshal([]byte(strings.TrimPrefix(o.get("operator", "/dead_letters"), "200 ")), &parked); err != nil || len(parked.Items) != 1 {
		t.Fatal(parked, err)
	}
	status, answer = o.http(o.rest, "operator", http.MethodPost, fmt.Sprintf("/dead_letters/%d/redrive", parked.Items[0].ID), "")
	o.says("a redrive", fmt.Sprint(status, " ", answer), "404 ", `"code":"TRANSFER_NOT_FOUND"`)
	for _, path := range []string{"/events", "/events/stats", "/events/stream", "/dead_letters", "/dead_letters/dismissed", "/batches", "/batches/" + made.ID + "/failures", "/stats", "/effects", "/retries", "/timers", "/runners",
		"/ledgers/balances", "/ledgers/pending", "/ledgers/overdrawn"} {
		for _, who := range []string{"clerk", "payee", "finance"} { // finance has one namespace
			o.says(who+" "+path, o.get(who, path), "403 ", "denied", "!9007")
		}
	}
	if status, answer := batch(o.rest, "clerk", other, `"5"`); status != 403 {
		t.Errorf("a batch of a clerk: %d %s", status, answer)
	}
	// what has nothing of a ledger is served as before
	o.says("health", o.get("clerk", "/health"), "200 ")
	o.says("entities", o.get("clerk", "/entities/Movement?namespace=eu"), "200 ")
}

func testGatewayOperator(t *testing.T, o *outside) {
	o.must(purchase(o.buyer, large))
	one, two := pay(o.org, o.payee, large), pay(o.org, o.payee, 7)
	o.must(one, two)
	o.exec(`UPDATE loom_ledger_accounts SET minimum=9007199254740995 WHERE ledger='Credits' AND account='customer'`)

	o.says("balances", o.get("operator", "/ledgers/balances"), "200 ", `"available":"9007199254740993"`, `"available":"-9007199254741000"`, `"pending_in":"9007199254741000"`)
	// each page goes on after the last line of the one before
	var seen []string
	next := ""
	for range 10 {
		answer := o.get("operator", "/ledgers/balances?limit=1"+next)
		var page struct{ Items []loom.AccountBalance }
		if err := json.Unmarshal([]byte(strings.TrimPrefix(answer, "200 ")), &page); err != nil {
			t.Fatal(answer, err)
		}
		if len(page.Items) == 0 {
			break
		}
		last := page.Items[0]
		seen = append(seen, last.Account.Name+" "+balanceLine(last.LedgerBalance))
		next = fmt.Sprintf("&after_namespace=%s&after_ledger=%s&after_account=%s&after_id=%s&after_unit=%s", last.Namespace, last.Account.Ledger, last.Account.Name, last.Account.ID, last.Unit)
	}
	if got, want := strings.Join(seen, ", "), "customer 9007199254740993 9007199254740993 0 0, sales -9007199254740993 -9007199254740993 0 0, "+
		"org -9007199254741000 -9007199254741000 0 9007199254741000, payee 0 9007199254741000 9007199254741000 0"; got != want {
		t.Errorf("the pages have %s\nwant %s", got, want)
	}

	o.says("pending", o.get("operator", "/ledgers/pending"), "200 ", `"amount":"9007199254740993"`, one.TransferID.String(), two.TransferID.String())
	o.says("one pending", o.get("operator", "/ledgers/pending?limit=1"), one.TransferID.String(), "!"+two.TransferID.String())
	o.says("old ones", o.get("operator", "/ledgers/pending?older_than=1h"), `"items":[]`)
	o.says("an age", o.get("operator", "/ledgers/pending?older_than=old"), "400 ")
	o.says("overdrawn", o.get("operator", "/ledgers/overdrawn"), "200 ", `"min":"9007199254740995"`, `"available":"9007199254740993"`, o.buyer.String())
	o.says("stats", o.get("operator", "/stats"), `"ledger_pending":2`)
	o.says("registry", o.get("operator", "/registry"), `"ledgers":[`, `{"name":"Payouts","scale":8}`, `{"name":"Credits","unit":"credit","scale":0}`)
	page := o.get("operator", "/console")
	o.says("console", page, `data-tab="ledgers"`, `"lgBalances", "balances"`, `"lgPending", "pending"`, `"lgOverdrawn", "overdrawn"`)
}

// testGatewayOpenMount: without a gate the service's own API serves all that it did, for a mount
// behind other middleware. A command that the schema does not open stays closed there too.
func testGatewayOpenMount(t *testing.T, o *outside) {
	status, answer := o.http(o.open, "", http.MethodPost, "/commands/PostPay", o.payBody(uuid.New(), `"5"`))
	if status != http.StatusAccepted {
		t.Fatal(status, answer)
	}
	for _, path := range []string{account("Payouts", "org", o.org, "balance", "&unit=USD"), "/events", "/ledgers/pending"} {
		status, answer := o.http(o.open, "", http.MethodGet, path, "")
		if status != http.StatusOK || !strings.Contains(answer, `5"`) {
			t.Errorf("%s: got %d %s", path, status, answer)
		}
	}
	// a Policy without an Auth is asked as well
	var asked []string
	deny := func(_ context.Context, d loomgql.Decision) error {
		target, err := d.Target()
		asked = append(asked, fmt.Sprint(d.Kind, " ", d.Field, " ", d.Namespace, " ", d.Roles, " ", target["id"]))
		return errors.Join(err, errors.New("not today"))
	}
	srv := httptest.NewServer(loomgql.ProtectWith(nil, deny, o.HTTPHandler()))
	t.Cleanup(srv.Close)
	status, answer = o.http(srv, "", http.MethodGet, account("Payouts", "org", o.org, "balance", "&unit=USD"), "")
	if status != http.StatusForbidden || len(asked) != 1 || asked[0] != "query payoutsOrgBalance eu [finance] "+o.org.String() {
		t.Errorf("a policy that denies: %d %s, asked %q", status, answer, asked)
	}
}

// testGatewayEveryNamespace: a role in one namespace takes the place of the role in all of them, so who
// has another one there may not read what goes by no account.
func testGatewayEveryNamespace(t *testing.T, o *outside) {
	staff := map[string]string{"kind": "staff"}
	o.who["chief"] = loomgql.Access{All: true, Roles: map[string]string{"*": "finance"}, Attrs: staff}
	o.who["chief here too"] = loomgql.Access{All: true, Roles: map[string]string{"*": "finance", "us": "finance"}, Attrs: staff}
	o.who["clerk here"] = loomgql.Access{All: true, Roles: map[string]string{"*": "finance", "us": "clerk"}, Attrs: staff}
	o.who["only here"] = loomgql.Access{All: true, Roles: map[string]string{"us": "finance"}, Attrs: staff}
	paths := []string{"/ledgers/balances", "/ledgers/pending", "/ledgers/overdrawn", "/events", "/stats", "/dead_letters", "/batches"}
	check := func(when string, h http.Handler, who string, may bool) {
		t.Helper()
		srv := httptest.NewServer(h)
		defer srv.Close()
		for _, path := range paths {
			status, answer := o.http(srv, who, http.MethodGet, path, "")
			if want := map[bool]int{true: 200, false: 403}[may]; status != want || !may && (strings.Contains(answer, "4242") || strings.Contains(answer, "us")) {
				t.Errorf("%s: %s of %s: got %d %s, want %d", when, path, who, status, answer, want)
			}
		}
	}
	// a policy may have a rule for one namespace that no role says
	auth := func(r *http.Request) (loomgql.Access, error) {
		return o.who[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")], nil
	}
	notThere := loomgql.ProtectWith(auth, func(_ context.Context, d loomgql.Decision) error {
		if d.Namespace == "us" {
			return errors.New("not in us")
		}
		return loomgql.DefaultPolicy(d)
	}, o.HTTPHandler())
	check("before", notThere, "chief", true)
	// a namespace without a balance may have a dead letter, so what Auth names is asked for too
	check("before", loomgql.Protect(auth, o.HTTPHandler()), "clerk here", false)
	check("before", loomgql.Protect(auth, o.HTTPHandler()), "only here", false)
	// a stream that began before there was anything in us ends there
	streams := httptest.NewServer(notThere)
	defer streams.Close()
	stream := o.stream(streams, "chief")
	there := pay(o.org, o.payee, 4242)
	there.Namespace = "us"
	o.must(pay(o.org, o.payee, 77))
	o.streamed(stream, `"amount":"77"`)
	o.must(there)
	o.streamEnds(stream, "4242")
	for who, may := range map[string]bool{"chief": true, "chief here too": true, "operator": true, "clerk here": false, "only here": false} {
		check("by role", loomgql.Protect(auth, o.HTTPHandler()), who, may)
	}
	check("by a policy", notThere, "chief", false)
}

// testGatewayTakenID: a transfer that the caller's own balance does not allow is answered as with any
// other id, also if its id, or the one that it replaces, is of a transfer that they may not read.
func testGatewayTakenID(t *testing.T, o *outside) {
	own, foreign := purchase(o.buyer, 5), purchase(uuid.New(), 6)
	o.must(own, foreign)
	lost := purchase(uuid.New(), 7) // its event is gone from the log
	o.must(lost)
	o.exec(fmt.Sprintf(`DELETE FROM loom_events WHERE CAST(aggregate_id AS text)='%s'`, lost.TransferID))
	back := purchase(uuid.New(), 9) // it came back in full, so it may be replaced
	o.must(back)
	o.must(&booksgen.ReturnCredits{Namespace: "eu", TransferID: back.TransferID, ReturnID: uuid.New(), Amount: 9, Reason: "x"})
	before := o.everything()
	unlock := func(id uuid.UUID, amount, more string) map[string]string {
		clean := func(answer string) string { return strings.ReplaceAll(answer, id.String(), "ID") }
		input := fmt.Sprintf(`namespace:"eu",transferId:%q,customer:%q,amount:%q`, id, o.buyer, amount)
		body := fmt.Sprintf(`{"namespace":"eu","transfer_id":%q,"customer":%q,"amount":%q`, id, o.buyer, amount)
		tool := fmt.Sprintf(`{"input":{"namespace":"eu","transferId":%q,"customer":%q,"amount":%q`, id, o.buyer, amount)
		if more != "" {
			input, body, tool = input+`,replaces:"`+more+`"`, body+`,"replaces":"`+more+`"`, tool+`,"replaces":"`+more+`"`
		}
		return map[string]string{
			"REST":    clean(o.post("customer", "PostUnlock", body+`}`)),
			"GraphQL": clean(o.query("customer", `mutation{postUnlock(input:{`+input+`}){status}}`)),
			"MCP":     clean(o.tool("customer", "dispatch", "postUnlock", tool+`}}`)),
		}
	}
	for _, c := range []struct{ amount, code string }{{"8", "INSUFFICIENT"}, {"4611686018427387904", "LEDGER_RANGE"}} {
		free := unlock(uuid.New(), c.amount, "")
		for what, id := range map[string]uuid.UUID{"taken": foreign.TransferID, "lost": lost.TransferID} {
			for surface, answer := range unlock(id, c.amount, "") {
				o.says(surface, answer, c.code)
				if answer != free[surface] {
					t.Errorf("%s over %s: an id that is %s gets\n%s\nand a free one\n%s", c.amount, surface, what, answer, free[surface])
				}
			}
		}
	}
	// the transfer that is replaced
	hide := func(answer string, id uuid.UUID) string { return strings.ReplaceAll(answer, id.String(), "OLD") }
	nothing := uuid.New()
	none := unlock(uuid.New(), "8", nothing.String())
	for _, old := range []uuid.UUID{foreign.TransferID, back.TransferID} {
		for surface, answer := range unlock(uuid.New(), "8", old.String()) {
			o.says(surface, answer, "TRANSFER_NOT_FOUND")
			if hide(answer, old) != hide(none[surface], nothing) {
				t.Errorf("%s: to replace a transfer of another gets\n%s\nand one that there is not\n%s", surface, answer, none[surface])
			}
		}
	}
	// one that the balance allows is not posted, and leaves nothing
	for surface, answer := range unlock(foreign.TransferID, "1", "") {
		o.says(surface, answer, "TRANSFER_REFUSED", "!MISMATCH", "!INSUFFICIENT")
	}
	// who may read the transfer is told what differs
	for surface, answer := range unlock(own.TransferID, "8", "") {
		o.says(surface, answer, "TRANSFER_MISMATCH")
	}
	if after := o.everything(); after != before {
		t.Errorf("something was left behind: before\n%s\nafter\n%s", before, after)
	}
	o.says("a free id", unlock(uuid.New(), "1", "")["REST"], "202 ")
}

// asks is what each surface answers to a command, with its names in the GraphQL way made from
// those of REST, and with the texts of hide taken out of the answers.
func (o *outside) asks(who, command string, body map[string]string, hide ...string) map[string]string {
	o.t.Helper()
	input := map[string]string{}
	for name, v := range body {
		parts := strings.Split(name, "_")
		for i := 1; i < len(parts); i++ {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
		input[strings.Join(parts, "")] = v
	}
	rest, _ := json.Marshal(body)
	graph, _ := json.Marshal(input)
	field := strings.ToLower(command[:1]) + command[1:]
	query, _ := json.Marshal(map[string]any{"query": "mutation($i:" + command + "Input!){" + field + "(input:$i){status}}", "variables": map[string]any{"i": input}})
	_, answer := o.http(o.graph, who, http.MethodPost, "/graphql", string(query))
	out := map[string]string{"REST": o.post(who, command, string(rest)), "GraphQL": answer, "MCP": o.tool(who, "dispatch", field, `{"input":`+string(graph)+`}`)}
	for surface := range out {
		for _, text := range hide {
			out[surface] = strings.ReplaceAll(out[surface], text, "HIDDEN")
		}
	}
	return out
}

// sameAnswers fails unless each surface gives one answer in every case, and that has the texts.
func (o *outside) sameAnswers(what string, cases map[string]map[string]string, texts ...string) {
	o.t.Helper()
	for surface, want := range cases["fine"] {
		o.says(what+" over "+surface, want, texts...)
		for name, answers := range cases {
			if answers[surface] != want {
				o.t.Errorf("%s over %s: if the hidden one is %s, the answer is\n%s\nand if it is fine\n%s", what, surface, name, answers[surface], want)
			}
		}
	}
}

// testGatewayHiddenAccount: who may read one account of a transfer is told why that one refuses it, in
// the same words whether or not the other one would have refused it as well.
func testGatewayHiddenAccount(t *testing.T, o *outside) {
	reg := books.NewRegistry()
	for _, l := range reg.Ledgers { // the ledger with a total opens no command, and hides no payer
		for i := range l.Transfers {
			if l.Transfers[i].Name == "Salary" {
				l.Transfers[i].Roles = []string{"clerk"}
			}
		}
		for i := range l.Accounts {
			if l.Accounts[i].Name == "employer" {
				l.Accounts[i].ReadRoles = []string{"finance"}
			}
		}
	}
	o = openOutsideWith(t, o.store, reg)
	worker, employer := uuid.New(), uuid.New()
	o.who["receiver"] = loomgql.Access{Namespaces: []string{"eu"}, Mutate: true, Roles: map[string]string{"eu": "clerk"}, Attrs: map[string]string{"payee": o.payee.String(), "worker": worker.String()}}
	o.who["payer"] = loomgql.Access{Namespaces: []string{"eu"}, Mutate: true, Roles: map[string]string{"eu": "finance"}}
	taken := pay(uuid.New(), uuid.New(), 5)
	o.must(pay(o.org, o.payee, 5), taken, &booksgen.PostSalary{Namespace: "eu", TransferID: uuid.New(), Employer: booksgen.WagesEmployer(employer), Worker: booksgen.WagesWorker(worker), Amount: 5, Unit: "USD"})

	// what an account may be, by its minimum and its balance
	be := func(ledger, name, minimum, available, balance string) {
		o.exec(fmt.Sprintf(`UPDATE loom_ledger_accounts SET minimum=%s WHERE ledger='%s' AND account='%s'`, minimum, ledger, name))
		o.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET available=%s, balance=%s WHERE ledger='%s' AND account='%s'`, available, balance, ledger, name))
	}
	const most = "4611686018427387900"
	payers := map[string]func(ledger, name string){
		"fine":        func(ledger, name string) { be(ledger, name, "NULL", "0", "0") },
		"short":       func(ledger, name string) { be(ledger, name, "0", "3", "3") },
		"at its end":  func(ledger, name string) { be(ledger, name, "NULL", "-"+most, "-"+most) },
		"short there": func(ledger, name string) { be(ledger, name, "0", "-"+most, "-"+most) },
	}
	payees := map[string]func(){
		"fine": func() { be("Payouts", "payee", "NULL", "0", "0") },
		"full": func() { be("Payouts", "payee", "NULL", "0", most) },
	}
	pays := func(who string, id uuid.UUID) map[string]string {
		return o.asks(who, "PostPay", map[string]string{"namespace": "eu", "transfer_id": id.String(), "org": o.org.String(), "payee": o.payee.String(),
			"unit": "USD", "payment_id": uuid.UUID{15: 7}.String(), "amount": "100"}, id.String())
	}
	before := func() string {
		return o.everything() + strings.Join(o.lines(`SELECT total, year, counted, taken_off FROM loom_ledger_totals ORDER BY 1, 2`), "\n")
	}

	for what, id := range map[string]func() uuid.UUID{"a free id": uuid.New, "a taken id": func() uuid.UUID { return taken.TransferID }} {
		// the receiver is full, and the payer is not the caller's to know of
		payees["full"]()
		cases := map[string]map[string]string{}
		for name, set := range payers {
			set("Payouts", "org")
			was := before()
			cases[name] = pays("receiver", id())
			if after := before(); after != was {
				t.Errorf("%s: a refused transfer left something behind: before\n%s\nafter\n%s", what, was, after)
			}
		}
		o.sameAnswers(what+", a full receiver", cases, "LEDGER_RANGE", o.payee.String(), "!"+o.org.String(), "!INSUFFICIENT")
		// and the other way round
		payers["short"]("Payouts", "org")
		cases = map[string]map[string]string{}
		for name, set := range payees {
			set()
			cases[name] = pays("payer", id())
		}
		o.sameAnswers(what+", a short payer", cases, "INSUFFICIENT", o.org.String(), "!"+o.payee.String(), "!LEDGER_RANGE")
		// if only the hidden one refuses, that is all that is said
		for name, set := range payers {
			if set("Payouts", "org"); name != "fine" {
				payees["fine"]()
				for surface, answer := range pays("receiver", id()) {
					o.says(what+", a payer that is "+name+" over "+surface, answer, "TRANSFER_REFUSED", "!"+o.org.String(), "!INSUFFICIENT", "!RANGE")
				}
			}
		}
	}

	// a total is of the receiver, and is counted after both balances
	o.exec(`UPDATE loom_ledger_totals SET counted=9223372036854775800 WHERE total='earned'`)
	cases := map[string]map[string]string{}
	for name, set := range payers {
		set("Wages", "employer")
		was := before()
		cases[name] = o.asks("receiver", "PostSalary", map[string]string{"namespace": "eu", "transfer_id": uuid.NewString(), "employer": employer.String(), "worker": worker.String(), "unit": "USD", "amount": "100"})
		if after := before(); after != was {
			t.Errorf("a refused salary left something behind: before\n%s\nafter\n%s", was, after)
		}
	}
	o.sameAnswers("a full total", cases, "LEDGER_RANGE", "earned", "!"+employer.String(), "!INSUFFICIENT")
}

// openFollowing is openOutside with a policy that answers the command Approve with those that approve is given.
func openFollowing(t *testing.T, store e2e.ResourceStore) (o *outside, approve func(who string, cmds ...loom.Command) map[string]string) {
	t.Helper()
	reg := books.NewRegistry()
	var follow []loom.Command
	for _, p := range reg.Policies {
		if p.Name == "payApproved" {
			p.React = func(context.Context, *loom.Event) (loom.Commands, error) { return follow, nil }
		}
	}
	o = openOutsideWith(t, store, reg)
	return o, func(who string, cmds ...loom.Command) map[string]string {
		follow = cmds
		id := uuid.NewString()
		return map[string]string{
			"REST":    o.post(who, "Approve", fmt.Sprintf(`{"namespace":"eu","aggregate_id":%q,"org":%q,"payee":%q,"amount":1}`, id, o.org, o.payee)),
			"GraphQL": o.query(who, fmt.Sprintf(`mutation{approve(input:{namespace:"eu",aggregateId:%q,org:%q,payee:%q,amount:1}){status}}`, id, o.org, o.payee)),
			"MCP":     o.tool(who, "dispatch", "approve", fmt.Sprintf(`{"input":{"namespace":"eu","aggregateId":%q,"org":%q,"payee":%q,"amount":1}}`, id, o.org, o.payee)),
		}
	}
}

// testGatewaySeveralTransfers: a policy may post more than one transfer for a command. The first that is
// refused ends them all, so what a later one says would tell that the ones before it were not refused.
func testGatewaySeveralTransfers(t *testing.T, o *outside) {
	o, approve := openFollowing(t, o.store)
	o.must(purchase(o.buyer, 5))
	open, failed := pay(o.org, o.payee, 5), pay(o.org, o.payee, 6)
	o.must(open, failed)
	o.must(fail(failed.TransferID))
	limit := func(minimum string) {
		o.exec(`UPDATE loom_ledger_accounts SET minimum=` + minimum + ` WHERE ledger='Payouts' AND account='org'`)
	}
	spend := func(amount int64) loom.Command {
		return &booksgen.PostUnlock{Namespace: "eu", TransferID: uuid.New(), Customer: booksgen.CreditsCustomer(o.buyer), Amount: amount}
	}
	before := o.everything()

	// a transfer that the customer may not read, and then one of theirs
	cases := map[string]map[string]string{"fine": approve("customer", pay(o.org, o.payee, 5), spend(8))}
	limit("0")
	cases["short"] = approve("customer", pay(o.org, o.payee, 5), spend(8))
	o.sameAnswers("a hidden transfer first", cases, "TRANSFER_REFUSED", "Payouts", "!Credits", "!INSUFFICIENT", "!"+o.buyer.String())
	// theirs first: what comes after it is never asked
	cases = map[string]map[string]string{"short": approve("customer", spend(8), pay(o.org, o.payee, 5))}
	limit("NULL")
	cases["fine"] = approve("customer", spend(8), pay(o.org, o.payee, 5))
	o.sameAnswers("their own transfer first", cases, "INSUFFICIENT", o.buyer.String())
	// who may read the first is told of the second
	for surface, answer := range approve("finance", pay(o.org, o.payee, 5), spend(8)) {
		o.says("staff over "+surface, answer, "INSUFFICIENT", o.buyer.String())
	}

	// a step of a transfer that they may not read, and then one of theirs. The id is the policy's, and not
	// one that the caller sent, so no answer has it: they are compared as they are
	odd := pay(o.org, o.payee, 7) // its log has a step that this build does not know
	gone, there, strange := purchase(uuid.New(), 9), purchase(uuid.New(), 9), purchase(uuid.New(), 9)
	o.must(odd, gone, there, strange)
	for _, back := range []*booksgen.PostPurchase{gone, strange} {
		o.must(&booksgen.ReturnCredits{Namespace: "eu", TransferID: back.TransferID, ReturnID: uuid.New(), Amount: 9, Reason: "x"})
	}
	for _, id := range []uuid.UUID{odd.TransferID, strange.TransferID} {
		o.exec(fmt.Sprintf(`UPDATE loom_events SET type='Odd' WHERE CAST(aggregate_id AS text)='%s'`, id))
	}
	before = o.everything()
	none := uuid.New()
	noID := func(ids ...uuid.UUID) (texts []string) {
		for _, id := range ids {
			texts = append(texts, "!"+id.String())
		}
		return append(texts, "TRANSFER_NOT_FOUND", "!transfer_id", "!INSUFFICIENT", "!STATE", "!Odd")
	}
	o.sameAnswers("a step of a hidden transfer first", map[string]map[string]string{
		"fine":      approve("customer", settle(open.TransferID), spend(8)),
		"failed":    approve("customer", settle(failed.TransferID), spend(8)),
		"odd":       approve("customer", settle(odd.TransferID), spend(8)),
		"not there": approve("customer", settle(none), spend(8)),
	}, noID(open.TransferID, failed.TransferID, odd.TransferID, none)...)
	// a transfer in the place of a hidden one: a pending one may not be replaced, and a failed one may
	instead := func(old uuid.UUID) loom.Command {
		cmd := spend(8).(*booksgen.PostUnlock)
		cmd.Replaces = old
		return cmd
	}
	o.sameAnswers("in the place of a hidden transfer", map[string]map[string]string{
		"fine":      approve("customer", instead(gone.TransferID)),
		"in force":  approve("customer", instead(there.TransferID)),
		"odd":       approve("customer", instead(strange.TransferID)),
		"not there": approve("customer", instead(none)),
	}, noID(gone.TransferID, there.TransferID, strange.TransferID, none)...)
	// who may read the transfer is told which it is
	for surface, answer := range approve("finance", settle(failed.TransferID)) {
		o.says("staff over "+surface, answer, "TRANSFER_STATE", failed.TransferID.String())
	}

	// a transfer that the unit itself has posted is gone again, and still is one that they may read
	made := pay(o.org, o.payee, 5)
	for surface, answer := range approve("finance", made, fail(made.TransferID), settle(made.TransferID)) {
		o.says("a step of a new transfer over "+surface, answer, "TRANSFER_STATE", `!NOT_FOUND`)
	}
	for surface, answer := range approve("customer", made, fail(made.TransferID), settle(made.TransferID)) {
		o.says("a step of a new hidden transfer over "+surface, answer, "TRANSFER_REFUSED", "!STATE", "!"+made.TransferID.String())
	}
	if after := o.everything(); after != before {
		t.Errorf("a refused command left something behind: before\n%s\nafter\n%s", before, after)
	}
	for surface, answer := range approve("customer", spend(1)) {
		o.says("one that the balance allows over "+surface, answer, `"status":"ok"`)
	}
}

// testGatewayBatchRefusal: an item that is refused when the batch is handed in says so as the command
// alone does, with the number of the item, and none of them is taken.
func testGatewayBatchRefusal(t *testing.T, o *outside) {
	old := uuid.New()
	fine := o.payBody(uuid.New(), `"5"`)
	instead := strings.Replace(o.payBody(uuid.New(), `"5"`), `"unit"`, fmt.Sprintf(`"replaces":%q,"unit"`, old), 1)
	batch := func(command, body string) string {
		status, answer := o.http(o.rest, "operator", http.MethodPost, "/batches",
			fmt.Sprintf(`{"namespace":"eu","commands":[{"command":"PostPay","body":%s},{"command":%q,"body":%s}]}`, fine, command, body))
		return fmt.Sprint(status, " ", answer)
	}
	o.says("alone", o.post("operator", "PostPay", instead), "404 ", `"code":"TRANSFER_NOT_FOUND"`, `"transfer_id":"`+old.String()+`"`)
	o.says("in a batch", batch("PostPay", instead), "404 ", `"code":"TRANSFER_NOT_FOUND"`, `"ledger":"Payouts"`, `"transfer_id":"`+old.String()+`"`, `"item":1`, "item 1: ")
	// what is no refusal of the ledger has no code
	o.says("a number", batch("PostPay", o.payBody(uuid.New(), `10.9`)), "400 ", "item 1: ", "amount", "!code")
	o.says("a closed command", batch("PostFee", `{}`), "400 ", "item 1: ", "unknown command PostFee", "!code")
	o.says("no command", batch("Nothing", `{}`), "400 ", "item 1: ", "unknown command", "Nothing", "!code")
	if got := o.lines(`SELECT id FROM loom_batches`); len(got) > 0 {
		t.Errorf("there are batches: %v", got)
	}
	o.says("a batch", batch("PostPay", o.payBody(uuid.New(), `"5"`)), "202 ", `"total":2`)
}

// testGatewayAnotherBuild: a build may serve a store in which one that declares more has posted, as while
// a new version is rolled out. It has no rule for what it does not declare, and still lists it.
func testGatewayAnotherBuild(t *testing.T, o *outside) {
	o.who["chief"] = loomgql.Access{All: true, Roles: map[string]string{"*": "finance"}, Attrs: map[string]string{"kind": "staff"}}
	auth := func(r *http.Request) (loomgql.Access, error) {
		return o.who[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")], nil
	}
	serve := func(h http.Handler) *httptest.Server {
		srv := httptest.NewServer(loomgql.Protect(auth, h))
		t.Cleanup(srv.Close)
		return srv
	}
	noProvider := func(reg *loom.Registry) {
		for _, l := range reg.Ledgers {
			l.Accounts = slices.DeleteFunc(l.Accounts, func(a loom.LedgerAccountDef) bool { return a.Name == "provider" })
			l.Transfers = slices.DeleteFunc(l.Transfers, func(d loom.LedgerTransferDef) bool { return d.Name == "PayOut" })
		}
	}
	noStock := func(reg *loom.Registry) {
		reg.Ledgers = slices.DeleteFunc(reg.Ledgers, func(l *loom.LedgerDef) bool { return l.Name == "Stock" })
		reg.Events = slices.DeleteFunc(reg.Events, func(e *loom.EventDef) bool { return strings.HasPrefix(e.Name, "Stock") })
	}
	build := func(less ...func(*loom.Registry)) (*loom.Client, *httptest.Server) {
		reg := books.NewRegistry()
		for _, drop := range less {
			drop(reg)
		}
		c := booksClient(t, o.store, 0, reg)
		return c, serve(c.HTTPHandler())
	}
	whole := serve(o.HTTPHandler())
	ofAccount, withoutAccount := build(noProvider)
	ofLedger, withoutLedger := build(noStock)
	_, withoutBoth := build(noProvider, noStock)

	// a stream that began before the other build came ends at the first event that it cannot judge
	comes := func(c *loom.Client, srv *httptest.Server, unknown, name string, posts loom.Command) {
		t.Helper()
		// what the build posts itself wakes its streams. For another one they look every 2 seconds
		wake := func() {
			if err := c.Dispatch(t.Context(), pay(o.org, o.payee, 77)); err != nil {
				t.Fatal(err)
			}
		}
		// what the store knows of the other build comes and goes in one statement, as its Migrate commits it
		o.exec(`UPDATE loom_ledger_accounts SET service='not yet' WHERE ` + unknown)
		stream := o.stream(srv, "chief")
		wake()
		o.streamed(stream, `"amount":"77"`)
		o.exec(`UPDATE loom_ledger_accounts SET service='books' WHERE service='not yet'`)
		o.must(posts)
		wake()
		o.streamEnds(stream, name)
	}
	out := payOut(o.payee, uuid.New(), large)
	comes(ofLedger, withoutLedger, `ledger='Stock'`, "StockPending", &booksgen.PostReceive{Namespace: "eu", TransferID: uuid.New(), Shelf: booksgen.StockShelf(uuid.New()), OrderID: uuid.New(), Amount: large})
	comes(ofAccount, withoutAccount, `account='provider'`, "provider", out)

	// a batch of the other build whose transfer has an id that is taken, and what it left as dead letters
	if err := o.Start(t.Context(), 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	again := payOut(o.payee, uuid.New(), large+2)
	again.TransferID = out.TransferID
	batch, err := o.EnqueueBatch(t.Context(), "eu", []loom.Command{again})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, t.Context(), "the batch", func() bool { return strings.Contains(o.get("operator", "/batches/"+batch.String()), `"failed":1`) })
	letter := map[bool]string{true: `CAST('%s' AS blob)`, false: `'%s'`}[o.lite != nil]
	for _, envelope := range []string{
		`{"aggregate_type":"Stock","type":"StockPending","data":{"transfer":"Receive","from":"supplier","to":"shelf","counts_from":"2026-01-02T03:04:05Z","amount":9007199254740993}}`,
		`{"command_type":"PostPayOut","command":{"namespace":"eu","transfer_id":"` + uuid.NewString() + `","amount":9007199254740993}}`,
		// neither is of a ledger, so neither is changed
		`{"aggregate_type":"Parcel","type":"ParcelSent","data":{"from":"here","to":"there","amount":4243}}`,
		`{"command_type":"SendParcel","command":{"namespace":"eu","aggregate_id":"` + uuid.NewString() + `","transfer_id":"x","amount":4244}}`,
	} {
		o.exec(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('books', 'x', ` + fmt.Sprintf(letter, envelope) + `, 'e', 1)`)
	}

	failures := "/batches/" + batch.String() + "/failures"
	for _, path := range []string{"/ledgers/balances", "/ledgers/pending", "/ledgers/overdrawn", "/events", "/events/stream", "/stats", "/dead_letters", "/dead_letters/dismissed", "/batches", failures} {
		for name, srv := range map[string]*httptest.Server{"an account": withoutAccount, "a ledger": withoutLedger} {
			status, answer := o.http(srv, "chief", http.MethodGet, path, "")
			o.says("without "+name+" "+path, fmt.Sprint(status, " ", answer), "403 ", "denied", "!9007", "!provider", "!Stock")
		}
		if path != "/events/stream" { // which has no end
			status, answer := o.http(whole, "chief", http.MethodGet, path, "")
			o.says("a build with all of them "+path, fmt.Sprint(status, " ", answer), "200 ")
		}
	}
	// who may do anything is asked no rule, so none is missing. What they get is exact
	for path, texts := range map[string][]string{
		"/ledgers/balances": {`"provider"`, `"Stock"`, `"9007199254740993"`},
		"/ledgers/pending":  {`"provider"`, `"Stock"`, `"9007199254740993"`},
		"/events":           {`"PayoutsPending"`, `"StockPending"`, `"amount":"9007199254740993"`},
		failures:            {`"PostPayOut"`, `"amount":"9007199254740995"`},
		"/dead_letters":     {`"StockPending"`, `"PostPayOut"`, `"amount":"9007199254740993"`, `"amount":4243`, `"amount":4244`},
	} {
		status, answer := o.http(withoutBoth, "operator", http.MethodGet, path, "")
		o.says("an operator "+path, fmt.Sprint(status, " ", answer), append(texts, "200 ", "!:9007")...)
	}
}

// showsEverything are the routes of HTTPHandler that show what the store has, whichever account it is of. Any
// other shows nothing of a ledger, or asks for itself who may read what.
var showsEverything = []string{
	"GET /events", "GET /events/stats", "GET /events/stream", "GET /stats", "GET /dedup", "GET /effects", "POST /effects/resolve",
	"GET /dead_letters", "POST /dead_letters/{id}/redrive", "GET /dead_letters/dismissed", "POST /dead_letters/{id}/dismiss", "GET /retries",
	"POST /shred", "POST /projections/{name}/rebuild", "POST /runners/{name}/skip", "POST /processes/{name}/replay", "POST /streams/delete", "POST /reset",
	"GET /runners", "GET /diagnostics", "GET /perf", "GET /retention", "POST /retention/{action}", "GET /resources", "GET /timers",
	"GET /batches", "POST /batches", "GET /batches/{id}", "GET /batches/{id}/failures", "GET /batches/{id}/stream",
}

var showsNoAccount = []string{
	"POST /commands/{name}", "POST /uploads", "POST /uploads/{session}/parts", "POST /uploads/{session}/complete", "GET /files",
	"GET /entities/{name}", "GET /entities/{name}/{id}", "GET /entities/{name}/{id}/stream", "GET /records/{name}", "GET /records/{name}/{id}",
	"GET /aggregates/{name}/{id}", "GET /aggregates/{name}/{id}/stream",
	"POST /series/{name}", "POST /series/{name}/retract", "GET /series/{name}", "GET /series/{name}/buckets",
	"GET /console", "GET /registry", "GET /health",
}

// testGatewayNoLedgerBuild: a build that declares no ledger serves a store in which another one has posted, as after
// a rollback. It has no rule for any account, so what shows them all is only for who is asked no rule.
func testGatewayNoLedgerBuild(t *testing.T, o *outside) {
	source, err := os.ReadFile("../../api.go")
	if err != nil {
		t.Fatal(err)
	}
	var routes []string
	for _, found := range regexp.MustCompile(`mux\.HandleFunc\("([^"]+)"`).FindAllStringSubmatch(string(source), -1) {
		routes = append(routes, found[1])
	}
	known := slices.Concat(showsEverything, showsNoAccount)
	slices.Sort(routes)
	slices.Sort(known)
	if !slices.Equal(routes, known) {
		t.Errorf("HTTPHandler has the routes\n%q\nand this test knows\n%q\nA new one shows accounts, or it does not", routes, known)
	}

	o.who["chief"] = loomgql.Access{All: true, Mutate: true, Roles: map[string]string{"*": "finance"}, Attrs: map[string]string{"kind": "staff"}}
	paid := pay(o.org, o.payee, large)
	o.must(paid)
	if err := o.Start(t.Context(), 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	again := pay(o.org, o.payee, large+2)
	again.TransferID, again.PaymentID = paid.TransferID, paid.PaymentID
	batch, err := o.EnqueueBatch(t.Context(), "eu", []loom.Command{again})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, t.Context(), "the batch", func() bool { return strings.Contains(o.get("operator", "/batches/"+batch.String()), `"failed":1`) })
	letter := map[bool]string{true: `CAST('%s' AS blob)`, false: `'%s'`}[o.lite != nil]
	o.exec(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('books', 'x', ` +
		fmt.Sprintf(letter, `{"command_type":"PostPay","command":{"namespace":"eu","transfer_id":"`+uuid.NewString()+`","amount":9007199254740993}}`) + `, 'e', 1)`)

	c := noLedgers(t, o.store)
	srv := httptest.NewServer(loomgql.Protect(func(r *http.Request) (loomgql.Access, error) {
		return o.who[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")], nil
	}, c.HTTPHandler()))
	t.Cleanup(srv.Close)
	ask := func(who, route string, id uuid.UUID) string {
		t.Helper()
		method, path, _ := strings.Cut(route, " ")
		if strings.HasPrefix(path, "/dead_letters/") {
			path = strings.Replace(path, "{id}", "1", 1)
		}
		if strings.HasPrefix(path, "/batches/") {
			id = batch
		}
		path = strings.NewReplacer("{name}", "Payouts", "{id}", id.String(), "{session}", id.String(), "{action}", "run").Replace(path)
		status, answer := o.http(srv, who, method, path+"?namespace=eu&key="+id.String(), "{}")
		return fmt.Sprint(status, " ", answer)
	}
	hidden := []string{"!900719", "!Payouts", "!Pay", "!payee", "!" + o.payee.String(), "!" + paid.TransferID.String(), "!TRANSFER_"}
	for _, who := range []string{"chief", "finance", "clerk"} {
		for _, route := range showsEverything {
			o.says(route+" as "+who, ask(who, route, paid.TransferID), append(hidden, "403 ", "access denied")...)
		}
		other := uuid.New()
		steady := regexp.MustCompile(`"(at|observed_at|history)":("[^"]*"|\[[^]]*\])`) // of /health
		for _, route := range showsNoAccount {
			there, not := ask(who, route, paid.TransferID), strings.ReplaceAll(ask(who, route, other), other.String(), paid.TransferID.String())
			if steady.ReplaceAllString(there, "") != steady.ReplaceAllString(not, "") {
				t.Errorf("%s as %s says of a transfer\n%.500s\nand of none\n%.500s", route, who, there, not)
			}
			o.says(route+" as "+who, there, "!900719", "!"+o.payee.String(), "!TRANSFER_")
		}
	}
	// the lists for an operator are of the store, and what is about one account needs its declaration
	lists := map[string]string{"/ledgers/balances": `"pending_in":"9007199254740993"`, "/ledgers/pending": `"amount":"9007199254740993"`, "/ledgers/overdrawn": `"min":"9007199254740994"`}
	o.exec(`UPDATE loom_ledger_accounts SET minimum=9007199254740994 WHERE ledger='Payouts' AND account='payee'`)
	for path, text := range lists {
		o.says(path+" as an operator", ask("operator", "GET "+path, paid.TransferID), "200 ", `"scale":"8"`, `"payee"`, text, "!:9007")
		for _, who := range []string{"chief", "finance", "clerk"} {
			o.says(path+" as "+who, ask(who, "GET "+path, paid.TransferID), append(hidden, "403 ", "access denied")...)
		}
	}
	open := httptest.NewServer(c.HTTPHandler())
	t.Cleanup(open.Close)
	_, page := o.http(open, "", http.MethodGet, "/console", "")
	if shown, ran := consoleLedgers(t, open.URL, page); ran {
		o.says("the console", shown, "as of ", ">90071992.54740993<", ">90071992.54740994<", "!could not be read")
	}
	for _, who := range []string{"chief", "operator"} {
		for _, path := range []string{
			"/ledgers/Payouts/transfers/" + paid.TransferID.String() + "?namespace=eu",
			account("Payouts", "payee", o.payee, "balance", ""), account("Payouts", "payee", o.payee, "statement", ""), account("Payouts", "payee", o.payee, "totals/x", "&year=2026"),
		} {
			if status, answer := o.http(srv, who, http.MethodGet, path, ""); fmt.Sprint(status, " ", answer) != "404 404 page not found" {
				t.Errorf("%s as %s: got %d %s", path, who, status, answer)
			}
		}
		status, answer := o.http(srv, who, http.MethodPost, "/commands/PostPay", o.payBody(uuid.New(), `"5"`))
		o.says("a command as "+who, fmt.Sprint(status, " ", answer), "404 ", "unknown command PostPay")
	}
	// who may do anything gets all of it, exact and with its code
	texts := map[string][]string{
		"GET /events":                {`"PayoutsPending"`, `"amount":"9007199254740993"`},
		"GET /events/stats":          {`"PayoutsPending":1`},
		"GET /stats":                 {`"ledger_pending":1`},
		"GET /dead_letters":          {`"PostPay"`, `"amount":"9007199254740993"`},
		"GET /batches/{id}/failures": {`"PostPay"`, `"amount":"9007199254740995"`, `"code":"TRANSFER_MISMATCH"`, `"details":{`, `"fields":"amount"`},
	}
	for _, route := range showsEverything {
		if strings.HasPrefix(route, "GET ") && !strings.HasSuffix(route, "/stream") { // which has no end
			o.says(route+" as an operator", ask("operator", route, paid.TransferID), append(texts[route], "200 ", "!:9007")...)
		}
	}
}

// testGatewayLateLedger: builds that declare no ledger were serving before there was one, as in the first rollout
// of a ledger. Until then their service is served as it always was. Each is asked for one route, so that none
// has learned of the ledger from another.
func testGatewayLateLedger(t *testing.T, store e2e.ResourceStore) {
	who := map[string]loomgql.Access{
		"chief":    {All: true, Mutate: true, Roles: map[string]string{"*": "finance"}, Attrs: map[string]string{"kind": "staff"}},
		"operator": {All: true, Mutate: true},
	}
	auth := func(r *http.Request) (loomgql.Access, error) {
		return who[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")], nil
	}
	o := &outside{ledgerBooks: &ledgerBooks{t: t}}
	batch := uuid.New()
	texts := map[string][]string{
		"/events":       {`"amount":"9007199254740993"`},
		"/events/stats": {`"PayoutsPending":1`},
		"/stats":        {`"ledger_pending":1`},
		"/dead_letters": {`"amount":"9007199254740995"`, "Payouts has another transfer"},
		"/retries":      {`"items":[`},
		"/batches":      {`"failed":1`},
		"/batches/" + batch.String() + "/failures": {`"amount":"9007199254740997"`, `"code":"TRANSFER_MISMATCH"`, `"details":{"fields":"amount"}`},
		"/ledgers/balances":                        {`"payee"`, `"pending_in":"9007199254740993"`},
		"/ledgers/pending":                         {`"amount":"9007199254740993"`},
		"/ledgers/overdrawn":                       {`"items":[`},
	}
	servers := map[string]*httptest.Server{}
	for path := range texts {
		for as := range who {
			c := noLedgers(t, store)
			if len(servers) == 0 {
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			srv := httptest.NewServer(loomgql.Protect(auth, c.HTTPHandler()))
			t.Cleanup(srv.Close)
			servers[as+path] = srv
			status, answer := o.http(srv, as, http.MethodGet, path, "")
			if strings.HasPrefix(path, "/ledgers/") {
				o.says("before there is a ledger "+path, fmt.Sprint(status, " ", answer), "404 404 page not found")
				continue
			}
			o.says("before there is a ledger "+path, fmt.Sprint(status, " ", answer), "200 ", "!ledger")
		}
	}
	stream := o.stream(servers["chief/events"], "chief")

	b := openBooks(t, store)
	b.must(pay(uuid.New(), uuid.New(), large))
	letter := map[bool]string{true: `CAST('%s' AS blob)`, false: `'%s'`}[b.lite != nil] // how each store keeps JSON
	command := `{"namespace":"eu","transfer_id":"` + uuid.NewString() + `","amount":%d}`
	b.exec(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('books', 'x', ` +
		fmt.Sprintf(letter, `{"command_type":"PostPay","command":`+fmt.Sprintf(command, large+2)+`}`) + `, 'ledger Payouts has another transfer', 1)`)
	b.exec(fmt.Sprintf(`INSERT INTO loom_batches (id, service, namespace, status, total, done, failed) VALUES ('%s', 'books', 'eu', 'done', 1, 0, 1)`, batch))
	b.exec(fmt.Sprintf(`INSERT INTO loom_batch_items (service, batch_id, seq, command_type, command, status, error, claimed_at) VALUES ('books', '%s', 0, 'PostPay', %s, 'failed', 'ledger Payouts has another transfer', CURRENT_TIMESTAMP)`,
		batch, fmt.Sprintf(letter, fmt.Sprintf(command, large+4))))
	b.exec(fmt.Sprintf(`INSERT INTO loom_ledger_batch_refusals (service, batch_id, seq, refusal) VALUES ('books', '%s', 0, '{"code":"TRANSFER_MISMATCH","details":{"fields":"amount"}}')`, batch))

	for path, want := range texts {
		status, answer := o.http(servers["chief"+path], "chief", http.MethodGet, path, "")
		if got := fmt.Sprint(status, " ", answer); !strings.HasPrefix(got, "403 ") {
			t.Errorf("%s with a ledger, as a caller of whom it is not known what they may read: got %.500s", path, got)
		} else {
			o.says(path, got, "access denied", "!Payouts", "!900719")
		}
		status, answer = o.http(servers["operator"+path], "operator", http.MethodGet, path, "")
		o.says("an operator "+path, fmt.Sprint(status, " ", answer), append(want, "200 ", "!:900719")...)
	}
	o.streamEnds(stream, "Payouts")
}

// testGatewayOtherAmounts: a build that does not declare a ledger lists its amounts with the scale that the store
// has, and in smallest parts if it has none. A number without either would be read as a hundred times as much.
func testGatewayOtherAmounts(t *testing.T, o *outside) {
	worker := uuid.New()
	o.must(&booksgen.PostSalary{Namespace: "eu", TransferID: uuid.New(), Employer: booksgen.WagesEmployer(uuid.New()), Worker: booksgen.WagesWorker(worker), Amount: 1234, Unit: "USD"})
	o.exec(`UPDATE loom_ledger_accounts SET minimum=567 WHERE ledger='Wages' AND account='worker'`)
	reg := books.NewRegistry()
	reg.Ledgers = slices.DeleteFunc(reg.Ledgers, func(l *loom.LedgerDef) bool { return l.Name == "Wages" })
	reg.Events = slices.DeleteFunc(reg.Events, func(e *loom.EventDef) bool { return strings.HasPrefix(e.Name, "Wages") })
	other := booksClient(t, o.store, 0, reg)
	srv := httptest.NewServer(other.HTTPHandler())
	t.Cleanup(srv.Close)

	check := func(when string, lines, console []string) {
		t.Helper()
		for list, amounts := range map[string][]string{
			"balances": {`"pending_in":"1234"`}, "pending": {`"amount":"1234"`}, "overdrawn": {`"balance":"1234"`, `"min":"567"`},
		} {
			_, answer := o.http(srv, "", http.MethodGet, "/ledgers/"+list, "")
			o.says(when+": the list of "+list, answer, append(amounts, lines...)...)
			var out strings.Builder
			if err := ledgercli.Run(t.Context(), other, []string{list}, &out); err != nil {
				t.Fatal(err)
			}
			o.says(when+": the command "+list, out.String(), append(amounts, lines...)...)
		}
		_, page := o.http(srv, "", http.MethodGet, "/console", "")
		if shown, ran := consoleLedgers(t, srv.URL, page); ran {
			o.says(when+": the console", shown, console...)
		} else {
			o.says(when+": the page", page, `" smallest parts"`, "money(digits, line.scale)")
		}
	}
	check("a scale in the store", []string{`"scale":"2"`, "!smallest"}, []string{">12.34<", ">5.67<", ">-12.34<", "!>1234<", "!smallest parts<"})
	o.exec(`DELETE FROM loom_ledgers WHERE name='Wages'`)
	check("no scale", []string{`"scale":"smallest parts"`}, []string{">1234 smallest parts<", ">567 smallest parts<", "!>1234<", "!12.34"})
}

// consoleLedgers is what the script of the console page writes into its Ledgers tab, read from the server. It takes
// node, and says so if there is none.
func consoleLedgers(t *testing.T, url, page string) (shown string, ran bool) {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Log("there is no node here, so the script of the console was not run")
		return "", false
	}
	part := func(from, to string) string {
		_, rest, found := strings.Cut(page, from)
		body, _, ends := strings.Cut(rest, to)
		if !found || !ends {
			t.Fatalf("the page has nothing between %q and %q", from, to)
		}
		return body
	}
	script := `const cells = {}, base = process.argv[1];
const document = {getElementById: id => cells[id] ??= {querySelectorAll: () => [], replaceChildren() {}}};
const fetched = fetch; globalThis.fetch = path => fetched(base + "/" + path);
` + part("\"use strict\";", "// --- tabs") + part("// --- ledgers ---", `$("lgGo").onclick`) + `
loadLedgers().then(() => console.log(cells.lgMessage.textContent, cells.lgOverdrawn.innerHTML, cells.lgPending.innerHTML, cells.lgBalances.innerHTML));`
	ctx, cancel := context.WithTimeout(t.Context(), answerLimit)
	defer cancel()
	out, err := exec.CommandContext(ctx, node, "-e", script, url).CombinedOutput()
	if err != nil {
		t.Fatalf("the script of the console, for up to %s: %v\n%s", answerLimit, err, out)
	}
	return string(out), true
}
