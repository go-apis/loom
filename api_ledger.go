package loom

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

func (c *Client) ledgerRoutes(mux *http.ServeMux) {
	if len(c.reg.Ledgers) == 0 {
		// another build may have posted, and what it did needs an operator's look all the same
		mux.HandleFunc("/ledgers/balances", c.ifLedgerKept(c.apiLedgerBalances))
		mux.HandleFunc("/ledgers/pending", c.ifLedgerKept(c.apiLedgerPending))
		mux.HandleFunc("/ledgers/overdrawn", c.ifLedgerKept(c.apiLedgerOverdrawn))
		return
	}
	mux.HandleFunc("GET /ledgers/balances", c.apiLedgerBalances)
	mux.HandleFunc("GET /ledgers/pending", c.apiLedgerPending)
	mux.HandleFunc("GET /ledgers/overdrawn", c.apiLedgerOverdrawn)
	const account = "GET /ledgers/{ledger}/accounts/{account}/"
	mux.HandleFunc(account+"balance", c.apiLedgerRead(func(r *http.Request, namespace string, a LedgerAccount, p url.Values) (any, error) {
		return c.LedgerGateway().Balance(r.Context(), namespace, a, p.Get("unit"))
	}))
	mux.HandleFunc(account+"statement", c.apiLedgerRead(func(r *http.Request, namespace string, a LedgerAccount, p url.Values) (any, error) {
		after, err := wholeNumber(p, "after", 0)
		if err != nil {
			return nil, err
		}
		limit, err := wholeNumber(p, "limit", 100)
		if err != nil {
			return nil, err
		}
		entries, err := c.LedgerGateway().Statement(r.Context(), StatementQuery{Namespace: namespace, Account: a, Unit: p.Get("unit"), After: after, Limit: int(limit)})
		return map[string]any{"items": orEmpty(entries)}, err
	}))
	mux.HandleFunc(account+"totals/{total}", c.apiLedgerRead(func(r *http.Request, namespace string, a LedgerAccount, p url.Values) (any, error) {
		if p.Get("year") == "" {
			return nil, &ledgerAskError{errors.New("year is required")}
		}
		year, err := wholeNumber(p, "year", 0)
		if err != nil {
			return nil, err
		}
		return c.LedgerGateway().Total(r.Context(), TotalQuery{Namespace: namespace, Account: a, Total: r.PathValue("total"), Unit: p.Get("unit"), Year: int(year)})
	}))
	mux.HandleFunc("GET /ledgers/{ledger}/transfers/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := uuid.Parse(r.PathValue("id"))
		if err != nil {
			apiError(w, http.StatusBadRequest, "bad id")
			return
		}
		t, err := c.LedgerGateway().Transfer(r.Context(), r.PathValue("ledger"), r.URL.Query().Get("namespace"), id)
		if err != nil {
			apiFail(w, r, http.StatusInternalServerError, err)
			return
		}
		if t == nil {
			apiError(w, http.StatusNotFound, "not found")
			return
		}
		writeJSON(w, http.StatusOK, t)
	})
}

// ifLedgerKept is a list for a build that declares no ledger. Without one in the store there is no such route,
// whatever the method.
func (c *Client) ifLedgerKept(list http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		kept, err := c.keepsLedgers(r.Context())
		switch {
		case err != nil:
			apiError(w, http.StatusInternalServerError, err.Error())
		case !kept || r.Method != http.MethodGet && r.Method != http.MethodHead:
			http.NotFound(w, r)
		default:
			list(w, r)
		}
	}
}

// apiLedgerRead is a read of one account.
func (c *Client) apiLedgerRead(read func(r *http.Request, namespace string, a LedgerAccount, p url.Values) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Query()
		a := LedgerAccount{Ledger: r.PathValue("ledger"), Name: r.PathValue("account")}
		if id := p.Get("id"); id != "" {
			var err error
			if a.ID, err = uuid.Parse(id); err != nil {
				apiError(w, http.StatusBadRequest, "bad id")
				return
			}
		}
		out, err := read(r, p.Get("namespace"), a, p)
		if err != nil {
			apiFail(w, r, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, out)
	}
}

func wholeNumber(p url.Values, name string, missing int64) (int64, error) {
	if p.Get(name) == "" {
		return missing, nil
	}
	n, err := strconv.ParseInt(p.Get(name), 10, 64)
	if err != nil {
		return 0, &ledgerAskError{fmt.Errorf("%s is a whole number, not %q", name, p.Get(name))}
	}
	return n, nil
}

// apiDispatchLedger runs a command of a ledger, if the schema opens it.
func (c *Client) apiDispatchLedger(w http.ResponseWriter, r *http.Request, name string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad command body: "+err.Error())
		return
	}
	ctx := WithMeta(r.Context(), Metadata{
		CorrelationID: r.Header.Get("X-Correlation-Id"),
		Actor:         r.Header.Get("X-Actor"),
	})
	if err := c.LedgerGateway().Dispatch(ctx, name, body); err != nil {
		apiFail(w, r, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "ok"})
}

// apiFail answers an error as LedgerOutside has it, with the status that it calls for. Any error
// that has nothing to do with a ledger gets status.
func apiFail(w http.ResponseWriter, r *http.Request, status int, err error) {
	status, body := outsideAnswer(r.Context(), status, err)
	writeJSON(w, status, body)
}

// apiFailItem is apiFail for one item of a batch that is handed in. Its number is in the text, and
// beside the code of a refusal.
func apiFailItem(w http.ResponseWriter, r *http.Request, item int, err error) {
	status, body := outsideAnswer(r.Context(), http.StatusBadRequest, err)
	if errors.Is(err, ErrCommandNotOpen) {
		status = http.StatusBadRequest // as a command that there is not: the route is there
	}
	body["error"] = fmt.Sprintf("item %d: %s", item, body["error"])
	if body["code"] != nil {
		body["item"] = item
	}
	writeJSON(w, status, body)
}

func outsideAnswer(ctx context.Context, status int, err error) (int, map[string]any) {
	err = LedgerOutside(ctx, err)
	body := map[string]any{"error": err.Error()}
	var said *LedgerRefusal
	var denied *ledgerDeniedError
	var ask *ledgerAskError
	switch {
	case errors.As(err, &said):
		body["code"], body["details"] = said.Code, said.Details
		switch said.Code {
		case CodeTransferNotFound:
			status = http.StatusNotFound
		case CodeTransferState, CodeTransferMismatch, CodeTransferReplaced, CodeTotalNotFilled, CodeAccountHeld:
			status = http.StatusConflict
		default:
			status = http.StatusUnprocessableEntity
		}
	case errors.As(err, &denied):
		status = http.StatusForbidden
	case errors.Is(err, ErrCommandNotOpen):
		status = http.StatusNotFound
	case errors.As(err, &ask):
		status = http.StatusBadRequest
	}
	return status, body
}

// showsNoLedger reports whether a route of HTTPHandler answers nothing of a ledger, or asks for
// itself who may read what. Any other, such as the log or the dead letters, shows whatever there
// is, and so may one that is added later.
func (c *Client) showsNoLedger(route string) bool {
	if route == "" { // nothing is served there
		return true
	}
	_, path, _ := strings.Cut(route, " ")
	first, rest, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	switch first {
	case "commands", "entities", "records", "aggregates", "series", "uploads", "files", "health", "console", "registry":
		return true
	case "ledgers":
		return strings.HasPrefix(rest, "{ledger}/")
	}
	return false
}

// asksWhoReads asks ReadsEvery for a route that shows whatever there is. If the caller may not have it, they have
// been told so, and asked is false.
//
// It is asked before the handler runs, and again once it has read and before it says anything: another build may
// add an account in between, and post to it. The first is left out where a build has seen no ledger at all, so
// that a service without one is asked once, except for what writes.
func (c *Client) asksWhoReads(w http.ResponseWriter, r *http.Request) (_ http.ResponseWriter, asked bool) {
	if ledgerGate(r.Context()) == nil {
		return w, true
	}
	if len(c.reg.Ledgers) > 0 || c.ledgerFound.Load() || r.Method == http.MethodPost {
		if err := c.LedgerGateway().ReadsEvery(r.Context()); err != nil {
			apiFail(w, r, http.StatusForbidden, err)
			return w, false
		}
	}
	answer := &lateAnswer{ResponseWriter: w, c: c, r: r}
	if _, ok := w.(http.Flusher); ok {
		return lateStream{answer}, true
	}
	return answer, true
}

// lateAnswer asks who may read what a handler has read, when the handler begins to answer.
type lateAnswer struct {
	http.ResponseWriter
	c              *Client
	r              *http.Request
	asked, refused bool
}

var errLateRefused = errors.New("loom: the caller may not read this")

func (a *lateAnswer) may() bool {
	if !a.asked {
		a.asked = true
		if err := a.c.LedgerGateway().ReadsEvery(a.r.Context()); err != nil {
			a.refused = true
			apiFail(a.ResponseWriter, a.r, http.StatusForbidden, err)
		}
	}
	return !a.refused
}

func (a *lateAnswer) WriteHeader(status int) {
	if a.may() {
		a.ResponseWriter.WriteHeader(status)
	}
}

func (a *lateAnswer) Write(p []byte) (int, error) {
	if !a.may() {
		return 0, errLateRefused
	}
	return a.ResponseWriter.Write(p)
}

func (a *lateAnswer) Unwrap() http.ResponseWriter { return a.ResponseWriter } // for http.ResponseController

// lateStream is a lateAnswer that can be flushed, as an event stream needs it.
type lateStream struct{ *lateAnswer }

func (a lateStream) Flush() { _ = a.FlushError() }

func (a lateStream) FlushError() error {
	if !a.may() {
		return errLateRefused
	}
	return http.NewResponseController(a.ResponseWriter).Flush()
}

// afterAccount is the last line of the page before, for the lists of accounts.
func afterAccount(p url.Values) (namespace string, a LedgerAccount, unit string, err error) {
	a = LedgerAccount{Ledger: p.Get("after_ledger"), Name: p.Get("after_account")}
	if id := p.Get("after_id"); id != "" {
		if a.ID, err = uuid.Parse(id); err != nil {
			err = &ledgerAskError{errors.New("bad after_id")}
		}
	}
	return p.Get("after_namespace"), a, p.Get("after_unit"), err
}

func (c *Client) apiLedgerBalances(w http.ResponseWriter, r *http.Request) {
	var after AccountBalance
	var err error
	after.Namespace, after.Account, after.Unit, err = afterAccount(r.URL.Query())
	limit, limitErr := wholeNumber(r.URL.Query(), "limit", 100)
	if err = errors.Join(err, limitErr); err == nil {
		var out []AccountBalance
		if out, err = c.AccountBalances(r.Context(), after, int(limit)); err == nil {
			writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(out)})
			return
		}
	}
	apiFail(w, r, http.StatusBadRequest, err)
}

func (c *Client) apiLedgerOverdrawn(w http.ResponseWriter, r *http.Request) {
	var after OverdrawnAccount
	var err error
	after.Namespace, after.Account, after.Unit, err = afterAccount(r.URL.Query())
	limit, limitErr := wholeNumber(r.URL.Query(), "limit", 100)
	if err = errors.Join(err, limitErr); err == nil {
		var out []OverdrawnAccount
		if out, err = c.OverdrawnAccounts(r.Context(), after, int(limit)); err == nil {
			writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(out)})
			return
		}
	}
	apiFail(w, r, http.StatusBadRequest, err)
}

func (c *Client) apiLedgerPending(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Query()
	after, err := wholeNumber(p, "after", 0)
	limit, limitErr := wholeNumber(p, "limit", 100)
	var olderThan time.Duration
	var ageErr error
	if age := p.Get("older_than"); age != "" {
		if olderThan, ageErr = time.ParseDuration(age); ageErr != nil {
			ageErr = &ledgerAskError{fmt.Errorf("older_than is an age such as 36h, not %q", age)}
		}
	}
	if err = errors.Join(err, limitErr, ageErr); err == nil {
		var out []PendingTransfer
		if out, err = c.PendingTransfers(r.Context(), olderThan, after, int(limit)); err == nil {
			writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(out)})
			return
		}
	}
	apiFail(w, r, http.StatusBadRequest, err)
}
