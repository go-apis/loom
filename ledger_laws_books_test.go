package loom

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/google/uuid"
)

// The commands and events of the two ledgers, as loom generate writes them for a schema like this one. Which transfers are
// instant, the minimums and the totals are those of the case.
//
//	ledger Cash {
//	  unit currency { scale: 2 }
//	  account box
//	  account hand(id: uuid)
//	  account maker(id: uuid)
//	  transfer Give { from maker, to hand, note: text!, memo: text }
//	  transfer Lend { from hand, to hand, note: text!, memo: text }
//	  transfer Put { from hand, to box, note: text!, memo: text }
//	  transfer Take { from box, to hand, note: text!, memo: text }
//	}
//
// Coins is the same with a unit of its own, so a command to it leaves Unit empty.
type (
	lawLedger interface{ name() string }
	lawCash   struct{}
	lawCoins  struct{}

	lawGive[L lawLedger] struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
		Maker      uuid.UUID `json:"maker"`
		Hand       uuid.UUID `json:"hand"`
		Amount     int64     `json:"amount"`
		Unit       string    `json:"unit"`
		At         time.Time `json:"at,omitzero"`
		Replaces   uuid.UUID `json:"replaces,omitzero"`
		Note       string    `json:"note"`
		Memo       *string   `json:"memo"`
	}
	lawLend[L lawLedger] struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
		FromHand   uuid.UUID `json:"from_hand"`
		ToHand     uuid.UUID `json:"to_hand"`
		Amount     int64     `json:"amount"`
		Unit       string    `json:"unit"`
		At         time.Time `json:"at,omitzero"`
		Replaces   uuid.UUID `json:"replaces,omitzero"`
		Note       string    `json:"note"`
		Memo       *string   `json:"memo"`
	}
	lawPut[L lawLedger] struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
		Hand       uuid.UUID `json:"hand"`
		Amount     int64     `json:"amount"`
		Unit       string    `json:"unit"`
		At         time.Time `json:"at,omitzero"`
		Replaces   uuid.UUID `json:"replaces,omitzero"`
		Note       string    `json:"note"`
		Memo       *string   `json:"memo"`
	}
	lawTake[L lawLedger] struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
		Hand       uuid.UUID `json:"hand"`
		Amount     int64     `json:"amount"`
		Unit       string    `json:"unit"`
		At         time.Time `json:"at,omitzero"`
		Replaces   uuid.UUID `json:"replaces,omitzero"`
		Note       string    `json:"note"`
		Memo       *string   `json:"memo"`
	}
	lawSettle[L lawLedger] struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
		At         time.Time `json:"at,omitzero"`
	}
	lawFail[L lawLedger] struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
		Reason     string    `json:"reason"`
		At         time.Time `json:"at,omitzero"`
	}
	lawReturn[L lawLedger] struct {
		Namespace  string    `json:"namespace"`
		TransferID uuid.UUID `json:"transfer_id"`
		ReturnID   uuid.UUID `json:"return_id"`
		Amount     int64     `json:"amount"`
		Reason     string    `json:"reason"`
		At         time.Time `json:"at,omitzero"`
	}
	lawPending[L lawLedger] struct {
		Amount     int64      `json:"amount"`
		At         time.Time  `json:"at"`
		CountsFrom time.Time  `json:"counts_from"`
		From       string     `json:"from"`
		FromId     uuid.UUID  `json:"from_id"`
		Memo       *string    `json:"memo"`
		Note       *string    `json:"note"`
		Replaces   *uuid.UUID `json:"replaces"`
		To         string     `json:"to"`
		ToId       uuid.UUID  `json:"to_id"`
		Transfer   string     `json:"transfer"`
		Unit       string     `json:"unit"`
	}
	lawSettled[L lawLedger] struct {
		Amount     int64      `json:"amount"`
		At         time.Time  `json:"at"`
		CountsFrom time.Time  `json:"counts_from"`
		From       string     `json:"from"`
		FromId     uuid.UUID  `json:"from_id"`
		Memo       *string    `json:"memo"`
		Note       *string    `json:"note"`
		Replaces   *uuid.UUID `json:"replaces"`
		To         string     `json:"to"`
		ToId       uuid.UUID  `json:"to_id"`
		Transfer   string     `json:"transfer"`
		Unit       string     `json:"unit"`
	}
	lawFailed[L lawLedger] struct {
		Amount     int64      `json:"amount"`
		At         time.Time  `json:"at"`
		CountsFrom time.Time  `json:"counts_from"`
		From       string     `json:"from"`
		FromId     uuid.UUID  `json:"from_id"`
		Memo       *string    `json:"memo"`
		Note       *string    `json:"note"`
		Reason     string     `json:"reason"`
		Replaces   *uuid.UUID `json:"replaces"`
		To         string     `json:"to"`
		ToId       uuid.UUID  `json:"to_id"`
		Transfer   string     `json:"transfer"`
		Unit       string     `json:"unit"`
	}
	lawReturned[L lawLedger] struct {
		Amount     int64      `json:"amount"`
		At         time.Time  `json:"at"`
		CountsFrom time.Time  `json:"counts_from"`
		From       string     `json:"from"`
		FromId     uuid.UUID  `json:"from_id"`
		Left       int64      `json:"left"`
		Memo       *string    `json:"memo"`
		Note       *string    `json:"note"`
		Reason     string     `json:"reason"`
		Replaces   *uuid.UUID `json:"replaces"`
		ReturnId   uuid.UUID  `json:"return_id"`
		Returned   int64      `json:"returned"`
		To         string     `json:"to"`
		ToId       uuid.UUID  `json:"to_id"`
		Transfer   string     `json:"transfer"`
		Unit       string     `json:"unit"`
	}
)

func (lawCash) name() string  { return "Cash" }
func (lawCoins) name() string { return "Coins" }

func lawNameOf[L lawLedger]() string {
	var l L
	return l.name()
}

func (*lawGive[L]) LoomCommand() string                   { return "PostGive" + lawNameOf[L]() }
func (c lawGive[L]) CommandTarget() (string, uuid.UUID)   { return c.Namespace, c.TransferID }
func (*lawLend[L]) LoomCommand() string                   { return "PostLend" + lawNameOf[L]() }
func (c lawLend[L]) CommandTarget() (string, uuid.UUID)   { return c.Namespace, c.TransferID }
func (*lawPut[L]) LoomCommand() string                    { return "PostPut" + lawNameOf[L]() }
func (c lawPut[L]) CommandTarget() (string, uuid.UUID)    { return c.Namespace, c.TransferID }
func (*lawTake[L]) LoomCommand() string                   { return "PostTake" + lawNameOf[L]() }
func (c lawTake[L]) CommandTarget() (string, uuid.UUID)   { return c.Namespace, c.TransferID }
func (*lawSettle[L]) LoomCommand() string                 { return "Settle" + lawNameOf[L]() }
func (c lawSettle[L]) CommandTarget() (string, uuid.UUID) { return c.Namespace, c.TransferID }
func (*lawFail[L]) LoomCommand() string                   { return "Fail" + lawNameOf[L]() }
func (c lawFail[L]) CommandTarget() (string, uuid.UUID)   { return c.Namespace, c.TransferID }
func (*lawReturn[L]) LoomCommand() string                 { return "Return" + lawNameOf[L]() }
func (c lawReturn[L]) CommandTarget() (string, uuid.UUID) { return c.Namespace, c.TransferID }
func (*lawPending[L]) LoomEvent() string                  { return lawNameOf[L]() + "Pending" }
func (*lawSettled[L]) LoomEvent() string                  { return lawNameOf[L]() + "Settled" }
func (*lawFailed[L]) LoomEvent() string                   { return lawNameOf[L]() + "Failed" }
func (*lawReturned[L]) LoomEvent() string                 { return lawNameOf[L]() + "Returned" }

// lawRegistry is a service with the two ledgers as a case declares them.
func lawRegistry(service string, rules *ledgerlaws.Rules) *Registry {
	reg := &Registry{Service: service}
	lawDeclare[lawCash](reg, rules)
	lawDeclare[lawCoins](reg, rules)
	return reg
}

func lawDeclare[L lawLedger](reg *Registry, rules *ledgerlaws.Rules) {
	name := lawNameOf[L]()
	l := &LedgerDef{Name: name, UnitPerTransfer: name == "Cash", Unit: "currency", Scale: 2}
	if name == "Coins" {
		l.Unit, l.Scale = ledgerlaws.Coin, 0
	}
	for _, account := range ledgerlaws.Accounts {
		a := LedgerAccountDef{Name: account, HasID: account != "box"}
		if least, ok := rules.Min[name+" "+account]; ok {
			a.Min = &least
		}
		l.Accounts = append(l.Accounts, a)
	}
	empty := map[string]func() Command{
		"Give": func() Command { return &lawGive[L]{} }, "Lend": func() Command { return &lawLend[L]{} },
		"Put": func() Command { return &lawPut[L]{} }, "Take": func() Command { return &lawTake[L]{} },
	}
	for _, kind := range []string{"Give", "Lend", "Put", "Take"} {
		l.Transfers = append(l.Transfers, LedgerTransferDef{
			Name: kind, From: ledgerlaws.Kinds[kind][0], To: ledgerlaws.Kinds[kind][1], Instant: slices.Contains(rules.Instant, name+" "+kind),
			Command: "Post" + kind + name, New: empty[kind], Required: []string{"note"},
		})
	}
	for _, t := range rules.Totals {
		if t.Ledger == name {
			l.Totals = append(l.Totals, LedgerTotalDef{Name: t.Name, On: t.On, Zone: t.Zone, Step: TransferState(t.Step), Transfers: t.Transfers})
		}
	}
	event := func(empty func() any) string {
		def := &EventDef{Name: empty().(DomainEvent).LoomEvent(), SchemaVersion: 1, New: empty}
		reg.Events = append(reg.Events, def)
		return def.Name
	}
	step := func(event string, empty func() Command) LedgerStepDef {
		return LedgerStepDef{Command: empty().LoomCommand(), Event: event, New: empty}
	}
	l.Pending = event(func() any { return &lawPending[L]{} })
	l.Settle = step(event(func() any { return &lawSettled[L]{} }), func() Command { return &lawSettle[L]{} })
	l.Fail = step(event(func() any { return &lawFailed[L]{} }), func() Command { return &lawFail[L]{} })
	l.Return = step(event(func() any { return &lawReturned[L]{} }), func() Command { return &lawReturn[L]{} })
	reg.Ledgers = append(reg.Ledgers, l)
}

// The names of a case have ids that can be read back. Each has the same one in every namespace and ledger.
func lawTransferID(n int) uuid.UUID { return lawIDOrNone('t', n) }
func lawReturnID(n int) uuid.UUID   { return lawIDOrNone('r', n) }

func lawIDOrNone(kind byte, n int) uuid.UUID {
	if n == 0 {
		return uuid.Nil
	}
	return lawID(kind, 0, n)
}

// lawAccountID is the same for maker1 and hand1: only the name of the account tells them apart.
func lawAccountID(name string) uuid.UUID {
	digits := strings.TrimLeft(name, "abcdefghijklmnopqrstuvwxyz")
	if digits == "" { // box, or the account that a later step does not name
		return uuid.Nil
	}
	n, err := strconv.Atoi(digits)
	if err != nil {
		panic(err)
	}
	return lawID('a', 0, n)
}

func lawAccount(ledger, name string) LedgerAccount {
	return LedgerAccount{Ledger: ledger, Name: strings.TrimRight(name, "0123456789"), ID: lawAccountID(name)}
}

func lawAccountName(name string, id uuid.UUID) string {
	switch {
	case id == uuid.Nil:
		return name
	case id != lawID('a', 0, lawNumber(id)):
		return fmt.Sprintf("%s(%s)", name, id)
	}
	return fmt.Sprintf("%s%d", name, lawNumber(id))
}

func lawCommand(c ledgerlaws.Command) Command {
	if c.Ledger == "Cash" {
		return lawCommandOf[lawCash](c)
	}
	return lawCommandOf[lawCoins](c)
}

func lawCommandOf[L lawLedger](c ledgerlaws.Command) Command {
	id, from, to, instead, unit := lawTransferID(c.ID), lawAccountID(c.From), lawAccountID(c.To), lawTransferID(c.Replaces), c.Unit
	if c.Ledger == "Coins" {
		unit = ""
	}
	switch c.Step + c.Kind {
	case "postGive":
		return &lawGive[L]{c.NS, id, from, to, c.Amount, unit, c.At, instead, c.Note, c.Memo}
	case "postLend":
		return &lawLend[L]{c.NS, id, from, to, c.Amount, unit, c.At, instead, c.Note, c.Memo}
	case "postPut":
		return &lawPut[L]{c.NS, id, from, c.Amount, unit, c.At, instead, c.Note, c.Memo}
	case "postTake":
		return &lawTake[L]{c.NS, id, to, c.Amount, unit, c.At, instead, c.Note, c.Memo}
	case "settle":
		return &lawSettle[L]{c.NS, id, c.At}
	case "fail":
		return &lawFail[L]{c.NS, id, c.Reason, c.At}
	}
	return &lawReturn[L]{c.NS, id, lawReturnID(c.Return), c.Amount, c.Reason, c.At}
}

// lawRefusal is why a command was refused, in the words of the model.
func lawRefusal(err error) string {
	var (
		mismatch     *TransferMismatchError
		state        *TransferStateError
		replaced     *TransferReplacedError
		insufficient *InsufficientError
		room         *LedgerRangeError
		held         *AccountHeldError
		asked        *ledgerAskError
	)
	switch {
	case err == nil:
		return "done"
	case errors.As(err, &mismatch):
		fields := slices.Sorted(slices.Values(mismatch.Fields))
		if mismatch.Step == "" {
			return fmt.Sprintf("mismatch of t%d: %v", lawNumber(mismatch.TransferID), fields)
		}
		return fmt.Sprintf("mismatch of t%d, %s r%d: %v", lawNumber(mismatch.TransferID), mismatch.Step, lawNumber(mismatch.ReturnID), fields)
	case errors.As(err, &state):
		at := string(state.State)
		if at == "" {
			at = "none"
		}
		return fmt.Sprintf("t%d is %s, not %s, %d left of %d", lawNumber(state.TransferID), at, state.Asked, state.Left, state.Amount)
	case errors.As(err, &replaced):
		return fmt.Sprintf("t%d is replaced by t%d", lawNumber(replaced.TransferID), lawNumber(replaced.ReplacedBy))
	case errors.As(err, &insufficient):
		a := insufficient.Account
		return fmt.Sprintf("%s %s %q has %d, not %d above %d", a.Ledger, lawAccountName(a.Name, a.ID), insufficient.Unit, insufficient.Available, insufficient.Asked, insufficient.Min)
	case errors.As(err, &room):
		return "too large: " + err.Error()
	case errors.As(err, &held):
		return "held: " + err.Error()
	case errors.As(err, &asked):
		return "invalid"
	}
	return "another error: " + err.Error()
}
