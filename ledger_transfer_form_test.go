package loom

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
)

type formPaid string

func (p formPaid) Valid() bool { return p == "ach" || p == "wire" }

type formPost struct {
	Namespace  string      `json:"namespace"`
	TransferID uuid.UUID   `json:"transfer_id"`
	Amount     int64       `json:"amount"`
	Needed     formPaid    `json:"needed"`
	Given      formPaid    `json:"given"`
	Maybe      *formPaid   `json:"maybe"`
	Ways       []formPaid  `json:"ways"`
	Tried      []*formPaid `json:"tried"`
	Note       *string     `json:"note"`
}

// formPending has the fields of the ledger's transfers, of which one has fee.
type formPending struct {
	Transfer string    `json:"transfer"`
	Needed   *formPaid `json:"needed"`
	Note     *string   `json:"note"`
	Fee      *int64    `json:"fee"`
}

func (*formPost) LoomCommand() string                 { return "PostForm" }
func (c formPost) CommandTarget() (string, uuid.UUID) { return c.Namespace, c.TransferID }

// TestLedgerTransferForm: how Migrate keeps the declared fields of a transfer, and which values each may have by that.
func TestLedgerTransferForm(t *testing.T) {
	transfer := LedgerTransferDef{Name: "Form", From: "a", To: "b", Required: []string{"needed"}, New: func() Command { return &formPost{} }}
	l := &LedgerDef{Name: "Forms", Pending: "FormsPending", Accounts: []LedgerAccountDef{{Name: "a"}, {Name: "b"}}, Transfers: []LedgerTransferDef{transfer}}
	if _, err := new(Registry).formOf(l, &transfer); err == nil || !strings.Contains(err.Error(), "formPaid") {
		t.Errorf("without the enum: %v", err)
	}
	// an enum may be in more than one part
	reg := &Registry{Events: []*EventDef{{Name: "FormsPending", New: func() any { return &formPending{} }}}, Enums: []*EnumDef{{Name: "formPaid", Values: []string{"wire"}}, {Name: "formPaid", Values: []string{"ach", "wire"}}}}
	text, err := reg.formOf(l, &transfer)
	if err != nil {
		t.Fatal(err)
	}
	form, err := readTransferForm(text)
	if err != nil {
		t.Fatal(err)
	}
	const enum = `enum ["ach","wire"]`
	if want := map[string]string{"needed": "!" + enum, "given": enum, "maybe": "?" + enum, "ways": "[]" + enum, "tried": "[]?" + enum, "note": "?text", "fee": "null"}; !reflect.DeepEqual(form.Fields, want) {
		t.Errorf("the fields are %v", form.Fields)
	}
	for field, values := range map[string]struct{ right, wrong []any }{
		"needed": {[]any{"ach"}, []any{"ACH", "", nil, 5}},
		"given":  {[]any{"wire", nil}, []any{"cash", 5}},
		"maybe":  {[]any{"wire", nil}, []any{"cash", ""}},
		"ways":   {[]any{nil, []any{}, []any{"ach", "wire"}}, []any{[]any{"ach", "cash"}, []any{""}}},
		"tried":  {[]any{nil, []any{nil, "ach"}}, []any{[]any{nil, "cash"}, []any{""}}},
		"note":   {[]any{"cash", "", nil}, []any{5}},
	} {
		for _, value := range values.right {
			if _, err := form.posts(map[string]any{field: value}); err != nil {
				t.Errorf("%s %v: %v", field, value, err)
			}
		}
		for _, value := range values.wrong {
			if content, err := form.posts(map[string]any{field: value}); err == nil {
				t.Errorf("%s %v is taken, as %s", field, value, content[field])
			}
		}
	}
	// a field without a value is null and is never left out, and one of another transfer has none
	content, err := form.posts(map[string]any{"needed": "ach", "fee": 5})
	if raw, _ := json.Marshal(content); err != nil || string(raw) != `{"fee":null,"given":null,"maybe":null,"needed":"ach","note":null,"tried":null,"ways":null}` {
		t.Errorf("the step would have %s, %v", raw, err)
	}
	if _, err := (&Registry{Enums: reg.Enums}).formOf(l, &transfer); err == nil || !strings.Contains(err.Error(), "FormsPending") {
		t.Errorf("without the event: %v", err)
	}
	for _, wrong := range []string{`enum []`, `enum`, `enum ["ach"`, `!text`, `!`, `?null`, `[]null`} {
		bad := *form
		bad.Fields = map[string]string{"given": wrong}
		if _, err := readTransferForm(bad.String()); err == nil {
			t.Errorf("a field of type %q is taken", wrong)
		}
	}
}
