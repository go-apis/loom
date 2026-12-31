package loom

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"unicode"
)

// SQLite stores JSON as a text and parses it when it is asked. It gives up at 1,000 levels of lists and objects, where Go
// reads 10,000, and then the whole statement fails, for every row. PostgreSQL has each text parsed, and fails to make a number of what is none. So
// what reads the envelope of a dead letter in SQL, or another JSON that a service has filled, asks as here, and no
// expression here fails, whatever is stored. (Those of a timer: timerSQL.)
//
// They find a member only under the name as Loom writes it. What is copied into a letter gets those (namedAsWritten).

// member is the text of a member of the JSON object in a column, or NULL if it has none. On SQLite Go reads all of them (loom_member), and
// not only those that SQLite cannot: to ask that first (json_valid) takes longer than to read them here.
func (c *Client) member(column, name string) string {
	if c.pool == nil {
		return `loom_member(` + column + `, '` + name + `')`
	}
	return `(` + column + `->>'` + name + `')`
}

// versionIn is member for a version, or NULL if that is none. One is at most 2147483647 (schema.ParseVersion). Two texts of ten digits
// compare as their numbers do.
func (c *Client) versionIn(column, name string) string {
	said, largest := c.member(column, name), `'2147483647'`
	if c.pool != nil {
		largest += ` COLLATE "C"`
	}
	return `(CASE WHEN rtrim(` + said + `, '0123456789')='' AND (length(` + said + `) BETWEEN 1 AND 9 OR length(` + said + `)=10 AND ` + said + ` <= ` + largest + `)
		THEN nullif(CAST(` + said + ` AS int), 0) END)`
}

// letterKey is the delivery.key of the event in a dead letter, the column envelope, or NULL if it names none. It names one if
// Go reads one (Client.letterDelivery): the service is a text, and the number an integer, or none for 0. What is anything else is not put
// into a key, since that could be the key of another event: "billing" with "west:5" is not the fifth event of "billing:west".
func (c *Client) letterKey() string {
	if c.pool == nil {
		return `loom_letter_key(envelope)`
	}
	return `(SELECT CASE WHEN jsonb_typeof(s)<>'string' THEN NULL
		WHEN coalesce(jsonb_typeof(n), 'null')='null' THEN (s #>> '{}') || ':0'
		WHEN jsonb_typeof(n)='number' AND n BETWEEN '-9223372036854775808'::jsonb AND '9223372036854775807'::jsonb AND strpos(n::text, '.')=0 THEN (s #>> '{}') || ':' || n::text
		END FROM (SELECT envelope->'service' AS s, envelope->'global_seq' AS n OFFSET 0) named)`
}

// letterIs says whether that key is the one in $n. For PostgreSQL a letterKey is much more work than a member, so it makes only that of a letter
// whose service and number look right, as texts.
func (c *Client) letterIs(n int) string {
	key := fmt.Sprintf(`$%d::text`, n)
	if c.pool == nil {
		return c.letterKey() + `=` + key
	}
	service := `rtrim(rtrim(` + key + `, '0123456789'), '-')` // with its colon
	return `(` + c.member(`envelope`, `service`) + ` || ':'=` + service + ` AND coalesce(` + c.member(`envelope`, `global_seq`) + `, '0')=substr(` + key + `, length(` + service + `) + 1)
		AND ` + c.letterKey() + `=` + key + `)`
}

// storedLetterKey is letterKey for SQLite, and for letterDelivery. A letter that is cut off, or says one of the two twice, names none.
func storedLetterKey(raw []byte) any {
	var service any
	number, services, numbers, odd := "0", 0, 0, false
	whole := eachMember(raw, func(name string, value []byte) {
		switch name {
		default: // Go does not mind the case, and would read it for one of the two
			odd = odd || strings.EqualFold(name, "service") || strings.EqualFold(name, "global_seq")
		case "service":
			services++
			if value[0] == '"' {
				service = storedText(value)
			}
		case "global_seq":
			numbers++
			if number = string(value); number == "null" {
				number = "0"
			}
		}
	})
	seq, err := strconv.ParseInt(number, 10, 64)
	if !whole || odd || services > 1 || numbers > 1 || service == nil || err != nil {
		return nil
	}
	return delivery{service: service.(string), seq: seq}.key()
}

// versionSaidIn is versionIn for Go: 0 is none.
func versionSaidIn(text string) int {
	if text == "" || len(text) > 10 || strings.Trim(text, "0123456789") != "" {
		return 0
	}
	v, err := strconv.ParseInt(text, 10, 32)
	if err != nil {
		return 0
	}
	return int(v)
}

// letterRetryKey is the key of the retry that a dead letter of the runner "retry" had if it names a delivery, or NULL. Only the column says so: this release fills it if the
// record said the same (storedRetryDelivery). v0.223.0 has no such column. A retry_key in the envelope of a letter names nothing, also in one of v0.223.0 with nothing
// else: it wrote that if it could not read the record.
func (c *Client) letterRetryKey() string { return c.retryNamed(`retry_key`) }

// retryNamed is the key of a retry in a statement if it names a delivery (retryDelivery), or else NULL. No text may make it fail, since that
// would stop whoever asks for another delivery: so only a number of at most 19 digits is cast.
func (c *Client) retryNamed(key string) string {
	if c.pool == nil {
		return `loom_retry_named(` + key + `)`
	}
	return `(SELECT CASE WHEN named ~ '^` + retryTimerType + `:process:[^/]*/.*:(0|-?[1-9][0-9]{0,18})$' THEN
		CASE WHEN CAST(substring(named from '-?[0-9]+$') AS numeric) BETWEEN -9223372036854775808 AND 9223372036854775807 THEN named END
		END FROM (SELECT ` + key + ` AS named OFFSET 0) retry)`
}

// storedRetryNamed is retryNamed for SQLite.
func storedRetryNamed(key []byte) any {
	if retryDelivery(string(key)) == nil {
		return nil
	}
	return string(key)
}

// letterEventSQL is the letterEvent of a dead letter, as letterEvent.scan reads it.
func (c *Client) letterEventSQL() string {
	var columns []string
	for _, name := range []string{"type", "namespace", "aggregate_type", "aggregate_id", "version", "at", "unkept", "unkept_event"} {
		columns = append(columns, `coalesce(`+c.member(`envelope`, name)+`, '')`)
	}
	return strings.Join(columns, `, `)
}

func (m *letterEvent) scan(row ScanRow, before ...any) error {
	var version string
	err := row.Scan(append(before, &m.Type, &m.Namespace, &m.AggregateType, &m.AggregateID, &version, &m.At, &m.Unkept, &m.Is)...)
	m.Version, _ = strconv.Atoi(version) // what is no number is an error for decodeHead, and such a letter names no delivery there
	return err
}

// storedMember is member for SQLite. As on PostgreSQL and in Go the last one of a name counts.
func storedMember(raw []byte, name string) (text any) {
	eachMember(raw, func(is string, value []byte) {
		if is != name {
			return
		}
		switch value[0] {
		case 'n':
			text = nil
		case '"':
			text = storedText(value)
		default:
			text = string(value)
		}
	})
	return text
}

func storedText(quoted []byte) (text string) {
	_ = json.Unmarshal(quoted, &text)
	return text
}

// eachMember calls do with each member of a JSON object as it is written. It reads any number of levels, and a text that is
// cut off as far as it goes. It does not check what it passes over: the store has what was valid as it was written.
//
// It answers whether it came to the end of the object. If not, a member that it did not find may have been there.
func eachMember(raw []byte, do func(name string, value []byte)) (whole bool) {
	next := func() byte { // the next that is no space
		if raw = bytes.TrimLeft(raw, " \t\r\n"); len(raw) == 0 {
			return 0
		}
		return raw[0]
	}
	take := func() (value []byte) {
		n := valueEnd(raw)
		value, raw = raw[:n], raw[n:]
		return value
	}
	if next() != '{' {
		return false
	}
	for raw = raw[1:]; next() == '"'; raw = raw[1:] {
		quoted := take()
		if len(quoted) == 0 || next() != ':' {
			return false
		}
		name := string(quoted[1 : len(quoted)-1])
		if strings.Contains(name, `\`) && json.Unmarshal(quoted, &name) != nil {
			return false
		}
		raw = raw[1:]
		next()
		value := take()
		if len(value) == 0 {
			return false
		}
		if do(name, value); next() != ',' {
			break
		}
	}
	if next() != '}' {
		return false
	}
	raw = raw[1:]
	return next() == 0 && len(raw) == 0
}

// memberNames are the names of the members of a JSON object, each as foldedName. once says that the object has an end, and no member comes twice.
// Whether a member that Loom reads is there is for Go's decoder to say (storedRetryDelivery).
func memberNames(raw []byte) (names map[string]bool, once bool) {
	names, once = map[string]bool{}, true
	whole := eachMember(raw, func(name string, _ []byte) {
		name = foldedName(name)
		once = once && !names[name]
		names[name] = true
	})
	return names, whole && once
}

// foldedName is the same for two names if encoding/json takes them for one: its foldName does this too, and so strings.EqualFold is as good for two names.
func foldedName(name string) string {
	return strings.Map(func(r rune) rune {
		for {
			next := unicode.SimpleFold(r)
			if next <= r {
				return next
			}
			r = next
		}
	}, name)
}

// envelopeNames are the names that Loom writes in an envelope and reads again, by their foldedName.
var envelopeNames = func() map[string]string {
	names := map[string]string{foldedName("delivery_version"): "delivery_version"} // markDelivery
	for _, of := range []reflect.Type{reflect.TypeFor[parkedEvent](), reflect.TypeFor[envelopeSeal]()} {
		for _, f := range reflect.VisibleFields(of) {
			if name, _, _ := strings.Cut(f.Tag.Get("json"), ","); name != "" {
				names[foldedName(name)] = name
			}
		}
	}
	return names
}()

// namedAsWritten is an envelope with each member that Go takes for one of Loom's under the name as Loom writes it. Whoever copies a stored one into a letter
// asks for that, since a statement that reads the letter does not take another spelling. If a member comes twice, which decodeRetry refuses, it stays as it is.
func namedAsWritten(event []byte) []byte {
	if _, once := memberNames(event); !once {
		return event
	}
	members, differs := map[string]json.RawMessage{}, false
	eachMember(event, func(name string, value []byte) {
		if written, ok := envelopeNames[foldedName(name)]; ok && written != name {
			name, differs = written, true
		}
		members[name] = value
	})
	if !differs {
		return event
	}
	named, err := json.Marshal(members)
	if err != nil {
		return event
	}
	return named
}

// valueEnd is the length of the JSON value that raw begins with, or 0 if it does not end.
func valueEnd(raw []byte) int {
	depth := 0
	for i := 0; i < len(raw); i++ {
		switch b := raw[i]; {
		case b == '"':
			n := textEnd(raw[i:])
			if n == 0 {
				return 0
			}
			i += n - 1
		case b == '[' || b == '{':
			depth++
			continue
		case b == ']' || b == '}':
			if depth == 0 {
				return i // a number or a word ends before it
			}
			depth--
		case depth == 0 && (b == ',' || b == ' ' || b == '\t' || b == '\r' || b == '\n'):
			return i
		default:
			continue
		}
		if depth == 0 {
			return i + 1
		}
	}
	return 0
}

// textEnd is valueEnd for a text in quotes. Most of what is long in a letter is one, so it leaves the search to the library.
func textEnd(raw []byte) int { return textEndBy(raw, bytes.IndexByte) }

// textEndBy looks at each byte once for a quote and once for an escape: the quote that it has found stands until an escape goes past it.
func textEndBy(raw []byte, find func(raw []byte, b byte) int) int {
	for i, quote := 1, 0; ; {
		if quote < i {
			next := find(raw[i:], '"')
			if next < 0 {
				return 0
			}
			quote = i + next
		}
		escape := find(raw[i:quote], '\\')
		if escape < 0 {
			return quote + 1
		}
		i += escape + 2
	}
}

// stored has a JSON read from the store as it is. For a json.RawMessage pgx asks Go whether it is valid, and fails if it has too many levels.
func stored(raw *json.RawMessage) *[]byte { return (*[]byte)(raw) }
