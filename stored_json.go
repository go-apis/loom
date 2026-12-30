package loom

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// SQLite stores JSON as a text and parses it when it is asked. It gives up at 1,000 levels of lists and objects, where Go
// reads 10,000, and then the whole statement fails, for every row. PostgreSQL has each text parsed, and fails to make a number of what is none. So
// what reads the envelope of a dead letter in SQL, or another JSON that a service has filled, asks as here, and no
// expression here fails, whatever is stored. (Those of a timer: timerSQL.)

// member is the text of a member of the JSON object in a column, or NULL if it has none. On SQLite Go reads all of them (loom_member), and
// not only those that SQLite cannot: to ask that first (json_valid) takes longer than to read them here.
func (c *Client) member(column, name string) string {
	if c.pool == nil {
		return `loom_member(` + column + `, '` + name + `')`
	}
	return `(` + column + `->>'` + name + `')`
}

// versionIn is member for a version, or NULL if that is none.
func (c *Client) versionIn(column, name string) string {
	said := c.member(column, name)
	return `(CASE WHEN length(` + said + `) BETWEEN 1 AND 9 AND rtrim(` + said + `, '0123456789')='' THEN nullif(CAST(` + said + ` AS int), 0) END)`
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

// storedLetterKey is letterKey for SQLite.
func storedLetterKey(raw []byte) any {
	var service any
	number := "0"
	eachMember(raw, func(name string, value []byte) {
		switch name {
		case "service":
			service = nil
			if value[0] == '"' {
				service = storedText(value)
			}
		case "global_seq":
			if number = string(value); number == "null" {
				number = "0"
			}
		}
	})
	seq, err := strconv.ParseInt(number, 10, 64)
	if service == nil || err != nil {
		return nil
	}
	return delivery{service: service.(string), seq: seq}.key()
}

// letterRetryKey is the key of the retry that a dead letter of the runner "retry" had, or NULL. v0.223.0 has no column for it, and wrote it
// into the letter if there was no event to park.
func (c *Client) letterRetryKey() string {
	return `coalesce(retry_key, ` + c.member(`envelope`, `retry_key`) + `)`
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
func eachMember(raw []byte, do func(name string, value []byte)) {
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
		return
	}
	for raw = raw[1:]; next() == '"'; raw = raw[1:] {
		quoted := take()
		if len(quoted) == 0 || next() != ':' {
			return
		}
		name := string(quoted[1 : len(quoted)-1])
		if strings.Contains(name, `\`) {
			_ = json.Unmarshal(quoted, &name)
		}
		raw = raw[1:]
		next()
		value := take()
		if len(value) == 0 {
			return
		}
		if do(name, value); next() != ',' {
			return
		}
	}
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
func textEnd(raw []byte) int {
	for i := 1; ; {
		end := bytes.IndexByte(raw[i:], '"')
		if end < 0 {
			return 0
		}
		escape := bytes.IndexByte(raw[i:i+end], '\\')
		if escape < 0 {
			return i + end + 1
		}
		if i += escape + 2; i > len(raw) {
			return 0
		}
	}
}

// stored has a JSON read from the store as it is. For a json.RawMessage pgx asks Go whether it is valid, and fails if it has too many levels.
func stored(raw *json.RawMessage) *[]byte { return (*[]byte)(raw) }

// readHead is json.Unmarshal for the members of an envelope that say which event it has. An event whose data has as many levels as Go
// reads is one deeper in its envelope, and is stored so. That can be redriven by nobody, and names its delivery all the same.
func readHead(raw []byte, head any) error {
	err := json.Unmarshal(raw, head)
	if unreadable := (*json.SyntaxError)(nil); !errors.As(err, &unreadable) {
		return err
	}
	shallow := map[string]json.RawMessage{}
	eachMember(raw, func(name string, value []byte) {
		if value[0] != '{' && value[0] != '[' {
			shallow[name] = value
		}
	})
	if len(shallow) == 0 {
		return err
	}
	if raw, err = json.Marshal(shallow); err != nil {
		return err
	}
	return json.Unmarshal(raw, head)
}
