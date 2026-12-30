package loom

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// storeOfV0223 is a store that v0.223.0 left, with the data of another service.
func storeOfV0223(t *testing.T, store e2e.ResourceStore) e2e.ResourceStore {
	t.Helper()
	store = store.Own(t)
	unpacked := func(name string) []byte {
		f, err := os.Open("internal/e2e/replayfixture/testdata/" + name)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		z, err := gzip.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(z)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if !store.Postgres() {
		if err := os.WriteFile(store.SQLitePath, unpacked("release.v0.223.0.sqlite.gz"), 0o600); err != nil {
			t.Fatal(err)
		}
		return store
	}
	conn, err := store.DB.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Conn().PgConn().Exec(t.Context(), string(unpacked("release.v0.223.0.postgres.sql.gz"))).ReadAll(); err != nil {
		t.Fatal(err)
	}
	return store
}

func levels(n int) string { return strings.Repeat("[", n) + strings.Repeat("]", n) }

// tooManyDigits are more than a numeric of PostgreSQL can have (131,072).
var tooManyDigits = strings.Repeat("7", 131100)

// letterShape is what the envelope of a dead letter can hold.
type letterShape struct {
	name     string
	envelope func(evt letterOf) string
	// names: the letter says which event it has. bus: only that of one from the bus can look so.
	names, bus bool
	// vague: the letter does not say all that tells its event from another one with the number. So its dismissal keeps the bus from neither, as in v0.223.0,
	// which has none (ADR 0022, known limits).
	vague bool
	// lost: Go cannot read the event back, so no redrive runs it
	lost bool
	// made: v0.223.0 parks such a letter itself. Of the others only that they stop nothing is promised.
	made bool
	// from is what the bus brings, if that is odd itself
	from func(evt letterOf) letterOf
	// retry: the runner is that of a retry
	retry bool
	// sqlite: PostgreSQL refuses to store it
	sqlite bool
	// version is the one that a letter of this release names, if no build here has it
	version int
	// error is that of the letter, if it matters
	error string
}

type letterOf struct {
	service, typ string
	seq          int64
	id           uuid.UUID
	at           time.Time
}

// parks is the envelope that v0.223.0 writes.
func (o letterOf) parks(data string) string {
	at, _ := json.Marshal(o.at)
	return fmt.Sprintf(`{"global_seq":%d,"service":%q,"namespace":"ns","aggregate_type":"Order","aggregate_id":%q,"version":1,"type":%q,"schema_version":1,"at":%s,"meta":{},"data":%s}`,
		o.seq, o.service, o.id, o.typ, at, data)
}

// letterShapes are the letters of a process. What v0.223.0 makes, and what it does with each, is in
// docs/measurements/release-candidate/results/letter-shapes-v0.223.0.txt.
func letterShapes() (shapes []letterShape) {
	onlyKey := func(o letterOf) string {
		return fmt.Sprintf(`{"retry_key":"loom:retry:process:notify/%s:%d"}`, o.service, o.seq)
	}
	for name, data := range map[string]string{
		"998 levels": `{"p":` + levels(996) + `}`, "999 levels": `{"p":` + levels(997) + `}`, "1000 levels": `{"p":` + levels(998) + `}`, "1001 levels": `{"p":` + levels(999) + `}`,
		"5000 levels": `{"p":` + levels(4998) + `}`, "10000 levels": `{"p":` + levels(9998) + `}`,
		"large": `{"p":"` + strings.Repeat("x", 1<<14) + `"}`, "large and deep": `{"p":[` + levels(1100) + `,"` + strings.Repeat("x", 1<<14) + `"]}`,
		"no data": `{}`, "data null": `null`, "a member twice": `{"p":1,"p":2}`, "a member that reads like the head": `{"service":"x","global_seq":-1,"p":` + levels(1100) + `}`,
	} {
		shapes = append(shapes, letterShape{name: name, envelope: func(o letterOf) string { return o.parks(data) }, names: true, made: true})
	}
	// Go reads the data by itself, and not one level deeper in the envelope.
	shapes = append(shapes, letterShape{name: "10001 levels", envelope: func(o letterOf) string { return o.parks(`{"p":` + levels(9999) + `}`) }, names: true, made: true, lost: true},
		letterShape{name: "undecoded", envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"global_seq":%d,"service":%q,"namespace":"","aggregate_type":"","aggregate_id":"00000000-0000-0000-0000-000000000000","version":0,"type":%q,"schema_version":0,"at":"0001-01-01T00:00:00Z","meta":{},"data":null}`, o.seq, o.service, o.typ)
		}, names: true, made: true, bus: true, vague: true},
		// v0.223.0 wrote the key alone if it could not read the record, or its event. Nothing is left then that says the same as the key, so it names nothing (storedRetryDelivery).
		letterShape{name: "only the key of a retry", envelope: onlyKey, made: true, lost: true, retry: true, error: "unexpected end of JSON input"},
		letterShape{name: "only the key of a retry that is too deep", envelope: onlyKey, made: true, lost: true, retry: true, error: "unreadable retry record: json: exceeded max depth"},
		// An event that looks like that, of a record with another key: {"process":"gone","event":{"retry_key":"..."}}
		letterShape{name: "an event that is only the key of another, of no process", envelope: onlyKey, made: true, lost: true, retry: true, error: "retry for unknown process gone"},
		letterShape{name: "an event that is only the key of another", envelope: onlyKey, made: true, lost: true, retry: true, error: `loom: unknown event type ""`},
		// v0.223.0 takes a timer for a retry by its command type, whatever its key is. Only a key that Loom gives a retry names a delivery.
		letterShape{name: "only a key that is no retry's", envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"retry_key":"process:notify/%s:%d"}`, o.service, o.seq)
		}, made: true, lost: true, retry: true, error: "unexpected end of JSON input"},
		letterShape{name: "only a key that is no retry's, of a record too deep", envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"retry_key":"process:notify/%s:%d"}`, o.service, o.seq)
		}, made: true, lost: true, retry: true, error: "unreadable retry record: json: exceeded max depth"},
		letterShape{name: "only a key that is almost a retry's", envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"retry_key":"loom:retry:process:notify/%s:0%d"}`, o.service, o.seq)
		}, made: true, lost: true, retry: true, error: "unexpected end of JSON input"},
		letterShape{name: "only a key whose number no type of PostgreSQL holds", envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"retry_key":"loom:retry:process:notify/%s:%d%s"}`, o.service, o.seq, tooManyDigits)
		}, made: true, lost: true, retry: true, error: "unexpected end of JSON input"},
		// A record that v0.223.0 could not read is parked as it was, and so is an event that it could not open. Whatever that has for a retry_key is not Loom's.
		letterShape{name: "a broken record with the key of another", envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"process":false,"retry_key":"loom:retry:process:notify/%s:%d"}`, o.service, o.seq)
		}, made: true, lost: true, retry: true},
		letterShape{name: "a broken record with the key of another, deep", envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"retry_key":"loom:retry:process:notify/%s:%d","process":%s}`, o.service, o.seq, levels(1100))
		}, made: true, lost: true, retry: true},
		letterShape{name: "a broken event with the key of another", envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"type":%q,"retry_key":"loom:retry:process:notify/%s:%d"}`, o.typ, o.service, o.seq)
		}, made: true, lost: true, retry: true},
		letterShape{name: "only a type", envelope: func(o letterOf) string { return fmt.Sprintf(`{"type":%q}`, o.typ) }, made: true, lost: true})
	for _, version := range []int{999999999, 1000000000, math.MaxInt32} {
		shapes = append(shapes, letterShape{name: fmt.Sprintf("version %d", version), envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"delivery_version":%d,%s`, version, o.parks(`{}`)[1:])
		}, names: true, made: true, version: version})
	}
	for _, version := range []string{"2147483648", "99999999999999999999", "0", `"x"`} { // none, and so 1
		shapes = append(shapes, letterShape{name: "version is " + version, envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"delivery_version":%s,%s`, version, o.parks(`{}`)[1:])
		}, names: true, made: true})
	}
	for name, from := range map[string]func(letterOf) letterOf{
		"no publisher":      func(o letterOf) letterOf { o.service = ""; return o },
		"odd publisher":     func(o letterOf) letterOf { o.service = `a/"b":7`; return o },
		"the number zero":   func(o letterOf) letterOf { o.service, o.seq = fmt.Sprintf("without numbers %d", o.seq), 0; return o },
		"no instance":       func(o letterOf) letterOf { o.id, o.at = uuid.Nil, time.Time{}; return o },
		"a negative number": func(o letterOf) letterOf { o.seq = -o.seq; return o },
		"a large number":    func(o letterOf) letterOf { o.seq = math.MaxInt64 - o.seq; return o },
	} {
		shapes = append(shapes, letterShape{name: name, envelope: func(o letterOf) string { return o.parks(`{"p":` + levels(1100) + `}`) }, names: true, made: true, bus: true, from: from, vague: name == "no instance"})
	}
	shapes = append(shapes, letterShape{name: "zero byte", envelope: func(o letterOf) string { return o.parks(`{"p":"\u0000"}`) }, names: true, made: true, sqlite: true},
		letterShape{name: "empty text", envelope: func(letterOf) string { return `` }, sqlite: true})
	for name, text := range map[string]string{"list": `[1]`, "text": `"a"`, "number": `5`, "null": `null`, "true": `true`, "empty object": `{}`, "deep list": levels(1100)} {
		shapes = append(shapes, letterShape{name: name, envelope: func(letterOf) string { return text }})
	}
	for name, head := range map[string]string{
		"no number": `"service":"shop"`, "number null": `"service":"shop","global_seq":null`, "number is a text": `"service":"shop","global_seq":"%d"`, "number is a word": `"service":"shop","global_seq":"abc"`,
		"number is empty": `"service":"shop","global_seq":""`, "number is a fraction": `"service":"shop","global_seq":1.5`, "number is a list": `"service":"shop","global_seq":[1]`, "number is an object": `"service":"shop","global_seq":{"a":1}`,
		"number is negative": `"service":"shop","global_seq":-7`, "number is too large": `"service":"shop","global_seq":92233720368547758080`, "number is huge": `"service":"shop","global_seq":1e300`,
		"number twice": `"service":"shop","global_seq":1,"global_seq":2`, "no service": `"global_seq":%d`, "service null": `"service":null,"global_seq":%d`, "service is empty": `"service":"","global_seq":%d`,
		"like another's: a name in the number": `"service":"billing","global_seq":"west:5"`, "like another's: a number for a name": `"service":5,"global_seq":5`, "like another's: a list for a name": `"service":["a"],"global_seq":5`,
		"like another's: a text for the number": `"service":"billing","global_seq":"5"`, "service is a number": `"service":5,"global_seq":%d`, "service is a list": `"service":["shop"],"global_seq":%d`, "type is a list": `"service":"shop","global_seq":-8,"type":[1]`,
		"version is a word": `"service":"shop","global_seq":-9,"delivery_version":"x"`, "version is too large": `"service":"shop","global_seq":-10,"delivery_version":99999999999`,
		"version is one too large": `"service":"shop","global_seq":-11,"delivery_version":2147483648`,
	} {
		for in, more := range map[string]string{"": ``, ", deep": `,"p":` + levels(1100)} {
			shapes = append(shapes, letterShape{name: name + in, envelope: func(o letterOf) string {
				return `{` + strings.Replace(head, "%d", fmt.Sprint(o.seq), 1) + more + `}`
			}})
		}
	}
	return shapes
}

// TestAnUnreadableLetterStopsNothing: SQLite gives up at 1,000 levels of a text that Go reads, and PostgreSQL refuses to make a number of what is
// none. Whatever a store of v0.223.0 has for dead letters, it can be migrated, and its processes handle all other events. An event whose letter names it does not run
// at a second version, and the letter can be redriven and dismissed.
func TestAnUnreadableLetterStopsNothing(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, versions := range []bool{false, true} {
			t.Run(fmt.Sprintf("versions %v", versions), func(t *testing.T) {
				t.Parallel()
				r := &deliveryRig{t: t, store: storeOfV0223(t, store), clock: faultschedule.NewClock(deliveryNow()), Client: &Client{}}
				p, begun := r.process(r.reaction(0, "Paid", "Billed")), 0
				if versions {
					p, begun = r.one2two(), 1
				}
				r.deployBoth(p)
				park := func(runner, envelope, cause string) (id int64) {
					t.Helper()
					if cause == "" {
						cause = "the bank is closed"
					}
					r.ok(r.db.QueryRow(t.Context(), `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('shop',$1,$2,$3,3) RETURNING id`,
						runner, []byte(envelope), cause).Scan(&id))
					return id
				}
				log := func() letterOf { // an event that v0.223.0 came to and did not pass
					evt := letterOf{service: "shop", typ: "Paid", id: uuid.New(), at: deliveryNow()}
					r.ok(r.db.QueryRow(t.Context(), `INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, at, data) VALUES ('shop','ns','Order',$1,1,'Paid',$2,$3) RETURNING global_seq`,
						evt.id, evt.at, []byte(`{"p":`+levels(1100)+`}`)).Scan(&evt.seq))
					return evt
				}

				type parked struct {
					letterShape
					letterOf
					id int64
				}
				var letters []parked
				unnamed := 0 // events of the log that no letter names
				for i, shape := range letterShapes() {
					if shape.sqlite && store.Postgres() {
						continue
					}
					if !shape.made {
						evt := log()
						envelope := shape.envelope(evt)
						unnamed++
						// In turn, since each is read many times. Those of a retry hold what its record had, whatever that was.
						for _, runner := range []string{"process:notify", "retry", []string{"timer", "projection:totals", "process:gone", "process:notify (replay)"}[i%4]} {
							park(runner, envelope, "")
						}
						continue
					}
					runner := "process:notify"
					if shape.retry {
						runner = "retry"
					}
					for n := range int64(2) { // one to redrive and one to dismiss
						evt := letterOf{service: "billing", typ: "Billed", seq: 1000 + 2*int64(i) + n, id: uuid.New(), at: deliveryNow()}
						if shape.from != nil {
							evt = shape.from(evt)
						}
						letters = append(letters, parked{shape, evt, park(runner, shape.envelope(evt), shape.error)})
						if !shape.bus {
							evt = log()
							letters = append(letters, parked{shape, evt, park(runner, shape.envelope(evt), shape.error)})
						}
						if !shape.bus && !shape.names {
							unnamed++
						}
					}
				}
				ordinary := log()

				for range 2 {
					r.ok(r.Migrate(t.Context()))
				}
				r.deployBoth(p)
				if _, err := r.WorkflowVersions(t.Context()); err != nil {
					t.Errorf("the open work at each version: %v", err)
				}
				r.leads()
				for range 20 {
					if n, err := r.take(t.Context()); err != nil {
						t.Fatal(err)
					} else if n == 0 {
						break
					}
				}
				r.passed(ordinary.seq)
				ran := map[string]int{}
				r.mu.Lock()
				for _, run := range r.runs {
					ran[run]++
				}
				r.runs = nil
				r.mu.Unlock()
				all := r.count(`loom_events`)
				if !versions && ran["Paid@0"] != all { // as in v0.223.0, which came to them again after a crash
					t.Errorf("%v ran, want each of the %d events once", ran, all)
				}
				if made := len(letters); versions && (ran["Paid@1"] != 0 || ran["Paid@2"] != unnamed+1) || made == 0 {
					t.Errorf("%v ran of %d events, want none at version 1, and at 2 the %d that no letter names", ran, all, unnamed+1)
				}
				for _, service := range []string{"billing", "billing:west", "5", `["a"]`} { // which no letter names, though some look like it
					r.ok(r.deliverFrom(service, 5, "Billed"))
					r.ran(fmt.Sprintf("Billed@%d", 2*begun))
				}
				r.ok(r.sweepDeliveriesNow(t.Context())) // keeps what a letter names

				if listed, err := r.DeadLetters(t.Context(), 1000); err != nil || len(listed) != r.count(`loom_dead_letters`) {
					t.Errorf("%d letters are listed of %d: %v", len(listed), r.count(`loom_dead_letters`), err)
				}
				rows := func() map[string]int { // the version of each delivery that has one
					found, err := r.db.Query(t.Context(), `SELECT event_key, version FROM loom_delivery_versions WHERE service='shop'`)
					r.ok(err)
					has := map[string]int{}
					_, err = collectRows(found, func(row ScanRow) (none struct{}, err error) {
						var key string
						var version int
						err = row.Scan(&key, &version)
						has[key] = version
						return none, err
					})
					r.ok(err)
					return has
				}
				present := func(id int64) bool { return r.count(`loom_dead_letters`, fmt.Sprintf("AND id=%d", id)) > 0 }
				ctx := WithMeta(t.Context(), Metadata{Actor: "ada"})
				seen, open := map[string]bool{}, rows()
				for _, l := range letters {
					foreign := l.service != "shop"
					again := []string{fmt.Sprintf("%s@%d", l.typ, begun)}
					if !versions && !foreign || l.lost || l.version > 0 {
						again = nil // it ran to its end above, or it cannot be read
					}
					key := fmt.Sprintf("%s:%d", l.service, l.seq)
					if l.names && !foreign && open[key] == 0 && (versions || l.version == 0) {
						t.Errorf("%s: its letter names the delivery, and the row is gone", l.name)
					}
					if l.version > 0 && !foreign && versions && open[key] != l.version {
						t.Errorf("%s: the delivery is at version %d", l.name, open[key])
					}
					held := l.version > 0 && (versions || foreign) // no build here has a reaction of that version
					if of := l.name + l.service; !seen[of] {
						seen[of] = true
						var err error
						if l.names && !l.retry { // as whoever resolves a call of the reaction (ResolveEffectRedrive)
							var id int64
							if id, err = r.redriveEffectLetter(t.Context(), "process:notify/"+key, "charge"); id != l.id {
								t.Errorf("%s of %s: letter %d was redriven, want %d: %v", l.name, l.service, id, l.id, err)
							}
						} else {
							err = r.RedriveDeadLetter(t.Context(), l.id)
						}
						// One that was settled above is over, whatever its letter can still be read as.
						if stays := l.retry || held || l.lost && (versions || foreign || !l.names); stays != (err != nil) || present(l.id) != stays {
							t.Errorf("%s of %s: the redrive answered %v, and the letter is there: %v", l.name, l.service, err, present(l.id))
						}
						r.ran(again...)
					}
					dismissed := present(l.id)
					if dismissed {
						if out, err := r.DismissDeadLetter(ctx, l.id, "charged by hand"); err != nil || out.Handled != (l.names && foreign) {
							t.Errorf("%s of %s: %+v, %v", l.name, l.service, out, err)
						}
						r.ran()
					}
					if foreign { // the bus brings it again: it is over if the letter was its own, and was redriven or says so
						r.ok(r.bus.handler(t.Context(), &Envelope{Service: l.service, Namespace: "ns", AggregateType: "Order", AggregateID: l.letterOf.id.String(), Version: 1,
							GlobalSeq: l.seq, Type: l.typ, SchemaVersion: 1, At: l.at.Format(time.RFC3339Nano), Data: json.RawMessage(`{}`)}))
						if l.names && !(dismissed && l.vague) {
							r.ran()
						} else {
							r.ran(fmt.Sprintf("%s@%d", l.typ, 2*begun))
						}
					}
				}
				if left := rows(); len(left) != 0 {
					t.Errorf("the deliveries %v have a row, and all are over", left)
				}
			})
		}
	})
}

// Go reads a letter for SQLite (storedMember), and names the same delivery with it as when it is redriven.
func TestStoredMembersAreThoseThatGoReads(t *testing.T) {
	evt := letterOf{service: "shop", typ: "Paid", seq: 7, id: uuid.New(), at: deliveryNow()}
	texts := map[string]string{
		"spaces":                  " {\n\t\"service\" : \"shop\" ,\r\n \"global_seq\" : 7 , \"p\" : [ 1 , { \"a\" : \"]\" } ] , \"type\" : \"Paid\" } ",
		"quotes and backslashes":  `{"p":"a\\\"}]","q\"":{"\\":"\\"},"service":"a\"\\,b","global_seq":7}`,
		"a name that is escaped":  `{"\u0073ervice":"shop","global_seq":7}`,
		"letters beyond ASCII":    `{"p":"é\u00e9😀","service":"schön\u00e9","global_seq":7}`,
		"nested members like it":  `{"p":{"service":"x","global_seq":1},"service":"shop","global_seq":7}`,
		"words, and none of them": `{"p":true,"q":null,"r":false,"s":-1.5e3,"t":{},"u":[],"service":"shop","global_seq":7}`,
	}
	for _, shape := range letterShapes() {
		texts[shape.name] = shape.envelope(evt)
	}
	for name, text := range texts {
		t.Run(name, func(t *testing.T) {
			members := map[string]string{}
			eachMember([]byte(text), func(name string, value []byte) { members[name] = string(value) })
			var want map[string]json.RawMessage
			if json.Unmarshal([]byte(text), &want) != nil {
				want = nil // no object, or too deep
			}
			for name, value := range want {
				if members[name] != string(value) {
					t.Errorf("%s is %.80q, want %.80q", name, members[name], value)
				}
			}
			if want != nil && len(members) != len(want) {
				t.Errorf("%d members, want %d", len(members), len(want))
			}
			key, of := storedLetterKey([]byte(text)), (&Client{}).letterDelivery("process:notify", "", []byte(text))
			if of == nil && key != nil || of != nil && key != of.key() {
				t.Errorf("the statement finds %v, and a redrive %+v", key, of)
			}
		})
	}
	// A text that is cut off anywhere is read as far as it goes.
	whole := evt.parks(`{"p":[1,"a\"b\\"]}`)
	for n := range len(whole) {
		if got := storedMember([]byte(whole[:n]), "service"); got != nil && got != "shop" {
			t.Fatalf("%q has the service %v", whole[:n], got)
		}
	}
}

// Each letter of Unicode counts as one of ASCII in a member's name if encoding/json takes it for that, and no other does: "\u017f" is an s, and "\u0131" is no i.
func TestAMemberHasTheNameThatGoReads(t *testing.T) {
	const letters = "abcdefghijklmnopqrstuvwxyz"
	var fields []reflect.StructField
	for _, l := range letters {
		fields = append(fields, reflect.StructField{Name: strings.ToUpper(string(l)), Type: reflect.TypeFor[bool](), Tag: reflect.StructTag(fmt.Sprintf(`json:"%c"`, l))})
	}
	read, none := reflect.New(reflect.StructOf(fields)), reflect.Zero(reflect.StructOf(fields))
	taken := 0
	for r := range unicode.MaxRune + 1 {
		if !unicode.IsLetter(r) {
			continue
		}
		name, err := json.Marshal(string(r))
		if err != nil {
			t.Fatal(err)
		}
		read.Elem().Set(none)
		if err := json.Unmarshal(fmt.Appendf(nil, `{%s:true}`, name), read.Interface()); err != nil {
			t.Fatal(err)
		}
		folded := foldedName(string(r))
		for i, l := range letters {
			takes := read.Elem().Field(i).Bool()
			if takes {
				taken++
			}
			if same := folded == foldedName(string(l)); same != takes {
				t.Errorf("%U is taken for %c: %v, and by encoding/json: %v", r, l, same, takes)
			}
			if same := strings.EqualFold(string(r), string(l)); same != takes { // storedLetterKey
				t.Errorf("%U is equal to %c: %v, and for encoding/json: %v", r, l, same, takes)
			}
		}
	}
	if taken != 54 { // two cases of each, the long s and the sign of Kelvin
		t.Errorf("encoding/json takes %d letters for one of ASCII, want 54", taken)
	}
	for text, want := range map[string]bool{
		`{"service":1,"serv\u0131ce":2}`: true, `{"service":1,"serv\u0130ce":2}`: true, `{"process":1,"proce\u017fs":2}`: false, `{"service":1,"SERVICE":2}`: false, `{"\u0131":1,"\u0131":2}`: false,
		"{\"\xfe\":1,\"\xff\":2}": false, // Go reads the same of both
	} {
		if _, once := memberNames([]byte(text)); once != want {
			t.Errorf("no member of %s comes twice: %v, want %v", text, once, want)
		}
	}
}

// What names its instance in a JSON that SQLite cannot read is found by that instance, and keeps nobody from asking for another.
func TestAnUnreadableEventIsFoundByItsInstance(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c := openTimerTest(t, timerConfig(store.Another(t)), faultschedule.NewClock(timerTestStart))
		deep, other := uuid.New(), uuid.New()
		for _, id := range []uuid.UUID{deep, other} {
			evt := letterOf{service: "Lease", typ: "LeaseNoted", seq: 1, id: id, at: timerTestStart}
			data := `{"p":` + levels(1100) + `}`
			if id == other {
				data = `{}`
			}
			if err := c.Dispatch(t.Context(), &timerNote{CommandBase: CommandBase{Namespace: "ns", AggregateID: id}}); err != nil {
				t.Fatal(err)
			}
			execResource(t, c, `INSERT INTO loom_outbox (service, ordering_key, envelope, published_at) VALUES ('Lease','a',$1,now())`, []byte(evt.parks(data)))
			execResource(t, c, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look) VALUES ('Lease','Lease','ns',$1,$2) ON CONFLICT DO NOTHING`, id, timerTestStart)
			execResource(t, c, `INSERT INTO loom_batches (service, namespace, id, status, total) VALUES ('Lease','ns',$1,'running',1)`, id)
			execResource(t, c, `INSERT INTO loom_batch_items (service, batch_id, seq, command_type, command) VALUES ('Lease',$1,0,'NoteTimer',$2)`, id,
				[]byte(fmt.Sprintf(`{"aggregate_id":%q,"namespace":"ns","data":%s}`, id, data)))
		}
		for _, id := range []uuid.UUID{deep, other} {
			s, ok, err := c.readWorkflow(t.Context(), c.db, loopInstance{"Lease", "ns", id})
			if err != nil || !ok || len(s.Open.Commands) != 1 {
				t.Errorf("open are %+v, %v, %v", s.Open.Commands, ok, err)
			}
			if gone, err := c.DeleteStream(t.Context(), "ns", id); err != nil || gone.Outbox == 0 {
				t.Errorf("deleted %+v, %v", gone, err)
			}
		}
	})
}

// PostgreSQL has a limit for what an index holds, and so for the name of a publisher (ADR 0022). Such a letter stops nothing either.
func TestALetterOfAPublisherWithALongName(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, begun := range []int{0, 1} {
			t.Run(fmt.Sprintf("version %d", begun), func(t *testing.T) {
				r := newDeliveryRig(t, store)
				p := r.process(r.reaction(0, "Paid", "Billed"))
				if begun > 0 {
					p = r.one2two()
				}
				r.deployBoth(p)
				long := strings.Builder{} // that does not compress
				for long.Len() < 6000 {
					long.WriteString(uuid.NewString())
				}
				evt := letterOf{service: long.String(), typ: "Billed", seq: 1, id: uuid.New(), at: deliveryNow()}
				var id int64
				r.ok(r.db.QueryRow(t.Context(), `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('shop','process:notify',$1,'x',3) RETURNING id`, []byte(evt.parks(`{}`))).Scan(&id))
				r.ok(r.Migrate(t.Context()))
				if _, err := r.WorkflowVersions(t.Context()); err != nil {
					t.Error(err)
				}
				seq := r.pay()
				r.step(fmt.Sprintf("Paid@%d", 2*begun))
				r.passed(seq)
				r.ok(r.deliver(5, "Billed"))
				r.ran(fmt.Sprintf("Billed@%d", 2*begun))
				r.ok(r.sweepDeliveriesNow(t.Context()))

				redriven := r.RedriveDeadLetter(t.Context(), id)
				if !store.Postgres() {
					r.ok(redriven)
					r.ran(fmt.Sprintf("Billed@%d", begun))
					r.letters(0)
					return
				}
				_, dismissed := r.DismissDeadLetter(WithMeta(t.Context(), Metadata{Actor: "ada"}), id, "no such publisher")
				for _, err := range []error{redriven, dismissed} {
					if err == nil || !strings.Contains(err.Error(), "index row") {
						t.Errorf("it answered %v", err)
					}
				}
				r.letters(1)
				r.ran() // v0.223.0 ran it for each redrive
			})
		}
	})
}

// A version is stored as an integer of 32 bits (schema.ParseVersion), and all of those are read, and nothing else.
func TestAStoredVersionIsReadUpToTheLargest(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c := newDeliveryRig(t, store)
		c.deployBoth(c.one2two())
		for stored, want := range map[string]int{
			"0": 0, "1": 1, "999999999": 999999999, "1000000000": 1000000000, "1999999999": 1999999999, "2147483646": 2147483646, "2147483647": 2147483647,
			"2147483648": 0, "2200000000": 0, "9999999999": 0, "10000000000": 0, "99999999999999999999": 0, "-1": 0, "1.5": 0, `"x"`: 0, "null": 0, "[1]": 0, "{}": 0,
		} {
			var got *int
			c.ok(c.db.QueryRow(t.Context(), `SELECT `+c.versionIn(`envelope`, `delivery_version`)+` FROM (SELECT `+map[bool]string{true: `$1::jsonb`, false: `$1::text`}[store.Postgres()]+` AS envelope) l`,
				`{"delivery_version":`+stored+`}`).Scan(&got))
			if got == nil {
				got = new(int)
			}
			if *got != want {
				t.Errorf("%s is read as version %d, want %d", stored, *got, want)
			}
		}
	})
}

// A stored retry, and a letter of one, names a delivery only if its key is as Loom writes that of a retry. Go (retryDelivery), the statements (retryNamed) and
// what counts the open deliveries say the same of each key.
func TestARetryNamesADeliveryOnlyAsLoomWritesIt(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		r := newDeliveryRig(t, store)
		r.deployBoth(r.process(r.reaction(0, "Paid", "Billed")))
		for key, want := range map[string]string{
			"loom:retry:process:notify/shop:7":                       "shop:7",
			"loom:retry:process:notify/billing:0":                    "billing:0",
			"loom:retry:process:notify/billing:-7":                   "billing:-7",
			"loom:retry:process:notify/:7":                           ":7", // a publisher that names none
			"loom:retry:process:notify/a/\"b\":7:8":                  "a/\"b\":7:8",
			"loom:retry:process:notify/two\nlines:7":                 "two\nlines:7",
			"loom:retry:process:notify/billing:9223372036854775807":  "billing:9223372036854775807",
			"loom:retry:process:notify/billing:-9223372036854775808": "billing:-9223372036854775808",
			"loom:retry:process:notify/billing:9223372036854775808":  "",
			"loom:retry:process:notify/billing:-9223372036854775809": "",
			"loom:retry:process:notify/billing:10000000000000000000": "", // of 20 digits
			"loom:retry:process:notify/billing:" + tooManyDigits:     "",
			"loom:retry:process:notify/billing:-" + tooManyDigits:    "",
			"loom:retry:process:notify/shop:07":                      "",
			"loom:retry:process:notify/shop:-0":                      "",
			"loom:retry:process:notify/shop:+7":                      "",
			"loom:retry:process:notify/shop: 7":                      "",
			"loom:retry:process:notify/shop:7 ":                      "",
			"loom:retry:process:notify/shop:7\n":                     "",
			"loom:retry:process:notify/shop:":                        "",
			"loom:retry:process:notify/shop:x":                       "",
			"loom:retry:process:notify/shop":                         "",
			"loom:retry:process:notify":                              "",
			"loom:retry:notify/shop:7":                               "",
			"process:notify/shop:7":                                  "",
			"loom:retry:loom:retry:process:notify/shop:7":            "",
			" loom:retry:process:notify/shop:7":                      "",
			"remind me":                                              "",
			"":                                                       "",
		} {
			t.Run(fmt.Sprintf("%.70s", key), func(t *testing.T) {
				r.t = t
				var got string
				if d := retryDelivery(key); d != nil {
					got = d.key()
				}
				var named *string
				r.ok(r.db.QueryRow(t.Context(), `SELECT `+r.retryNamed(`$1::text`), key).Scan(&named))
				if got != want || (named != nil) != (want != "") || named != nil && *named != key {
					t.Errorf("Go reads %.80q and the statement names one: %v, want %q", got, named != nil, want)
				}
				old, err := json.Marshal(map[string]string{"retry_key": key})
				r.ok(err)
				for where, insert := range map[string]func() error{
					"a letter": func() error {
						_, err := r.db.Exec(t.Context(), `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, retry_key) VALUES ('shop','retry','{}','x',3,$1)`, key)
						return err
					},
					"a letter of v0.223.0": func() error {
						_, err := r.db.Exec(t.Context(), `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('shop','retry',$1,'unexpected end of JSON input',3)`, old)
						return err
					},
					"a retry that waits": func() error {
						_, err := r.db.Exec(t.Context(), `INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at) VALUES ('shop','ns',$1,$2,'{}','{}',now())`, key, retryTimerType)
						return err
					},
				} {
					r.ok(insert())
					counted, err := r.WorkflowVersions(t.Context())
					r.ok(err)
					want := want
					if where == "a letter of v0.223.0" {
						want = "" // it has the key alone, and nothing that says the same (storedRetryDelivery)
					}
					if want == "" && len(counted) != 0 || want != "" && (len(counted) != 1 || counted[0] != WorkflowVersion{Kind: "delivery", Name: "notify", Version: 1, Open: 1}) {
						t.Errorf("%s: counted %+v", where, counted)
					}
					r.exec(`DELETE FROM loom_dead_letters WHERE service=$1`)
					r.exec(`DELETE FROM loom_timers WHERE service=$1`)
				}
			})
		}
	})
}
