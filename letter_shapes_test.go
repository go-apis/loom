package loom

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"testing"
	"time"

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

// letterShape is what the envelope of a dead letter can hold.
type letterShape struct {
	name     string
	envelope func(evt letterOf) string
	// names: the letter says which event it has. bus: only that of one from the bus can look so.
	names, bus bool
	// lost: Go cannot read the event back, so no redrive runs it
	lost bool
	// made: v0.223.0 parks such a letter itself. Of the others only that they stop nothing is promised.
	made bool
	// from is what the bus brings, if that is odd itself
	from func(evt letterOf) letterOf
	// retry: the runner is that of a retry, and the letter says which one it was
	retry bool
	// sqlite: PostgreSQL refuses to store it
	sqlite bool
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
		}, names: true, made: true, bus: true},
		letterShape{name: "only the key of a retry", envelope: func(o letterOf) string {
			return fmt.Sprintf(`{"retry_key":"loom:retry:process:notify/%s:%d"}`, o.service, o.seq)
		}, names: true, made: true, lost: true, retry: true},
		letterShape{name: "only a type", envelope: func(o letterOf) string { return fmt.Sprintf(`{"type":%q}`, o.typ) }, made: true, lost: true})
	for name, from := range map[string]func(letterOf) letterOf{
		"no publisher":      func(o letterOf) letterOf { o.service = ""; return o },
		"odd publisher":     func(o letterOf) letterOf { o.service = `a/"b":7`; return o },
		"the number zero":   func(o letterOf) letterOf { o.service, o.seq = fmt.Sprintf("without numbers %d", o.seq), 0; return o },
		"no instance":       func(o letterOf) letterOf { o.id, o.at = uuid.Nil, time.Time{}; return o },
		"a negative number": func(o letterOf) letterOf { o.seq = -o.seq; return o },
		"a large number":    func(o letterOf) letterOf { o.seq = math.MaxInt64 - o.seq; return o },
	} {
		shapes = append(shapes, letterShape{name: name, envelope: func(o letterOf) string { return o.parks(`{"p":` + levels(1100) + `}`) }, names: true, made: true, bus: true, from: from})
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
				park := func(runner, envelope string) (id int64) {
					t.Helper()
					r.ok(r.db.QueryRow(t.Context(), `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('shop',$1,$2,'the bank is closed',3) RETURNING id`,
						runner, []byte(envelope)).Scan(&id))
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
							park(runner, envelope)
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
						letters = append(letters, parked{shape, evt, park(runner, shape.envelope(evt))})
						if !shape.bus {
							evt = log()
							letters = append(letters, parked{shape, evt, park(runner, shape.envelope(evt))})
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
				rows := func() map[string]bool { // the deliveries that have one
					found, err := r.db.Query(t.Context(), `SELECT event_key FROM loom_delivery_versions WHERE service='shop'`)
					r.ok(err)
					keys, err := collectRows(found, func(row ScanRow) (key string, err error) { return key, row.Scan(&key) })
					r.ok(err)
					has := map[string]bool{}
					for _, key := range keys {
						has[key] = true
					}
					return has
				}
				present := func(id int64) bool { return r.count(`loom_dead_letters`, fmt.Sprintf("AND id=%d", id)) > 0 }
				ctx := WithMeta(t.Context(), Metadata{Actor: "ada"})
				seen, open := map[string]bool{}, rows()
				for _, l := range letters {
					foreign := l.service != "shop"
					again := []string{fmt.Sprintf("%s@%d", l.typ, begun)}
					if !versions && !foreign || l.lost {
						again = nil // it ran to its end above, or it cannot be read
					}
					key := fmt.Sprintf("%s:%d", l.service, l.seq)
					if l.names && !foreign && !open[key] {
						t.Errorf("%s: its letter names the delivery, and the row is gone", l.name)
					}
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
						if stays := l.retry || l.lost && (versions || foreign || !l.names); stays != (err != nil) || present(l.id) != stays {
							t.Errorf("%s of %s: the redrive answered %v, and the letter is there: %v", l.name, l.service, err, present(l.id))
						}
						r.ran(again...)
					}
					if present(l.id) {
						if out, err := r.DismissDeadLetter(ctx, l.id, "charged by hand"); err != nil || out.Handled != (l.names && foreign) {
							t.Errorf("%s of %s: %+v, %v", l.name, l.service, out, err)
						}
						r.ran()
					}
					if foreign && l.names { // the bus brings it again: it is over
						r.ok(r.deliverFrom(l.service, l.seq, l.typ))
						r.ran()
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
			if of == nil && key != nil && !strings.HasPrefix(name, "version") || of != nil && key != of.key() { // a version that is none is 1 in a statement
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
