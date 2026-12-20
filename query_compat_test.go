package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Every public document query runs against both stores. PostgreSQL-only
// cases skip without a server; SQLite always runs, including in the PG suite.
func queryCompatClient(t *testing.T, store string) *Client {
	t.Helper()
	reg := &Registry{Service: "query_compat", Projections: []*ProjectionDef{{Name: "summaries", Entity: "Summary"}}, Records: []*RecordDef{{Name: "Note"}}}
	cfg := Config{Registry: reg, Generation: -1}
	if store == "sqlite" {
		cfg.SQLitePath = filepath.Join(t.TempDir(), "query.db")
	} else {
		cfg.DB = checkpointPG(t, nil)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if store == "sqlite" {
		t.Cleanup(func() { _ = c.db.(*sqliteStorage).db.Close() })
	}
	if err := c.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return c
}

func seedQueryCompat(t *testing.T, c *Client, docs []map[string]any) {
	t.Helper()
	for i, doc := range docs {
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		for _, kind := range []struct{ table, col, typ string }{{"loom_entities", "entity_type", "Summary"}, {"loom_records", "record_type", "Note"}} {
			sql := fmt.Sprintf(`INSERT INTO %s(service,namespace,%s,id,updated_at,data) VALUES($1,'ns',$2,$3,$4,$5)`, kind.table, kind.col)
			if kind.table == "loom_records" {
				sql = `INSERT INTO loom_records(service,namespace,record_type,id,version,updated_at,data) VALUES($1,'ns',$2,$3,1,$4,$5)`
			}
			// Fixed microsecond times, with ties, exercise the actual storage format
			// without sleeps or dependence on the host clock.
			_, err := c.db.Exec(context.Background(), sql, c.reg.Service, kind.typ, fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1), time.Unix(100+int64(i/2), 123456000).UTC(), raw)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}

func queryCompatKinds(c *Client) map[string]func(context.Context, Query) ([]Row, error) {
	return map[string]func(context.Context, Query) ([]Row, error){
		"entity": func(ctx context.Context, q Query) ([]Row, error) { return c.QueryEntities(ctx, "Summary", q) },
		"record": func(ctx context.Context, q Query) ([]Row, error) { return c.QueryRecords(ctx, "Note", q) },
	}
}

func TestDocumentQueryPaginationCompatibility(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			c := queryCompatClient(t, store)
			seedQueryCompat(t, c, []map[string]any{
				{"name": "beta", "rank": 10, "enabled": true}, {"name": "alpha", "rank": 2, "enabled": false},
				{"name": "beta", "rank": 3, "enabled": true}, {"name": nil, "rank": 10, "enabled": nil},
				{"name": nil, "rank": 2, "enabled": false}, {"name": "gamma", "rank": 3, "enabled": nil},
			})
			for kind, read := range queryCompatKinds(c) {
				t.Run(kind, func(t *testing.T) {
					for _, order := range []string{"", "updated_at", "-updated_at", "name", "-name", "rank", "-rank", "enabled", "-enabled"} {
						for _, size := range []int{1, 2, 3} {
							t.Run(fmt.Sprintf("%s/%d", order, size), func(t *testing.T) {
								q := Query{Namespace: "ns", OrderBy: order}
								whole, err := read(context.Background(), q)
								if err != nil {
									t.Fatal(err)
								}
								if order == "rank" {
									for i, want := range []int{1, 4, 2, 5, 3, 6} {
										if whole[i].ID != fmt.Sprintf("00000000-0000-0000-0000-%012d", want) {
											t.Fatalf("numeric document order must be textual, got %v", whole)
										}
									}
								}
								q.Limit = size
								var paged []Row
								for page := 0; ; page++ {
									if page > len(whole) {
										t.Fatal("pagination did not terminate")
									}
									rows, err := read(context.Background(), q)
									if err != nil {
										t.Fatal(err)
									}
									if len(rows) == 0 {
										break
									}
									paged = append(paged, rows...)
									cursor, err := rows[len(rows)-1].Cursor(order)
									if err != nil {
										t.Fatal(err)
									}
									q.After = &cursor
								}
								if !reflect.DeepEqual(whole, paged) {
									t.Fatalf("order %q size %d: traversal differs\nwhole=%v\npaged=%v", order, size, whole, paged)
								}
							})
						}
					}
					// This fast path has different SQL from the nullable custom-field path.
					q := Query{Namespace: "ns", OrderBy: "rank", OrderNotNull: true, Limit: 1}
					var ids []string
					for i := 0; i < 7; i++ {
						rows, err := read(context.Background(), q)
						if err != nil {
							t.Fatal(err)
						}
						if len(rows) == 0 {
							break
						}
						ids = append(ids, rows[0].ID)
						cur, err := rows[0].Cursor(q.OrderBy)
						if err != nil {
							t.Fatal(err)
						}
						q.After = &cur
					}
					if len(ids) != 6 {
						t.Fatalf("OrderNotNull traversal: %v", ids)
					}
					for _, cur := range []Cursor{{Value: "not-a-time", ID: "00000000-0000-0000-0000-000000000001"}, {Null: true, ID: "00000000-0000-0000-0000-000000000001"}} {
						if _, err := read(context.Background(), Query{Namespace: "ns", After: &cur}); err == nil {
							t.Fatalf("accepted invalid timestamp cursor %+v", cur)
						}
					}
				})
			}
		})
	}
}

func decodeQueryDoc(t *testing.T, raw []byte) any {
	t.Helper()
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestDocumentQueryFieldCompatibility(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			c := queryCompatClient(t, store)
			doc := map[string]any{"name": "ILIKE jsonb_build_object $1 ::text", "object": map[string]any{"a": nil, "b": []any{true, 2, "x"}}, "array": []any{false, nil, map[string]any{"x": 1}}, "yes": true, "no": false, "nothing": nil, "empty": "", "large": json.Number("9007199254740993")}
			fields := []string{"name", "object", "array", "yes", "no", "nothing", "empty", "large", "missing"}
			expected := map[string]any{"missing": nil}
			for k, v := range doc {
				expected[k] = v
			}
			// Cross multiple PG argument chunks; SQLite must retain null keys and
			// arrays/objects, not concatenate JSON text or use merge-patch semantics.
			for i := 0; i < 151; i++ {
				key := fmt.Sprintf("f%03d", i)
				doc[key] = nil
				if i%3 == 0 {
					doc[key] = map[string]any{"n": i, "keep": nil}
				}
				expected[key] = doc[key]
				fields = append(fields, key)
			}
			seedQueryCompat(t, c, []map[string]any{doc})
			want, _ := json.Marshal(expected)
			for kind, read := range queryCompatKinds(c) {
				t.Run(kind, func(t *testing.T) {
					for _, selected := range [][]string{fields, {"id", "namespace", "updated_at"}, {"object", "object", "nothing"}} {
						rows, err := read(context.Background(), Query{Namespace: "ns", Fields: selected})
						if err != nil {
							t.Fatal(err)
						}
						if len(rows) != 1 {
							t.Fatalf("rows=%d", len(rows))
						}
						expectedRaw := want
						if len(selected) == 3 && selected[0] == "id" {
							expectedRaw = []byte(`{}`)
						}
						if len(selected) == 3 && selected[0] == "object" {
							expectedRaw, _ = json.Marshal(map[string]any{"object": doc["object"], "nothing": nil})
						}
						if !reflect.DeepEqual(decodeQueryDoc(t, rows[0].Data), decodeQueryDoc(t, expectedRaw)) {
							t.Fatalf("selected JSON types/values changed:\n got %s\nwant %s", rows[0].Data, expectedRaw)
						}
					}
				})
			}
		})
	}
}

func TestDocumentQueryLikeCompatibility(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			c := queryCompatClient(t, store)
			names := []any{"Alpha", "aLPine", "ÉCOLE", "ÄPFEL", "100% done", "under_score", `slash\path`, "' OR 1=1 --", true, nil}
			var docs []map[string]any
			for _, name := range names {
				docs = append(docs, map[string]any{"name": name})
			}
			seedQueryCompat(t, c, docs)
			for kind, read := range queryCompatKinds(c) {
				t.Run(kind, func(t *testing.T) {
					for _, tt := range []struct {
						value string
						count int
					}{{"alp", 2}, {"école", 1}, {"äpfel", 1}, {`\%`, 1}, {`under\_score`, 1}, {`slash\\path`, 1}, {"' OR 1=1 --", 1}, {"true", 1}, {"%", 9}, {"_", 9}, {"no match", 0}} {
						t.Run(tt.value, func(t *testing.T) {
							rows, err := read(context.Background(), Query{Namespace: "ns", Filters: []Filter{{Field: "name", Op: "like", Value: tt.value}}})
							if err != nil {
								t.Fatal(err)
							}
							if len(rows) != tt.count {
								t.Fatalf("matches=%d, want %d", len(rows), tt.count)
							}
						})
					}
				})
			}
		})
	}
}

func TestDocumentQuerySelectedPageCompatibility(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			c := queryCompatClient(t, store)
			seedQueryCompat(t, c, []map[string]any{{"name": "ten", "rank": 10}, {"name": "two", "rank": 2}, {"name": "three", "rank": 3}, {"name": "one", "rank": 1}})
			for kind, read := range queryCompatKinds(c) {
				t.Run(kind, func(t *testing.T) {
					for _, order := range []string{"rank", "-rank"} {
						q := Query{Namespace: "ns", OrderBy: order, OrderNotNull: true, Filters: []Filter{{Field: "rank", Op: "gte", Value: "2"}}}
						full, err := read(context.Background(), q)
						if err != nil {
							t.Fatal(err)
						}
						cur, err := full[0].Cursor(order)
						if err != nil {
							t.Fatal(err)
						}
						q.After = &cur
						q.Limit = 1
						q.Fields = []string{"name"}
						narrowed, err := read(context.Background(), q)
						if err != nil {
							t.Fatal(err)
						}
						if len(narrowed) != 1 || narrowed[0].ID != full[1].ID {
							t.Fatalf("selected page/order/filter changed: %v", narrowed)
						}
						if _, err := narrowed[0].Cursor(order); err == nil {
							t.Fatal("cursor built from a field omitted by Fields")
						}
						var got map[string]any
						if err := json.Unmarshal(narrowed[0].Data, &got); err != nil {
							t.Fatal(err)
						}
						if len(got) != 1 {
							t.Fatalf("read unasked fields: %s", narrowed[0].Data)
						}
					}
					rows, err := read(context.Background(), Query{AllNamespaces: true, Fields: []string{"name"}, OrderBy: "rank", Limit: 2})
					if err != nil {
						t.Fatal(err)
					}
					if len(rows) != 2 || rows[0].Namespace != "ns" {
						t.Fatalf("bad all-namespace selected page: %v", rows)
					}
				})
			}
		})
	}
}

func TestDocumentQueryNumericCursorCompatibility(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			c := queryCompatClient(t, store)
			var docs []map[string]any
			for _, n := range []string{"1.00", "1.0", "1e0", "9007199254740993", "0.0000000001", "10000000000.1", "123456789012345678901234567890"} {
				docs = append(docs, map[string]any{"n": json.Number(n)})
			}
			seedQueryCompat(t, c, docs)
			for kind, read := range queryCompatKinds(c) {
				t.Run(kind, func(t *testing.T) {
					for _, order := range []string{"n", "-n"} {
						q := Query{Namespace: "ns", OrderBy: order, Fields: []string{"n"}}
						whole, err := read(context.Background(), q)
						if err != nil {
							t.Fatal(err)
						}
						q.Limit = 1
						var paged []Row
						for i := 0; ; i++ {
							if i > len(whole) {
								t.Fatal("numeric pagination did not terminate")
							}
							rows, err := read(context.Background(), q)
							if err != nil {
								t.Fatal(err)
							}
							if len(rows) == 0 {
								break
							}
							paged = append(paged, rows...)
							cur, err := rows[0].Cursor(order)
							if err != nil {
								t.Fatal(err)
							}
							q.After = &cur
						}
						if !reflect.DeepEqual(whole, paged) {
							t.Fatalf("numeric precision/representation broke %q traversal: whole=%v, paged=%v", order, whole, paged)
						}
					}
				})
			}
		})
	}
}
