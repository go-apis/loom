package gcs_test

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/providers/gcs"
)

type orphanTransport func(*http.Request) (*http.Response, error)

func (f orphanTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestRoadmapOrphanJSONPages(t *testing.T) {
	const item = `{"bucket":"private","name":"loom-archive/v1/%064d","size":"123","generation":"9223372036854775807","timeCreated":"2020-01-02T03:04:05Z"}`
	const token = "a+/=&"
	for _, tc := range []struct {
		name, last string
		status     int
		ok         bool
	}{
		{"complete", fmt.Sprintf(`{"kind":"storage#objects","items":[`+item+`]}`, 2), 200, true},
		{"cycle", `{"kind":"storage#objects","nextPageToken":"a+/=&"}`, 200, false},
		{"truncated", `{"kind":"storage#objects",`, 200, false},
		{"null token", `{"kind":"storage#objects","nextPageToken":null}`, 200, false},
		{"null items", `{"kind":"storage#objects","items":null}`, 200, false},
		{"trailing", `{"kind":"storage#objects"} {}`, 200, false},
		{"wrong bucket", strings.Replace(fmt.Sprintf(`{"kind":"storage#objects","items":[`+item+`]}`, 2), "private", "different", 1), 200, false},
		{"missing metadata", `{"kind":"storage#objects","items":[{}]}`, 200, false},
		{"provider failure", "private-canary", 403, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			transport := orphanTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				q := req.URL.Query()
				if calls > 2 || req.Method != "GET" || req.URL.Path != "/storage/v1/b/private/o" || q.Get("prefix") != "loom-archive/" || !strings.Contains(q.Get("fields"), "nextPageToken") || (calls == 1 && q.Has("pageToken")) || (calls == 2 && q.Get("pageToken") != token) {
					t.Fatalf("unexpected request: %s", req.URL)
				}
				body, status := tc.last, tc.status
				if calls == 1 {
					body = fmt.Sprintf(`{"kind":"storage#objects","items":[`+item+`],"nextPageToken":"a+/=&"}`, 1)
					status = 200
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			l, err := gcs.NewArchiveLister(t.Context(), gcs.Config{Bucket: "private", HTTPClient: &http.Client{Transport: transport}})
			if err != nil {
				t.Fatal(err)
			}
			var got []loom.ArchiveObject
			err = l.ListArchives(t.Context(), func(o loom.ArchiveObject) error { got = append(got, o); return nil })
			if (err == nil) != tc.ok || calls != 2 || (err != nil && strings.Contains(err.Error(), "private-canary")) {
				t.Fatal(err, calls)
			}
			if tc.ok && (len(got) != 2 || got[0].Key == got[1].Key || got[1].Generation != 9223372036854775807 || got[1].Size != 123 || got[1].Created.Year() != 2020) {
				t.Fatal(got)
			}
		})
	}
}
