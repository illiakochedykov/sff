package sfapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/illiakochedykov/sff/pkg/auth"
)

// A query too long for a URL goes through composite/batch; its next pages and its errors are those of an ordinary query.
func TestLongQuery(t *testing.T) {
	long := "SELECT Id FROM Account WHERE Name IN ('" + strings.Repeat("a&b+ c','", 3000) + "')"
	var gets, firsts int
	var wantURL string
	fail := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets++
			_, _ = w.Write([]byte(strings.ReplaceAll(pageJSON(10, 10, 20), "query/", "tooling/query/")))
			return
		}
		var req BatchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		var results []string
		for _, sub := range req.BatchRequests {
			u, err := url.Parse(sub.URL)
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case u.RawQuery == "": // a next page
				results = append(results, fmt.Sprintf(`{"statusCode":200,"result":%s}`, pageJSON(offsetOf(t, sub.URL), 10, 20)))
			case fail:
				results = append(results, `{"statusCode":400,"result":[{"errorCode":"MALFORMED_QUERY","message":"no"}]}`)
			default:
				firsts++
				if u.Path != wantURL || u.Query().Get("q") != long {
					t.Errorf("path = %s, want %s; query intact: %t", u.Path, wantURL, u.Query().Get("q") == long)
				}
				results = append(results, fmt.Sprintf(`{"statusCode":200,"result":%s}`, pageJSON(0, 10, 20)))
			}
		}
		_, _ = fmt.Fprintf(w, `{"hasErrors":%t,"results":[%s]}`, fail, strings.Join(results, ","))
	}))
	defer srv.Close()
	c := &Client{Org: &auth.Org{InstanceURL: srv.URL, AccessToken: "tok"}, APIVersion: "v60.0", HTTP: srv.Client()}
	ctx := context.Background()

	wantURL = "v60.0/query"
	recs, total, err := c.Query(ctx, long)
	if err != nil || total != 20 || firsts != 1 || gets != 0 {
		t.Fatalf("Query: total=%d firsts=%d gets=%d err=%v", total, firsts, gets, err)
	}
	if ids := recordIDs(t, recs); len(ids) != 20 || ids[0] != "r0" || ids[19] != "r19" {
		t.Errorf("Query ids = %v", ids)
	}
	c.AllRows, wantURL = true, "v60.0/tooling/queryAll"
	n := 0
	if err := c.QueryStream(ctx, long, true, func(r []json.RawMessage, _ int) error { n += len(r); return nil }); err != nil || n != 20 || gets != 1 {
		t.Errorf("QueryStream: rows=%d gets=%d err=%v", n, gets, err)
	}
	fail = true
	if _, _, err := c.Query(ctx, long); err == nil || err.Error() != `salesforce API error (400): [{"errorCode":"MALFORMED_QUERY","message":"no"}]` {
		t.Errorf("err = %v", err)
	}
}
