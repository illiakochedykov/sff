package sfapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/illiakochedykov/sff/pkg/auth"
)

// manyServer answers the query "qN" with sizes[N] rows named "N:0", "N:1", …, 10 on a page. fail says how often a query
// fails, and how, before it answers.
func manyServer(t *testing.T, sizes []int, fail map[int][]int) (*Client, func() int) {
	t.Helper()
	var mu sync.Mutex
	asked := 0
	page := func(kind string, n, from int) string {
		var recs []string
		for i := from; i < min(from+10, sizes[n]); i++ {
			recs = append(recs, fmt.Sprintf(`{"Id":"%d:%d"}`, n, i))
		}
		next := ""
		if from+10 < sizes[n] {
			next = fmt.Sprintf("/services/data/v60.0/%s/loc%d-%d", kind, n, from+10)
		}
		return fmt.Sprintf(`{"totalSize":%d,"done":%t,"nextRecordsUrl":%q,"records":[%s]}`, sizes[n], next == "", next, strings.Join(recs, ","))
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var n, off int
		if q := r.URL.Query().Get("q"); q != "" {
			_, _ = fmt.Sscanf(q, "q%d", &n)
			mu.Lock()
			asked++
			status := 0
			if len(fail[n]) > 0 {
				status, fail[n] = fail[n][0], fail[n][1:]
			}
			mu.Unlock()
			if status != 0 {
				w.WriteHeader(status)
				_, _ = fmt.Fprintf(w, "query %d failed", n)
				return
			}
			_, _ = w.Write([]byte(page("query", n, 0)))
			return
		}
		if r.Method == http.MethodGet { // a next page of the Tooling API
			_, _ = fmt.Sscanf(r.URL.Path[strings.LastIndex(r.URL.Path, "/"):], "/loc%d-%d", &n, &off)
			_, _ = w.Write([]byte(page("query", n, off)))
			return
		}
		var req BatchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		var results []string
		for _, sub := range req.BatchRequests {
			_, _ = fmt.Sscanf(sub.URL[strings.LastIndex(sub.URL, "/"):], "/loc%d-%d", &n, &off)
			results = append(results, fmt.Sprintf(`{"statusCode":200,"result":%s}`, page("query", n, off)))
		}
		_, _ = fmt.Fprintf(w, `{"hasErrors":false,"results":[%s]}`, strings.Join(results, ","))
	}))
	t.Cleanup(srv.Close)
	return &Client{Org: &auth.Org{InstanceURL: srv.URL, AccessToken: "tok"}, APIVersion: "v60.0", HTTP: srv.Client()}, func() int { mu.Lock(); defer mu.Unlock(); return asked }
}

func queriesFor(sizes []int) (out []string) {
	for i := range sizes {
		out = append(out, fmt.Sprintf("q%d", i))
	}
	return out
}

func TestQueryManyStream(t *testing.T) {
	sizes := []int{35, 0, 10, 274, 3, 11, 0}
	for _, tooling := range []bool{false, true} {
		c, _ := manyServer(t, sizes, nil)
		seen, firstTotal := map[string]int{}, -1
		err := c.QueryManyStream(context.Background(), queriesFor(sizes), tooling, func(recs []json.RawMessage, total int) error {
			if firstTotal < 0 {
				firstTotal = total
			}
			for _, r := range recs {
				seen[Field(r, "Id")]++
			}
			return nil
		})
		if err != nil || firstTotal != 333 || len(seen) != 333 {
			t.Fatalf("tooling=%t: total=%d rows=%d err=%v", tooling, firstTotal, len(seen), err)
		}
		for id, n := range seen {
			if n != 1 {
				t.Errorf("%s came %d times", id, n)
			}
		}
	}
}

func TestQueryManyStreamEmpty(t *testing.T) {
	c, _ := manyServer(t, []int{0, 0}, nil)
	calls := 0
	if err := c.QueryManyStream(context.Background(), queriesFor([]int{0, 0}), false, func([]json.RawMessage, int) error { calls++; return nil }); err != nil || calls != 1 {
		t.Errorf("calls=%d err=%v", calls, err)
	}
}

func TestQueryManyStreamErrors(t *testing.T) {
	retryDelay = time.Millisecond
	defer func() { retryDelay = time.Second }()
	run := func(fail map[int][]int) (rows, asked int, err error) {
		sizes := []int{5, 5, 5}
		c, count := manyServer(t, sizes, fail)
		err = c.QueryManyStream(context.Background(), queriesFor(sizes), false, func(r []json.RawMessage, _ int) error { rows += len(r); return nil })
		return rows, count(), err
	}
	if rows, asked, err := run(map[int][]int{1: {503, 500}}); err != nil || rows != 15 || asked != 5 {
		t.Errorf("a server error is tried again: rows=%d asked=%d err=%v", rows, asked, err)
	}
	var api *APIError
	if rows, _, err := run(map[int][]int{1: {503, 503, 503}}); !errors.As(err, &api) || api.Status != 503 || rows != 0 {
		t.Errorf("no part of a failed result: rows=%d err=%v", rows, err)
	}
	if _, asked, err := run(map[int][]int{1: {400}}); !errors.As(err, &api) || api.Status != 400 || asked > 3 {
		t.Errorf("a rejected query is not tried again: asked=%d err=%v", asked, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c, _ := manyServer(t, []int{5}, nil)
	if err := c.QueryManyStream(ctx, []string{"q0"}, false, func([]json.RawMessage, int) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
}
