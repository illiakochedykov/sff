package sfapi

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

// manyConcurrency is how many queries of QueryManyStream start side by side.
const manyConcurrency = 5

// QueryManyStream runs several queries as one result: the parts of a query whose
// list of values does not fit into one SOQL statement. onPage gets the first
// page of every query, in their order, then the remaining pages; totalSize is
// the sum of all queries from the first call on. Any failed query fails the
// whole call, so that a result never lacks a part silently.
//
// Each query is a request of its own. Salesforce runs the subrequests of one
// composite/batch call one after another and cuts the first page of all but the
// first query to a single record: nine queries of 2,000 rows took 5.3 s that
// way and 0.8 s side by side.
func (c *Client) QueryManyStream(ctx context.Context, soqls []string, tooling bool, onPage func(records []json.RawMessage, totalSize int) error) error {
	resource := c.queryPath("query")
	if tooling {
		resource = c.queryPath("tooling/query")
	}
	firsts, err := c.firstPages(ctx, resource, soqls)
	if err != nil {
		return err
	}
	total := 0
	for _, f := range firsts {
		total += f.TotalSize
	}
	for i, f := range firsts {
		if len(f.Records) == 0 && i < len(firsts)-1 {
			continue // the last one is told anyway: onPage is called at least once
		}
		if err := onPage(f.Records, total); err != nil {
			return err
		}
	}

	emit := func(recs []json.RawMessage) error { return onPage(recs, total) }
	var urls []string
	for _, f := range firsts {
		if f.Done || f.NextRecordsURL == "" || len(f.Records) >= f.TotalSize { // see QueryStream
			continue
		}
		if !tooling {
			next, err := nextPageURLs(f)
			if err != nil {
				return err
			}
			urls = append(urls, next...)
			continue
		}
		got := len(f.Records)
		for next := f.NextRecordsURL; next != "" && got < f.TotalSize; {
			page, err := c.queryPage(ctx, next)
			if err != nil {
				return err
			}
			if err := emit(page.Records); err != nil {
				return err
			}
			got += len(page.Records)
			next = page.NextRecordsURL
		}
	}
	return c.streamPageURLs(ctx, urls, emit)
}

// firstPages starts the queries side by side; the first failure stops the rest.
func (c *Client) firstPages(ctx context.Context, resource string, soqls []string) ([]QueryResult, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	out := make([]QueryResult, len(soqls))
	sem := make(chan struct{}, manyConcurrency)
	var wg sync.WaitGroup
	for i, soql := range soqls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			page, err := c.firstPageRetry(ctx, resource, soql)
			if err != nil {
				cancel(err)
				return
			}
			out[i] = page
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	return out, nil
}

// retryDelay is the pause before a failed query is sent again; it doubles. A variable for the tests.
var retryDelay = time.Second

// firstPageRetry is firstPage with two more tries when the connection or the
// server failed. An answer that rejects the query (4xx) is final.
func (c *Client) firstPageRetry(ctx context.Context, resource, soql string) (QueryResult, error) {
	for try, pause := 0, retryDelay; ; try, pause = try+1, pause*2 {
		page, err := c.firstPage(ctx, resource, soql)
		var api *APIError
		if err == nil || try == 2 || ctx.Err() != nil || (errors.As(err, &api) && api.Status < 500) {
			return page, err
		}
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			return page, err
		}
	}
}
