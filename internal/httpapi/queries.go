package httpapi

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"tiny-llm-gateway/internal/store"
)

const (
	defaultSummaryWindow = 30 * 24 * time.Hour
	maxSummaryWindow     = 90 * 24 * time.Hour
)

func invalidQuery(w http.ResponseWriter) {
	failure(w, 400, "invalid_request", "查询参数或游标无效。")
}

func queryParams(r *http.Request) (url.Values, bool) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, false
	}
	for _, values := range q {
		if len(values) != 1 || values[0] == "" {
			return nil, false
		}
	}
	return q, true
}

func listHandlerFor[T any](a *api, read func(context.Context, int64, store.ListOptions) (store.Page[T], error)) protectedHandler {
	return func(w http.ResponseWriter, r *http.Request, key store.Key) {
		serveList(a, w, r, key, read)
	}
}

func serveList[T any](a *api, w http.ResponseWriter, r *http.Request, key store.Key, read func(context.Context, int64, store.ListOptions) (store.Page[T], error)) {
	q, ok := queryParams(r)
	if !ok {
		invalidQuery(w)
		return
	}
	opts := store.ListOptions{Limit: 20}
	if q.Has("limit") {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 1 || n > store.MaxPageSize {
			invalidQuery(w)
			return
		}
		opts.Limit = n
	}
	if q.Has("cursor") {
		cursor, err := store.ParseCursor(q.Get("cursor"))
		if err != nil {
			invalidQuery(w)
			return
		}
		opts.After = cursor
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	page, err := read(ctx, key.ID, opts)
	if err != nil {
		unavailable(w)
		return
	}
	if b, berr := a.store.Balance(ctx, key.ID); berr == nil {
		w.Header().Set("X-Credits-Remaining", strconv.FormatInt(b, 10))
	}
	writeJSON(w, 200, page)
}

func (a *api) balance(w http.ResponseWriter, r *http.Request, key store.Key) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	b, err := a.store.Balance(ctx, key.ID)
	if err != nil {
		unavailable(w)
		return
	}
	w.Header().Set("X-Credits-Remaining", strconv.FormatInt(b, 10))
	writeJSON(w, 200, map[string]int64{"credit_balance": b})
}

func optionalTime(value string) (*time.Time, error) {
	if value == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return nil, err
	}
	u := t.UTC()
	return &u, nil
}

func resolveSummaryWindow(from, to *time.Time, now time.Time) (time.Time, time.Time, bool) {
	nowUTC := now.UTC()
	var start, end time.Time
	switch {
	case from == nil && to == nil:
		end = nowUTC
		start = end.Add(-defaultSummaryWindow)
	case from == nil && to != nil:
		end = to.UTC()
		start = end.Add(-defaultSummaryWindow)
	case from != nil && to == nil:
		start = from.UTC()
		end = nowUTC
	default:
		start = from.UTC()
		end = to.UTC()
	}
	if !start.Before(end) || end.Sub(start) > maxSummaryWindow {
		return time.Time{}, time.Time{}, false
	}
	return start, end, true
}

func (a *api) summary(w http.ResponseWriter, r *http.Request, key store.Key) {
	q, ok := queryParams(r)
	from, fromErr := optionalTime(q.Get("from"))
	to, toErr := optionalTime(q.Get("to"))
	if !ok || fromErr != nil || toErr != nil {
		invalidQuery(w)
		return
	}
	start, end, valid := resolveSummaryWindow(from, to, a.now())
	if !valid {
		invalidQuery(w)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	u, err := a.store.Summary(ctx, key.ID, &start, &end)
	if err != nil {
		unavailable(w)
		return
	}
	w.Header().Set("X-Credits-Remaining", strconv.FormatInt(u.CreditBalance, 10))
	writeJSON(w, 200, u)
}
