package httpapi

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"tiny-llm-gateway/internal/store"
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

func listHandler[T any](read func(context.Context, int64, store.ListOptions) (store.Page[T], error)) protectedHandler {
	return func(w http.ResponseWriter, r *http.Request, key store.Key) {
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
		writeJSON(w, 200, page)
	}
}

func optionalTime(value string) (*time.Time, error) {
	if value == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339, value)
	return &t, err
}

func (a *api) summary(w http.ResponseWriter, r *http.Request, key store.Key) {
	q, ok := queryParams(r)
	from, fromErr := optionalTime(q.Get("from"))
	to, toErr := optionalTime(q.Get("to"))
	if !ok || fromErr != nil || toErr != nil || (from != nil && to != nil && !from.Before(*to)) {
		invalidQuery(w)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	u, err := a.store.Summary(ctx, key.ID, from, to)
	if err != nil {
		unavailable(w)
		return
	}
	writeJSON(w, 200, u)
}
