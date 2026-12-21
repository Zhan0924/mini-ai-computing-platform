package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const (
	apiTestKey        = "da7347e6-7d32-4725-a636-adbc5987c9f9"
	apiTestGeneration = "992ef8fe-1f19-40df-a823-53a0eeb4a910"
	apiTestOperation  = "198f723a-f60a-4fa1-9bb0-31824817d33d"
)

type apiTestStore struct {
	acceptFn    func(context.Context, string, string, string, []byte) (Operation, error)
	capacityFn  func(context.Context, string) (int, error)
	operationFn func(context.Context, string) (Operation, error)
	snapshotFn  func(context.Context) (any, error)
	maxGPUs     int
}

func (s apiTestStore) accept(ctx context.Context, key, generation, kind string, payload []byte) (Operation, error) {
	return s.acceptFn(ctx, key, generation, kind, payload)
}

func (s apiTestStore) capacityForGeneration(ctx context.Context, generation string) (int, error) {
	if s.capacityFn != nil {
		return s.capacityFn(ctx, generation)
	}
	return s.maxGPUs, nil
}

func (s apiTestStore) operation(ctx context.Context, id string) (Operation, error) {
	return s.operationFn(ctx, id)
}

func (s apiTestStore) snapshot(ctx context.Context, _ snapshotQuery) (any, error) {
	return s.snapshotFn(ctx)
}

func apiTestPost(path, body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/api/v1"+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", apiTestKey)
	req.Header.Set("X-Cluster-Generation", apiTestGeneration)
	return req
}

func checkAPIError(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) apiError {
	t.Helper()
	if rec.Code != status || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("got %d %v %s, want JSON status %d", rec.Code, rec.Header(), rec.Body, status)
	}
	var got apiError
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Code != code || got.Message == "" || got.RequestID == "" || got.RequestID != rec.Header().Get("X-Request-ID") {
		t.Fatalf("got error %+v / request header %q, want code %q and correlated request ID", got, rec.Header().Get("X-Request-ID"), code)
	}
	return got
}

func TestHTTPCrossOriginDeniedBeforeDispatch(t *testing.T) {
	h := newAPIHandler(apiTestStore{maxGPUs: 4})
	for _, site := range []string{"cross-site", ""} {
		req := apiTestPost("/tasks", `{"name":"cross","gpus":1}`)
		req.Header.Set("Origin", "https://other.invalid")
		if site != "" {
			req.Header.Set("Sec-Fetch-Site", site)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || rec.Header().Get("X-Request-ID") == "" {
			t.Fatalf("site=%q: expected correlated 403, got %d %v", site, rec.Code, rec.Header())
		}
	}
}

func TestHTTPSameOriginReachesValidation(t *testing.T) {
	h := newAPIHandler(apiTestStore{})
	for _, site := range []string{"same-origin", ""} {
		req := apiTestPost("/tasks", `{"name":"local","gpus":0}`)
		req.Header.Set("Origin", "http://"+req.Host)
		if site != "" {
			req.Header.Set("Sec-Fetch-Site", site)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		checkAPIError(t, rec, http.StatusBadRequest, "INVALID_TASK")
	}
}

func TestHTTPCommandValidation(t *testing.T) {
	h := newAPIHandler(apiTestStore{maxGPUs: 4})
	for _, tc := range []struct {
		name, path, mediaType, body string
		status                      int
		code                        string
	}{
		{"wrong media type", "/tasks", "text/plain", `{}`, 415, "UNSUPPORTED_MEDIA_TYPE"},
		{"oversize trailing whitespace", "/tasks", "", `{"name":"a","gpus":1}` + strings.Repeat(" ", apiBodyLimit), 413, "BODY_TOO_LARGE"},
		{"array", "/tasks", "", `[]`, 400, "INVALID_JSON"},
		{"null", "/tasks", "", `null`, 400, "INVALID_JSON"},
		{"additional JSON", "/tasks", "", `{"name":"a","gpus":1}{}`, 400, "INVALID_JSON"},
		{"unknown field", "/tasks", "", `{"name":"a","gpus":1,"tenant":"system"}`, 400, "INVALID_JSON"},
		{"unknown case variant", "/tasks", "", `{"Name":"a","gpus":1}`, 400, "INVALID_JSON"},
		{"duplicate field", "/tasks", "", `{"name":"a","gpus":9,"gpus":1}`, 400, "INVALID_JSON"},
		{"fractional gpus", "/tasks", "", `{"name":"a","gpus":1.5}`, 400, "INVALID_JSON"},
		{"duration string", "/tasks", "", `{"name":"a","gpus":1,"durationSeconds":"2"}`, 400, "INVALID_JSON"},
		{"invalid UTF-8", "/tasks", "", `{"name":"` + string([]byte{0xff}) + `","gpus":1}`, 400, "INVALID_JSON"},
		{"blank name", "/tasks", "", `{"name":" 　","gpus":1}`, 400, "INVALID_TASK"},
		{"control in name", "/tasks", "", `{"name":"a\u0000b","gpus":1}`, 400, "INVALID_TASK"},
		{"long name", "/tasks", "", `{"name":"` + strings.Repeat("卡", 65) + `","gpus":1}`, 400, "INVALID_TASK"},
		{"missing gpus", "/tasks", "", `{"name":"a"}`, 400, "INVALID_TASK"},
		{"zero gpus", "/tasks", "", `{"name":"a","gpus":0}`, 400, "INVALID_TASK"},
		{"exceeds largest node", "/tasks", "", `{"name":"a","gpus":5}`, 400, "INVALID_TASK"},
		{"excess duration", "/tasks", "", `{"name":"a","gpus":1,"durationSeconds":86401}`, 400, "INVALID_TASK"},
		{"negative task id", "/tasks/-1/complete", "", `{}`, 400, "INVALID_TASK_ID"},
		{"noncanonical task id", "/tasks/01/complete", "", `{}`, 400, "INVALID_TASK_ID"},
		{"overflowing task id", "/tasks/9223372036854775808/cancel", "", `{}`, 400, "INVALID_TASK_ID"},
		{"action with no body", "/tasks/1/cancel", "", ``, 400, "INVALID_JSON"},
		{"action with body parameters", "/tasks/1/cancel", "", `{"id":"2"}`, 400, "INVALID_JSON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := apiTestPost(tc.path, tc.body)
			if tc.mediaType != "" {
				req.Header.Set("Content-Type", tc.mediaType)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			checkAPIError(t, rec, tc.status, tc.code)
		})
	}
}

func TestHTTPCommandHeadersAndStoreErrors(t *testing.T) {
	for _, tc := range []struct {
		name, key, generation string
		storeErr              error
		status                int
		code                  string
	}{
		{"missing key", "", apiTestGeneration, nil, 400, "INVALID_IDEMPOTENCY_KEY"},
		{"missing generation", apiTestKey, "", nil, 400, "INVALID_GENERATION"},
		{"invalid generation", apiTestKey, "not-a-uuid", nil, 400, "INVALID_GENERATION"},
		{"stale generation", apiTestKey, apiTestGeneration, errGeneration, 409, "GENERATION_MISMATCH"},
		{"reused key", apiTestKey, apiTestGeneration, errKey, 409, "KEY_REUSED"},
		{"unknown acceptance", apiTestKey, apiTestGeneration, errors.New("private backend details"), 503, "STORE_UNAVAILABLE"},
		{"corrupt receipt", apiTestKey, apiTestGeneration, errInvalidResult, 500, "INTERNAL_ERROR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newAPIHandler(apiTestStore{acceptFn: func(_ context.Context, _, _, _ string, _ []byte) (Operation, error) {
				if tc.storeErr == nil {
					t.Fatal("invalid headers reached Store.accept")
				}
				return Operation{}, tc.storeErr
			}})
			req := apiTestPost("/tasks/42/cancel", `{}`)
			req.Header.Set("Idempotency-Key", tc.key)
			req.Header.Set("X-Cluster-Generation", tc.generation)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			got := checkAPIError(t, rec, tc.status, tc.code)
			if tc.status == 503 && (!strings.Contains(got.Message, "same Idempotency-Key") || strings.Contains(got.Message, "private backend details")) {
				t.Fatalf("uncertain write should advise reuse of the original key without leaking details: %+v", got)
			}
		})
	}
}

func TestHTTPStaleGenerationPrecedesTopologyValidation(t *testing.T) {
	const stale = "51d03acc-15b5-404f-a383-513d471a9c40"
	h := newAPIHandler(apiTestStore{capacityFn: func(_ context.Context, generation string) (int, error) {
		if generation != stale {
			t.Fatalf("capacity lookup did not receive client generation: %q", generation)
		}
		return 0, errGeneration
	}})
	req := apiTestPost("/tasks", `{"name":"old intent","gpus":8}`)
	req.Header.Set("X-Cluster-Generation", stale)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	checkAPIError(t, rec, 409, "GENERATION_MISMATCH")
}

func TestHTTPSubmitNormalizesEquivalentRequests(t *testing.T) {
	final := Operation{ID: apiTestOperation, State: "APPLIED", Result: &Result{StatusCode: 201,
		Body: json.RawMessage(`{"task":{"id":"9223372036854775807","status":"QUEUED"},"revision":"9007199254740993"}`)}}
	h := newAPIHandler(apiTestStore{maxGPUs: 8, acceptFn: func(_ context.Context, key, generation, kind string, payload []byte) (Operation, error) {
		if key != apiTestKey || generation != apiTestGeneration || kind != "submit" {
			t.Fatalf("unexpected command: %s %s %s", key, generation, kind)
		}
		if string(payload) != `{"name":"训练","gpus":8,"durationSeconds":null}` {
			t.Fatalf("invalid normalized payload: %s", payload)
		}
		return final, nil
	}})
	for _, body := range []string{`{"name":" 训练　","gpus":8}`, `{"durationSeconds":null,"gpus":8,"name":"训练"}`} {
		req := apiTestPost("/tasks", body)
		req.Header.Set("Idempotency-Key", strings.ToUpper(apiTestKey))
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 201 || rec.Body.String() != string(final.Result.Body) || rec.Header().Get("Location") != "" {
			t.Fatalf("got %d %v %s, want final 201 task with string ID and revision", rec.Code, rec.Header(), rec.Body)
		}
	}
}

func TestHTTPCommandReturnsFinalBusinessStatus(t *testing.T) {
	h := newAPIHandler(apiTestStore{
		acceptFn: func(_ context.Context, _, _, kind string, payload []byte) (Operation, error) {
			if kind != "complete" || string(payload) != `{"id":"9007199254740993"}` {
				t.Fatalf("wrong action or truncated task ID: %s %s", kind, payload)
			}
			return Operation{ID: apiTestOperation, State: "PENDING"}, nil
		},
		operationFn: func(_ context.Context, _ string) (Operation, error) {
			return Operation{ID: apiTestOperation, State: "REJECTED", Result: &Result{StatusCode: 404,
				Body: json.RawMessage(`{"code":"TASK_NOT_FOUND","message":"Task not found","requestId":"` + apiTestOperation + `"}`)}}, nil
		},
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, apiTestPost("/tasks/9007199254740993/complete", `{}`))
	var body apiError
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != 404 || body.Code != "TASK_NOT_FOUND" || body.RequestID != apiTestOperation {
		t.Fatalf("want final worker 404, got %d %s", rec.Code, rec.Body)
	}
}

func TestHTTPAcceptedOperationCanBePolledAfterDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pending := Operation{ID: apiTestOperation, State: "PENDING"}
	final := Operation{ID: apiTestOperation, State: "REJECTED", Result: &Result{StatusCode: 409,
		Body: json.RawMessage(`{"code":"INVALID_TRANSITION","message":"Already completed","requestId":"` + apiTestOperation + `"}`)}}
	posted, resolved := false, false
	h := newAPIHandler(apiTestStore{
		acceptFn: func(context.Context, string, string, string, []byte) (Operation, error) { return pending, nil },
		operationFn: func(pollCtx context.Context, id string) (Operation, error) {
			if id != apiTestOperation {
				t.Fatalf("looked up wrong operation %q", id)
			}
			if resolved {
				return final, nil
			}
			if posted {
				return pending, nil
			}
			deadline, ok := pollCtx.Deadline()
			if !ok || time.Until(deadline) > apiWaitBudget {
				t.Fatal("poll read lacks the bounded POST waiting budget")
			}
			<-pollCtx.Done()
			return Operation{}, pollCtx.Err()
		},
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, apiTestPost("/tasks/42/cancel", `{}`).WithContext(ctx))
	location := rec.Header().Get("Location")
	var body Operation
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != 202 || location != "/api/v1/operations/"+apiTestOperation || body != pending || !strings.Contains(rec.Body.String(), `"result":null`) {
		t.Fatalf("want 202 receipt and Location, got %d %q %s", rec.Code, location, rec.Body)
	}
	posted = true
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, location, nil))
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != 200 || body != pending {
		t.Fatalf("want HTTP 200 for a still-pending operation, got %d %s", rec.Code, rec.Body)
	}

	resolved = true
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, location, nil))
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != 200 || body.State != final.State || body.Result == nil || body.Result.StatusCode != 409 || string(body.Result.Body) != string(final.Result.Body) {
		t.Fatalf("want HTTP 200 wrapping business 409, got %d %s", rec.Code, rec.Body)
	}
}

func TestHTTPSnapshotKeepsStringRevisionAndExplicitEmptyFields(t *testing.T) {
	h := newAPIHandler(apiTestStore{snapshotFn: func(context.Context) (any, error) {
		return snapshotView{
			Generation: apiTestGeneration,
			Revision:   "9007199254740993",
			ServerTime: time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC),
			Policy:     "skip-best",
			Nodes:      []nodeView{},
			Tasks:      []taskView{},
		}, nil
	}})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/snapshot", nil))
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &fields); err != nil || rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("want uncached snapshot, got %d %v %s", rec.Code, rec.Header(), rec.Body)
	}
	for key, want := range map[string]string{
		"generation": `"` + apiTestGeneration + `"`, "revision": `"9007199254740993"`,
		"serverTime": `"2026-01-01T12:00:00Z"`, "policy": `"skip-best"`,
		"nodes": "[]", "tasks": "[]", "oldestPendingAt": "null",
	} {
		if string(fields[key]) != want {
			t.Errorf("snapshot %s = %s, want %s", key, fields[key], want)
		}
	}
}

func TestHTTPRejectsAmbiguousSnapshotValidators(t *testing.T) {
	h := newAPIHandler(apiTestStore{})
	const dashboard = "/snapshot?view=dashboard&"
	const history = "/history?generation=" + apiTestGeneration + "&before="
	for _, path := range []string{
		"/snapshot?view=unknown", dashboard + "generation=" + apiTestGeneration,
		dashboard + "since=0", dashboard + "generation=wrong&since=1",
		dashboard + "generation=" + apiTestGeneration + "&since=0&since=1",
		dashboard + "generation=" + apiTestGeneration + "&since=-1",
		"/history?before=1", history, history + "0", history + "-1",
		history + "0.5", history + "1&before=2", history + "9223372036854775808",
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, apiPrefix+path, nil))
		checkAPIError(t, rec, http.StatusBadRequest, "INVALID_QUERY")
	}
}

func TestHTTPReadFailures(t *testing.T) {
	h := newAPIHandler(apiTestStore{
		operationFn: func(context.Context, string) (Operation, error) { return Operation{}, errMissing },
		snapshotFn:  func(context.Context) (any, error) { return nil, errors.New("database is down") },
	})
	for _, tc := range []struct {
		method, path, code string
		status             int
	}{
		{http.MethodGet, "/api/v1/operations/malformed", "INVALID_OPERATION_ID", 400},
		{http.MethodGet, "/api/v1/operations/" + apiTestOperation, "OPERATION_NOT_FOUND", 404},
		{http.MethodGet, "/api/v1/snapshot", "STORE_UNAVAILABLE", 503},
		{http.MethodGet, "/api/v1/tasks", "METHOD_NOT_ALLOWED", 405},
		{http.MethodPost, "/api/v1/configure", "NOT_FOUND", 404},
	} {
		t.Run(tc.code, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
			checkAPIError(t, rec, tc.status, tc.code)
		})
	}
}
