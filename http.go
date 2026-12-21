package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	apiPrefix       = "/api/v1"
	apiOperationURL = apiPrefix + "/operations/"
	apiBodyLimit    = 8 << 10
	apiTimeout      = 5 * time.Second
	apiWaitBudget   = 750 * time.Millisecond
	apiPollInterval = 25 * time.Millisecond
)

type apiStore interface {
	accept(ctx context.Context, key, generation, kind string, payload []byte) (Operation, error)
	capacityForGeneration(ctx context.Context, generation string) (int, error)
	operation(ctx context.Context, id string) (Operation, error)
	snapshot(ctx context.Context, query snapshotQuery) (any, error)
}

func (s Store) handler() http.Handler { return newAPIHandler(s) }

type apiRequest struct {
	http.ResponseWriter
	request                                *http.Request
	requestID, action, taskID, operationID string
	status                                 int
}

func (r *apiRequest) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

type apiError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"requestId"`
}

func (r *apiRequest) fail(status int, code, message string) {
	body, _ := json.Marshal(apiError{Code: code, Message: message, RequestID: r.requestID})
	r.rawJSON(status, body)
}

func (r *apiRequest) json(status int, data any) {
	body, err := json.Marshal(data)
	if err != nil {
		r.logError("encode API response", err)
		r.fail(http.StatusInternalServerError, "INTERNAL_ERROR", "Internal server error")
		return
	}
	r.rawJSON(status, body)
}

func (r *apiRequest) rawJSON(status int, body []byte) {
	r.Header().Set("Content-Type", "application/json")
	r.WriteHeader(status)
	if r.request.Method != http.MethodHead {
		_, _ = r.Write(body)
	}
}

func (r *apiRequest) logError(message string, err error) {
	slog.Error(message, "requestId", r.requestID, "operationId", r.operationID, "action", r.action, "error", err)
}

func newAPIHandler(store apiStore) http.Handler {
	mux := http.NewServeMux()
	route := func(path, method, action string, fn func(*apiRequest)) {
		mux.HandleFunc(path, func(w http.ResponseWriter, req *http.Request) {
			r := w.(*apiRequest)
			r.request, r.action = req, action
			if method != "" && req.Method != method && (method != http.MethodGet || req.Method != http.MethodHead) {
				allow := method
				if method == http.MethodGet {
					allow += ", HEAD"
				}
				r.Header().Set("Allow", allow)
				r.fail(http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Method not allowed")
				return
			}
			fn(r)
		})
	}

	route(apiPrefix+"/tasks", http.MethodPost, "submit", func(r *apiRequest) {
		key, generation, ok := r.commandHeaders()
		if !ok {
			return
		}
		var payload struct {
			Name            string `json:"name"`
			GPUs            int    `json:"gpus"`
			DurationSeconds *int   `json:"durationSeconds"`
		}
		if !r.readObject(apiField{"name", &payload.Name}, apiField{"gpus", &payload.GPUs},
			apiField{"durationSeconds", &payload.DurationSeconds}) {
			return
		}
		payload.Name = strings.TrimSpace(payload.Name)
		if payload.Name == "" || utf8.RuneCountInString(payload.Name) > 64 || strings.ContainsFunc(payload.Name, unicode.IsControl) {
			r.fail(http.StatusBadRequest, "INVALID_TASK", "Name must contain 1–64 characters and no control characters")
			return
		}
		if payload.GPUs < 1 || (payload.DurationSeconds != nil && (*payload.DurationSeconds < 1 || *payload.DurationSeconds > 86400)) {
			r.fail(http.StatusBadRequest, "INVALID_TASK", "GPUs must be positive and durationSeconds must be between 1 and 86400 when specified")
			return
		}
		capacity, err := store.capacityForGeneration(r.request.Context(), generation)
		if err != nil {
			r.storeError(err, true)
			return
		}
		if payload.GPUs > capacity {
			r.fail(http.StatusBadRequest, "INVALID_TASK", "Requested GPUs exceed the physical capacity of every node")
			return
		}
		body, _ := json.Marshal(payload)
		r.accept(store, key, generation, "submit", body)
	})

	for _, action := range []string{"complete", "cancel"} {
		route(apiPrefix+"/tasks/{id}/"+action, http.MethodPost, action, func(r *apiRequest) {
			key, generation, ok := r.commandHeaders()
			if !ok {
				return
			}
			id := r.request.PathValue("id")
			n, err := strconv.ParseInt(id, 10, 64)
			if err != nil || n < 1 || strconv.FormatInt(n, 10) != id {
				r.fail(http.StatusBadRequest, "INVALID_TASK_ID", "Task ID must be a positive decimal integer")
				return
			}
			r.taskID = id
			if !r.readObject() {
				return
			}
			body, _ := json.Marshal(struct {
				ID string `json:"id"`
			}{ID: id})
			r.accept(store, key, generation, action, body)
		})
	}

	route(apiOperationURL+"{id}", http.MethodGet, "operation", func(r *apiRequest) {
		id, ok := apiUUID(r.request.PathValue("id"))
		if !ok {
			r.fail(http.StatusBadRequest, "INVALID_OPERATION_ID", "Operation ID must be a UUID")
			return
		}
		r.operationID = id
		op, err := store.operation(r.request.Context(), id)
		if errors.Is(err, errMissing) {
			r.fail(http.StatusNotFound, "OPERATION_NOT_FOUND", "Operation not found")
			return
		}
		if err != nil {
			r.storeError(err, false)
			return
		}
		r.json(http.StatusOK, op)
	})

	read := func(r *apiRequest) {
		query, ok := parseSnapshotQuery(r.request.URL.RawQuery, r.action == "history")
		if !ok {
			r.fail(http.StatusBadRequest, "INVALID_QUERY", "Invalid snapshot version or history cursor")
			return
		}
		view, err := store.snapshot(r.request.Context(), query)
		if err != nil {
			r.storeError(err, false)
			return
		}
		r.json(http.StatusOK, view)
	}
	route(apiPrefix+"/snapshot", http.MethodGet, "snapshot", read)
	route(apiPrefix+"/history", http.MethodGet, "history", read)
	route("/", "", "unknown", func(r *apiRequest) {
		r.fail(http.StatusNotFound, "NOT_FOUND", "Endpoint not found")
	})

	origins := http.NewCrossOriginProtection()
	instance, _ := os.Hostname()
	pid := os.Getpid()
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		started := time.Now()
		ctx, cancel := context.WithTimeout(req.Context(), apiTimeout)
		defer cancel()
		r := &apiRequest{ResponseWriter: w, requestID: uuid.NewString(), action: "unknown", status: http.StatusOK}
		w.Header().Set("X-Request-ID", r.requestID)
		w.Header().Set("Cache-Control", "no-store")
		if err := origins.Check(req); err != nil {
			r.action = "cross_origin_denied"
			http.Error(r, err.Error(), http.StatusForbidden)
		} else {
			mux.ServeHTTP(r, req.WithContext(ctx))
		}
		slog.Info("api request", "instance", instance, "pid", pid, "requestId", r.requestID, "method", req.Method,
			"action", r.action, "taskId", r.taskID, "operationId", r.operationID, "status", r.status, "duration", time.Since(started))
	})
}

// A revision has meaning only within its generation. Never accept half a validator.
func parseSnapshotQuery(raw string, history bool) (snapshotQuery, bool) {
	q := snapshotQuery{history: history}
	params, err := url.ParseQuery(raw)
	if err != nil {
		return q, false
	}
	for _, values := range params {
		if len(values) != 1 || values[0] == "" {
			return q, false
		}
	}
	if !history {
		if len(params) == 0 {
			return q, true
		}
		if params.Get("view") != "dashboard" {
			return q, false
		}
		q.dashboard = true
		params.Del("view")
		if len(params) == 0 {
			return q, true
		}
	}
	var ok bool
	q.generation, ok = apiUUID(params.Get("generation"))
	if !ok {
		return q, false
	}
	params.Del("generation")
	if history && len(params) == 0 {
		return q, true
	}
	key := "since"
	if history {
		key = "before"
	}
	value := params.Get(key)
	n, err := strconv.ParseInt(value, 10, 64)
	if len(params) != 1 || err != nil || n < 0 || strconv.FormatInt(n, 10) != value {
		return q, false
	}
	if history {
		q.before = n
		return q, n > 0
	}
	q.since = value
	return q, true
}

func apiUUID(value string) (string, bool) {
	if len(value) != 36 {
		return "", false
	}
	id, err := uuid.Parse(value)
	if err != nil {
		return "", false
	}
	return id.String(), true
}

func (r *apiRequest) headerUUID(name string) (string, bool) {
	values := r.request.Header.Values(name)
	if len(values) != 1 {
		return "", false
	}
	return apiUUID(values[0])
}

func (r *apiRequest) commandHeaders() (key, generation string, ok bool) {
	key, ok = r.headerUUID("Idempotency-Key")
	if !ok {
		r.fail(http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be a UUID")
		return
	}
	generation, ok = r.headerUUID("X-Cluster-Generation")
	if !ok {
		r.fail(http.StatusBadRequest, "INVALID_GENERATION", "X-Cluster-Generation must be a UUID")
	}
	return
}

type apiField struct {
	name   string
	target any
}

func (r *apiRequest) readObject(fields ...apiField) bool {
	mediaType, _, err := mime.ParseMediaType(r.request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		r.fail(http.StatusUnsupportedMediaType, "UNSUPPORTED_MEDIA_TYPE", "Content-Type must be application/json")
		return false
	}
	body, err := io.ReadAll(http.MaxBytesReader(r.ResponseWriter, r.request.Body, apiBodyLimit))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		r.fail(http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE", "Request body exceeds 8 KiB")
		return false
	}
	if err != nil || !utf8.Valid(body) || !decodeAPIObject(body, fields) {
		r.fail(http.StatusBadRequest, "INVALID_JSON", "Expected one JSON object with valid fields")
		return false
	}
	return true
}

func decodeAPIObject(body []byte, fields []apiField) bool {
	dec := json.NewDecoder(bytes.NewReader(body))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return false
	}
	for dec.More() {
		name, err := dec.Token()
		if err != nil {
			return false
		}
		var target any
		for i := range fields {
			if fields[i].name == name {
				target, fields[i].target = fields[i].target, nil // also rejects duplicate members
				break
			}
		}
		if target == nil || dec.Decode(target) != nil {
			return false
		}
	}
	if token, err := dec.Token(); err != nil || token != json.Delim('}') {
		return false
	}
	_, err := dec.Token()
	return err == io.EOF
}

func (r *apiRequest) storeError(err error, write bool) {
	switch {
	case errors.Is(err, errKey):
		r.fail(http.StatusConflict, "KEY_REUSED", "Idempotency-Key was already used for a different request")
	case errors.Is(err, errGeneration):
		r.fail(http.StatusConflict, "GENERATION_MISMATCH", "Cluster generation changed; refresh and reconfirm the action")
	case errors.Is(err, errInvalidResult):
		r.logError("API store failure", err)
		r.fail(http.StatusInternalServerError, "INTERNAL_ERROR", "Internal server error")
	default:
		r.logError("API store failure", err)
		message := "Database is unavailable"
		if write {
			message = "Could not confirm acceptance; retry with the same Idempotency-Key and request"
		}
		r.fail(http.StatusServiceUnavailable, "STORE_UNAVAILABLE", message)
	}
}

func (r *apiRequest) accept(store apiStore, key, generation, kind string, payload []byte) {
	op, err := store.accept(r.request.Context(), key, generation, kind, payload)
	if err != nil {
		r.storeError(err, true)
		return
	}

	r.operationID = op.ID
	if op.State == "PENDING" {
		op = r.awaitOperation(store, op)
	}
	if op.State == "PENDING" {
		r.Header().Set("Location", apiOperationURL+op.ID)
		r.json(http.StatusAccepted, op)
		return
	}
	r.rawJSON(op.Result.StatusCode, op.Result.Body)
}

func (r *apiRequest) awaitOperation(store apiStore, pending Operation) Operation {
	ctx, cancel := context.WithTimeout(r.request.Context(), apiWaitBudget)
	defer cancel()
	ticker := time.NewTicker(apiPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return pending
		case <-ticker.C:
			op, err := store.operation(ctx, pending.ID)
			if err != nil {
				if ctx.Err() == nil {
					r.logError("poll accepted operation", err)
				}
				return pending
			}
			if op.State != "PENDING" {
				return op
			}
		}
	}
}
