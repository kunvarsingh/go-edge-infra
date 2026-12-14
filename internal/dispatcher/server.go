package dispatcher

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type ingestRequest struct {
	ID         string            `json:"id,omitempty"`
	EventType  string            `json:"event_type"`
	TargetURL  string            `json:"target_url"`
	Payload    json.RawMessage   `json:"payload"`
	Headers    map[string]string `json:"headers,omitempty"`
	Secret     string            `json:"secret,omitempty"`
	MaxRetries int               `json:"max_retries,omitempty"`
}

// NewHandler mounts all Webhook & Job Dispatcher HTTP endpoints and /playground.
func NewHandler(engine *Engine, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "webhook-dispatcher"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ready": true})
	})
	mux.Handle("GET /metrics", engine.metrics.Handler())
	mux.HandleFunc("GET /playground", servePlayground)

	mux.HandleFunc("POST /v1/events", func(w http.ResponseWriter, r *http.Request) {
		var req ingestRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			engine.mIngested.Inc("invalid")
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON payload"})
			return
		}
		job, errMsg := validateIngestRequest(req)
		if errMsg != "" {
			engine.mIngested.Inc("invalid")
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": errMsg})
			return
		}
		if err := engine.Enqueue(job); err != nil {
			status := http.StatusServiceUnavailable
			if errors.Is(err, ErrQueueFull) {
				status = http.StatusTooManyRequests
				w.Header().Set("Retry-After", "1")
			}
			writeJSON(w, status, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{
			"id":         job.ID,
			"status":     StatusQueued,
			"event_type": job.EventType,
			"target_url": job.TargetURL,
		})
	})

	mux.HandleFunc("POST /v1/events/batch", func(w http.ResponseWriter, r *http.Request) {
		var reqs []ingestRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20)).Decode(&reqs); err != nil {
			engine.mIngested.Inc("invalid")
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON batch array"})
			return
		}
		if len(reqs) == 0 || len(reqs) > 1000 {
			engine.mIngested.Inc("invalid")
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "batch size must be between 1 and 1000"})
			return
		}
		accepted := make([]string, 0, len(reqs))
		rejected := 0
		for _, req := range reqs {
			job, errMsg := validateIngestRequest(req)
			if errMsg != "" {
				rejected++
				continue
			}
			if err := engine.Enqueue(job); err != nil {
				rejected++
				continue
			}
			accepted = append(accepted, job.ID)
		}
		writeJSON(w, http.StatusAccepted, map[string]any{
			"accepted": len(accepted),
			"rejected": rejected,
			"ids":      accepted,
		})
	})

	mux.HandleFunc("GET /v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		job, ok := engine.GetJob(id)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "job not found"})
			return
		}
		writeJSON(w, http.StatusOK, job)
	})

	mux.HandleFunc("GET /v1/dlq", func(w http.ResponseWriter, r *http.Request) {
		limit := 50
		if raw := r.URL.Query().Get("limit"); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 500 {
				limit = n
			}
		}
		entries := engine.dlq.List(limit)
		writeJSON(w, http.StatusOK, map[string]any{
			"count":   engine.dlq.Len(),
			"entries": entries,
		})
	})

	mux.HandleFunc("POST /v1/dlq/{id}/replay", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if err := engine.ReplayDLQ(id); err != nil {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"replayed": id})
	})

	mux.HandleFunc("POST /v1/dlq/replay-all", func(w http.ResponseWriter, _ *http.Request) {
		count, err := engine.ReplayAllDLQ()
		if err != nil {
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"replayed": count,
				"error":    err.Error(),
			})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"replayed": count})
	})

	mux.HandleFunc("GET /v1/breakers", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"breakers": engine.breakers.Snapshots()})
	})

	mux.HandleFunc("GET /v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, engine.Stats())
	})

	return loggingMiddleware(logger, mux)
}

func validateIngestRequest(req ingestRequest) (*Job, string) {
	if strings.TrimSpace(req.EventType) == "" {
		return nil, "event_type is required"
	}
	u, err := url.ParseRequestURI(req.TargetURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, "target_url must be a valid http or https URL"
	}
	payload := req.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	} else if !json.Valid(payload) {
		return nil, "payload must be valid JSON"
	}
	return &Job{
		ID:         req.ID,
		EventType:  req.EventType,
		TargetURL:  req.TargetURL,
		Payload:    payload,
		Headers:    req.Headers,
		Secret:     req.Secret,
		MaxRetries: req.MaxRetries,
	}, ""
}

func loggingMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/stats" || r.URL.Path == "/metrics" || r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		sw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		if logger != nil {
			logger.Info("http request",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", sw.status),
				slog.Duration("duration", time.Since(start)),
			)
		}
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
