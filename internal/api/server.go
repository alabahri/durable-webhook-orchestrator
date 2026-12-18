package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/alabahri/durable-webhook-orchestrator/internal/domain"
	"github.com/alabahri/durable-webhook-orchestrator/internal/observability"
	"github.com/alabahri/durable-webhook-orchestrator/internal/outbox"
	"github.com/alabahri/durable-webhook-orchestrator/internal/security"
)

type Server struct {
	store             outbox.Store
	metrics           *observability.Metrics
	allowLoopbackTest bool
	mux               *http.ServeMux
}

func NewServer(store outbox.Store, metrics *observability.Metrics, allowLoopbackTest bool) *Server {
	s := &Server{
		store:             store,
		metrics:           metrics,
		allowLoopbackTest: allowLoopbackTest,
		mux:               http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": "durable-webhook-orchestrator"})
	})
	s.mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(s.metrics.RenderPrometheusText()))
	})
	s.mux.HandleFunc("POST /v1/webhooks/enqueue", s.handleEnqueue)
	s.mux.HandleFunc("GET /v1/webhooks/{id}", s.handleGetEvent)
	s.mux.HandleFunc("GET /v1/dlq", s.handleListDLQ)
	s.mux.HandleFunc("POST /v1/dlq/{id}/replay", s.handleReplayDLQ)
}

type enqueueBody struct {
	IdempotencyKey string          `json:"idempotency_key"`
	TargetURL      string          `json:"target_url"`
	TenantID       string          `json:"tenant_id"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	MaxAttempts    int             `json:"max_attempts"`
}

func (s *Server) handleEnqueue(w http.ResponseWriter, r *http.Request) {
	var body enqueueBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if body.TargetURL == "" || body.EventType == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "target_url and event_type are required"})
		return
	}
	if err := security.ValidateTargetURL(body.TargetURL, s.allowLoopbackTest); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": domain.ErrInvalidTargetURL.Error(), "detail": err.Error()})
		return
	}
	payload := body.Payload
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	tenant := body.TenantID
	if tenant == "" {
		tenant = "default"
	}

	ev, replayed, err := s.store.Enqueue(domain.EnqueueRequest{
		IdempotencyKey: body.IdempotencyKey,
		TargetURL:      body.TargetURL,
		TenantID:       tenant,
		EventType:      body.EventType,
		Payload:        payload,
		MaxAttempts:    body.MaxAttempts,
	})
	if err != nil {
		if errors.Is(err, domain.ErrIdempotencyConflict) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	status := http.StatusAccepted
	if replayed {
		status = http.StatusOK
	} else {
		s.metrics.EnqueuedTotal.Add(1)
	}
	writeJSON(w, status, map[string]any{"replayed": replayed, "event": ev})
}

func (s *Server) handleGetEvent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ev, err := s.store.GetEvent(id)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"event": ev})
}

func (s *Server) handleListDLQ(w http.ResponseWriter, _ *http.Request) {
	dlq := s.store.ListDLQ()
	writeJSON(w, http.StatusOK, map[string]any{"count": len(dlq), "items": dlq})
}

func (s *Server) handleReplayDLQ(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ev, err := s.store.ReplayDLQ(id, time.Now())
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrNotFound):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		case errors.Is(err, domain.ErrNotDeadLettered):
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		default:
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"requeued": true, "event": ev})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
