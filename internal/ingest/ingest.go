package ingest

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sectersion/skynet/internal/auth"
	"github.com/sectersion/skynet/internal/blob"
	"github.com/sectersion/skynet/internal/normalize"
	"github.com/sectersion/skynet/internal/store"
)

// Handler serves the single write endpoint. Nothing else in the system writes
// records, so authentication, idempotency, and normalization all live here.
type Handler struct {
	Store    *store.Store
	Blobs    *blob.Store
	Norm     *normalize.Registry
	Secret   string
	MaxBytes int64
}

type request struct {
	Source  string          `json:"source"`
	RunID   string          `json:"run_id"`
	Cursor  json.RawMessage `json:"cursor"`
	Records []recordBody    `json:"records"`
}

type recordBody struct {
	ExternalID string `json:"external_id"`
	Kind       string `json:"kind"`
	FetchedAt  string `json:"fetched_at"`
	MediaType  string `json:"media_type"`
	Body       string `json:"body"`
}

type response struct {
	Accepted     int `json:"accepted"`
	Duplicates   int `json:"duplicates"`
	Observations int `json:"observations"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	limit := h.MaxBytes
	if limit == 0 {
		limit = 16 << 20
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, limit))
	if err != nil {
		writeError(w, http.StatusBadRequest, "read body")
		return
	}

	var req request
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json")
		return
	}
	if req.Source == "" {
		writeError(w, http.StatusBadRequest, "source required")
		return
	}

	if err := h.authorize(r, req); err != nil {
		writeError(w, http.StatusUnauthorized, err.Error())
		return
	}

	batch := store.IngestBatch{
		SourceID:  req.Source,
		RunID:     req.RunID,
		Cursor:    req.Cursor,
		Records:   make([]store.RawRecord, 0, len(req.Records)),
		FollowUps: scheduleFollowUps,
	}
	for i, rec := range req.Records {
		if rec.ExternalID == "" || rec.Kind == "" {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("record %d needs external_id and kind", i))
			return
		}
		raw, err := base64.StdEncoding.DecodeString(rec.Body)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("record %d body is not base64", i))
			return
		}
		fetched := time.Now().UTC()
		if rec.FetchedAt != "" {
			if parsed, err := time.Parse(time.RFC3339, rec.FetchedAt); err == nil {
				fetched = parsed.UTC()
			}
		}
		batch.Records = append(batch.Records, store.RawRecord{
			ExternalID: rec.ExternalID,
			Kind:       rec.Kind,
			FetchedAt:  fetched,
			MediaType:  rec.MediaType,
			Body:       raw,
		})
	}

	res, err := h.Store.Ingest(r.Context(), h.Blobs, batch, h.Norm)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, response{
		Accepted:     res.Accepted,
		Duplicates:   res.Duplicates,
		Observations: res.Observations,
	})
}

// authorize accepts either a static source token (hash compared) or a per-run token
// bound to this source, which is what the worker hands to a connector.
func (h *Handler) authorize(r *http.Request, req request) error {
	header := r.Header.Get("Authorization")
	token := strings.TrimPrefix(header, "Bearer ")
	if token == "" || token == header {
		return errors.New("missing bearer token")
	}
	if strings.HasPrefix(token, "r1.") {
		sourceID, _, ok := auth.ParseRunToken(h.Secret, token)
		if !ok {
			return errors.New("invalid run token")
		}
		if sourceID != req.Source {
			return errors.New("run token is scoped to another source")
		}
		return nil
	}
	src, err := h.Store.SourceByID(r.Context(), req.Source)
	if err != nil {
		return errors.New("unknown source")
	}
	if subtle.ConstantTimeCompare([]byte(store.HashToken(token)), []byte(src.TokenHash)) != 1 {
		return errors.New("invalid token")
	}
	return nil
}

// scheduleFollowUps enqueues the work a record implies inside the ingest
// transaction: a page fetch schedules a diff, so the job cannot exist without the
// snapshot it operates on, and cannot be lost if the process dies right after.
func scheduleFollowUps(ctx context.Context, tx pgx.Tx, rec store.RawRecord, recordID int64) error {
	if rec.Kind != "web.page" {
		return nil
	}
	payload, err := json.Marshal(map[string]any{"record_id": recordID})
	if err != nil {
		return err
	}
	return store.EnqueueTx(ctx, tx, "diff.page", nil,
		fmt.Sprintf("diff:%d", recordID), 10, payload)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
