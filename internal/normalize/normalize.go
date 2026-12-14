package normalize

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/sectersion/skynet/internal/store"
	"github.com/sectersion/skynet/internal/web"
)

// Versioned normalizers. A record is always normalized by exactly one version, and
// replay writes new observations under a new version instead of mutating old ones.
type Registry struct {
	byKind map[string]handler
}

type handler struct {
	version int
	fn      func(store.RawRecord) ([]store.Observation, error)
}

func NewRegistry() *Registry {
	r := &Registry{byKind: map[string]handler{}}
	r.register("git.refchange", 1, normalizeRefChange)
	r.register("git.commits", 1, normalizeCommits)
	r.register("git.depchange", 1, normalizeDepChange)
	r.register("web.page", 1, normalizeWebPage)
	return r
}

func (r *Registry) register(kind string, version int, fn func(store.RawRecord) ([]store.Observation, error)) {
	r.byKind[kind] = handler{version: version, fn: fn}
}

func (r *Registry) Version(kind string) int {
	if h, ok := r.byKind[kind]; ok {
		return h.version
	}
	return 0
}

func (r *Registry) Normalize(rec store.RawRecord) ([]store.Observation, error) {
	h, ok := r.byKind[rec.Kind]
	if !ok {
		return nil, fmt.Errorf("no normalizer for kind %q", rec.Kind)
	}
	return h.fn(rec)
}

func repoRef(repo string) store.EntityRef {
	return store.EntityRef{
		Kind:        "repo",
		Scheme:      "git.repo",
		Value:       repo,
		Strength:    "strong",
		DisplayName: repo,
	}
}

func personRef(name, email string) store.EntityRef {
	return store.EntityRef{
		Kind:        "person",
		Scheme:      "email",
		Value:       email,
		Strength:    "strong",
		DisplayName: name,
	}
}

type refChangeRecord struct {
	Repo      string `json:"repo"`
	FetchedAt string `json:"fetched_at"`
	Changes   []struct {
		Ref    string `json:"ref"`
		Before string `json:"before"`
		After  string `json:"after"`
		Action string `json:"action"`
	} `json:"changes"`
}

func normalizeRefChange(rec store.RawRecord) ([]store.Observation, error) {
	var body refChangeRecord
	if err := json.Unmarshal(rec.Body, &body); err != nil {
		return nil, fmt.Errorf("git.refchange body: %w", err)
	}
	at := rec.FetchedAt
	if body.FetchedAt != "" {
		if parsed, err := time.Parse(time.RFC3339, body.FetchedAt); err == nil {
			at = parsed
		}
	}
	var out []store.Observation
	for _, ch := range body.Changes {
		payload, err := json.Marshal(map[string]any{
			"repo":   body.Repo,
			"ref":    ch.Ref,
			"before": ch.Before,
			"after":  ch.After,
			"action": ch.Action,
		})
		if err != nil {
			return nil, err
		}
		out = append(out, store.Observation{
			Entity:     repoRef(body.Repo),
			Kind:       "repo.ref_changed",
			ObservedAt: at,
			Payload:    payload,
			Confidence: 1.0,
		})
		if ch.Action == "rewritten" {
			out = append(out, store.Observation{
				Entity:     repoRef(body.Repo),
				Kind:       "repo.history_rewritten",
				ObservedAt: at,
				Payload:    payload,
				Confidence: 1.0,
			})
		}
	}
	return out, nil
}

type commitsRecord struct {
	Repo    string `json:"repo"`
	Commits []struct {
		SHA         string `json:"sha"`
		AuthorName  string `json:"author_name"`
		AuthorEmail string `json:"author_email"`
		AuthoredAt  string `json:"authored_at"`
		Message     string `json:"message"`
		Files       []struct {
			Path   string `json:"path"`
			Status string `json:"status"`
		} `json:"files"`
	} `json:"commits"`
}

func normalizeCommits(rec store.RawRecord) ([]store.Observation, error) {
	var body commitsRecord
	if err := json.Unmarshal(rec.Body, &body); err != nil {
		return nil, fmt.Errorf("git.commits body: %w", err)
	}
	var out []store.Observation
	for _, c := range body.Commits {
		at := rec.FetchedAt
		if c.AuthoredAt != "" {
			if parsed, err := time.Parse(time.RFC3339, c.AuthoredAt); err == nil {
				at = parsed
			}
		}
		paths := make([]string, 0, len(c.Files))
		for _, f := range c.Files {
			paths = append(paths, f.Path)
		}
		personPayload, err := json.Marshal(map[string]any{
			"repo":          body.Repo,
			"sha":           c.SHA,
			"message":       c.Message,
			"files_changed": len(c.Files),
			"files":         paths,
			"authored_at":   at.UTC().Format(time.RFC3339),
		})
		if err != nil {
			return nil, err
		}
		if c.AuthorEmail != "" {
			out = append(out, store.Observation{
				Entity:     personRef(c.AuthorName, c.AuthorEmail),
				Kind:       "person.committed",
				ObservedAt: at,
				Payload:    personPayload,
				Confidence: 1.0,
			})
		}
		repoPayload, err := json.Marshal(map[string]any{
			"sha":           c.SHA,
			"author_name":   c.AuthorName,
			"author_email":  c.AuthorEmail,
			"message":       c.Message,
			"files_changed": len(c.Files),
		})
		if err != nil {
			return nil, err
		}
		out = append(out, store.Observation{
			Entity:     repoRef(body.Repo),
			Kind:       "repo.commit",
			ObservedAt: at,
			Payload:    repoPayload,
			Confidence: 1.0,
		})
	}
	return out, nil
}

func pageRef(url, title string) store.EntityRef {
	display := title
	if display == "" {
		display = url
	}
	return store.EntityRef{
		Kind:        "page",
		Scheme:      "page.url",
		Value:       url,
		Strength:    "strong",
		DisplayName: display,
	}
}

// normalizeWebPage registers the page and reports the fetch. The diff itself is not
// the normalizer's job: it needs the previous snapshot, so it runs as a queued step
// the ingest transaction schedules (web.Processor).
func normalizeWebPage(rec store.RawRecord) ([]store.Observation, error) {
	snap, err := web.Decode(rec.Body)
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(map[string]any{
		"url":    snap.URL,
		"title":  snap.Title,
		"status": snap.Status,
		"blocks": len(snap.Blocks),
		"hash":   snap.StructureHash,
	})
	if err != nil {
		return nil, err
	}
	at := rec.FetchedAt
	if snap.FetchedAt != "" {
		if parsed, err := time.Parse(time.RFC3339, snap.FetchedAt); err == nil {
			at = parsed
		}
	}
	return []store.Observation{{
		Entity:     pageRef(snap.URL, snap.Title),
		Kind:       "page.fetched",
		ObservedAt: at,
		Payload:    payload,
		Confidence: 1.0,
	}}, nil
}

type depChangeRecord struct {
	Repo    string `json:"repo"`
	Changes []struct {
		Manifest string   `json:"manifest"`
		Added    []string `json:"added"`
		Removed  []string `json:"removed"`
	} `json:"changes"`
}

func normalizeDepChange(rec store.RawRecord) ([]store.Observation, error) {
	var body depChangeRecord
	if err := json.Unmarshal(rec.Body, &body); err != nil {
		return nil, fmt.Errorf("git.depchange body: %w", err)
	}
	var out []store.Observation
	for _, ch := range body.Changes {
		payload, err := json.Marshal(map[string]any{
			"repo":     body.Repo,
			"manifest": ch.Manifest,
			"added":    ch.Added,
			"removed":  ch.Removed,
		})
		if err != nil {
			return nil, err
		}
		out = append(out, store.Observation{
			Entity:     repoRef(body.Repo),
			Kind:       "repo.dependency_changed",
			ObservedAt: rec.FetchedAt,
			Payload:    payload,
			Confidence: 1.0,
		})
	}
	return out, nil
}
