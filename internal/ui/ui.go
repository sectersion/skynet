// Package ui is the server-rendered face of skynet: what collection is doing, what
// changed, and what is known about one entity. No framework, no client state, one
// read-only view of the same Postgres the collectors write to.
package ui

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"html/template"
	"io/fs"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/sectersion/skynet/internal/store"
	"github.com/sectersion/skynet/internal/web"
)

//go:embed templates/*.html
var templateFS embed.FS

//go:embed static
var staticFS embed.FS

type Server struct {
	store *store.Store
	tmpl  *template.Template
}

func New(s *store.Store) (*Server, error) {
	funcs := template.FuncMap{
		"ago":      ago,
		"when":     when,
		"pct":      func(f float32) string { return fmt.Sprintf("%.2f", f) },
		"short":    short,
		"trim":     trim,
		"hasUnits": func(u []web.Unit) bool { return len(u) > 0 },
		"num":      num,
		"duration": duration,
		"fact":     fact,
		"plural":   plural,
	}
	tmpl, err := template.New("").Funcs(funcs).ParseFS(templateFS, "templates/*.html")
	if err != nil {
		return nil, err
	}
	return &Server{store: s, tmpl: tmpl}, nil
}

func (s *Server) Mount(mux *http.ServeMux) {
	static, _ := fs.Sub(staticFS, "static")
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServer(http.FS(static))))

	mux.HandleFunc("GET /", s.dashboard)
	mux.HandleFunc("GET /changes", s.changesPage)
	mux.HandleFunc("GET /changes/{id}", s.changePage)
	mux.HandleFunc("GET /entities", s.entitiesPage)
	mux.HandleFunc("GET /entities/{id}", s.entityPage)
	mux.HandleFunc("GET /sources/{id}", s.sourcePage)
}

type page struct {
	Title string
	Now   time.Time
	Nav   string
	Theme string
}

// themeFor lets a page be pinned to light or dark (?theme=dark) so screenshots and
// shared links are reproducible; otherwise the OS preference decides.
func themeFor(r *http.Request) string {
	switch r.URL.Query().Get("theme") {
	case "dark", "light":
		return r.URL.Query().Get("theme")
	}
	return ""
}

func (s *Server) render(w http.ResponseWriter, name string, data any) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := s.tmpl.ExecuteTemplate(w, name, data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// ---- dashboard -------------------------------------------------------------

type sourceRow struct {
	ID           string
	Connector    string
	Status       string
	Records      int64
	RecordsToday int64
	LastRun      *time.Time
	CursorAt     *time.Time
	LastError    *string
	CursorAge    string
}

type changeRow struct {
	ID           int64
	DetectedAt   time.Time
	Significance float32
	Summary      string
	Name         string
	Kind         string
	Units        []web.Unit
}

type obsRow struct {
	Kind       string
	ObservedAt time.Time
	Name       string
	EntityKind string
	EntityID   int64
	Snippet    string
}

type dashboardData struct {
	page
	Sources      []sourceRow
	Changes      []changeRow
	Recent       []obsRow
	Records      int64
	Observations int64
	ChangeSets   int64
	Entities     int64
	Queued       int64
	Running      int64
	Failed       int64
}

func (s *Server) dashboard(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	data := dashboardData{page: page{Title: "Overview", Now: time.Now().UTC(), Nav: "overview", Theme: themeFor(r)}}

	rows, err := s.store.Pool.Query(ctx, `
		select s.id, s.connector, s.status,
		       (select count(*) from record r where r.source_id = s.id),
		       (select count(*) from record r where r.source_id = s.id and r.created_at > now() - interval '1 day'),
		       s.last_run_at,
		       (select max(updated_at) from cursor_state c where c.source_id = s.id),
		       (select ru.error from run ru where ru.source_id = s.id order by ru.started_at desc limit 1)
		from source s order by s.id`)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	for rows.Next() {
		var row sourceRow
		if err := rows.Scan(&row.ID, &row.Connector, &row.Status, &row.Records, &row.RecordsToday,
			&row.LastRun, &row.CursorAt, &row.LastError); err != nil {
			rows.Close()
			http.Error(w, err.Error(), 500)
			return
		}
		if row.CursorAt != nil {
			row.CursorAge = ago(*row.CursorAt)
		}
		data.Sources = append(data.Sources, row)
	}
	rows.Close()

	data.Changes = s.loadChanges(ctx, 8)
	data.Recent = s.loadObservations(ctx, 20)

	_ = s.store.Pool.QueryRow(ctx, `
		select (select count(*) from record), (select count(*) from observation),
		       (select count(*) from change_set), (select count(*) from entity),
		       (select count(*) from job where state = 'queued'),
		       (select count(*) from job where state = 'running'),
		       (select count(*) from job where state = 'failed')`).
		Scan(&data.Records, &data.Observations, &data.ChangeSets, &data.Entities,
			&data.Queued, &data.Running, &data.Failed)

	s.render(w, "dashboard", data)
}

func (s *Server) loadChanges(ctx context.Context, limit int) []changeRow {
	rows, err := s.store.Pool.Query(ctx, `
		select c.id, c.detected_at, c.significance, c.summary, e.canonical_name, e.kind, c.units
		from change_set c join entity e on e.id = c.entity_id
		order by c.detected_at desc limit $1`, limit)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []changeRow
	for rows.Next() {
		var row changeRow
		var units []byte
		if err := rows.Scan(&row.ID, &row.DetectedAt, &row.Significance, &row.Summary,
			&row.Name, &row.Kind, &units); err != nil {
			return nil
		}
		_ = json.Unmarshal(units, &row.Units)
		out = append(out, row)
	}
	return out
}

func (s *Server) loadObservations(ctx context.Context, limit int) []obsRow {
	rows, err := s.store.Pool.Query(ctx, `
		select o.kind, o.observed_at, e.canonical_name, e.kind, e.id, o.payload::text
		from observation o join entity e on e.id = o.entity_id
		order by o.observed_at desc limit $1`, limit)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []obsRow
	for rows.Next() {
		var row obsRow
		var payload string
		if err := rows.Scan(&row.Kind, &row.ObservedAt, &row.Name, &row.EntityKind, &row.EntityID, &payload); err != nil {
			return nil
		}
		row.Snippet = fact(payload)
		out = append(out, row)
	}
	return out
}

// ---- change feed -----------------------------------------------------------

type changesData struct {
	page
	Changes []changeRow
}

func (s *Server) changesPage(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}
	s.render(w, "changes", changesData{
		page:    page{Title: "Change feed", Now: time.Now().UTC(), Nav: "changes", Theme: themeFor(r)},
		Changes: s.loadChanges(r.Context(), limit),
	})
}

type changeData struct {
	page
	Change changeRow
}

func (s *Server) changePage(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	ctx := r.Context()
	var row changeRow
	var units []byte
	err = s.store.Pool.QueryRow(ctx, `
		select c.id, c.detected_at, c.significance, c.summary, e.canonical_name, e.kind, c.units
		from change_set c join entity e on e.id = c.entity_id where c.id = $1`, id).
		Scan(&row.ID, &row.DetectedAt, &row.Significance, &row.Summary, &row.Name, &row.Kind, &units)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	_ = json.Unmarshal(units, &row.Units)
	s.render(w, "change", changeData{
		page:   page{Title: "Change " + strconv.FormatInt(id, 10), Now: time.Now().UTC(), Nav: "changes", Theme: themeFor(r)},
		Change: row,
	})
}

// ---- entities --------------------------------------------------------------

type entityRow struct {
	ID       int64
	Kind     string
	Name     string
	Count    int64
	LastSeen *time.Time
	Aliases  int64
}

type entitiesData struct {
	page
	Entities []entityRow
}

func (s *Server) entitiesPage(w http.ResponseWriter, r *http.Request) {
	rows, err := s.store.Pool.Query(r.Context(), `
		select e.id, e.kind, e.canonical_name,
		       (select count(*) from observation o where o.entity_id = e.id),
		       (select max(o.observed_at) from observation o where o.entity_id = e.id),
		       (select count(*) from identifier i where i.entity_id = e.id)
		from entity e
		order by (select count(*) from observation o where o.entity_id = e.id) desc, e.canonical_name
		limit 100`)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	defer rows.Close()
	data := entitiesData{page: page{Title: "Entities", Now: time.Now().UTC(), Nav: "entities", Theme: themeFor(r)}}
	for rows.Next() {
		var row entityRow
		if err := rows.Scan(&row.ID, &row.Kind, &row.Name, &row.Count, &row.LastSeen, &row.Aliases); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		data.Entities = append(data.Entities, row)
	}
	s.render(w, "entities", data)
}

type identifierRow struct {
	Scheme string
	Value  string
}

type entityData struct {
	page
	Entity      entityRow
	Identifiers []identifierRow
	Recent      []obsRow
	Changes     []changeRow
}

func (s *Server) entityPage(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	ctx := r.Context()
	var data entityData
	err = s.store.Pool.QueryRow(ctx, `
		select e.id, e.kind, e.canonical_name,
		       (select count(*) from observation o where o.entity_id = e.id),
		       (select max(o.observed_at) from observation o where o.entity_id = e.id)
		from entity e where e.id = $1`, id).
		Scan(&data.Entity.ID, &data.Entity.Kind, &data.Entity.Name, &data.Entity.Count, &data.Entity.LastSeen)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	data.page = page{Title: data.Entity.Name, Now: time.Now().UTC(), Nav: "entities", Theme: themeFor(r)}

	rows, err := s.store.Pool.Query(ctx,
		`select scheme, value from identifier where entity_id = $1 order by scheme`, id)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	for rows.Next() {
		var i identifierRow
		if err := rows.Scan(&i.Scheme, &i.Value); err != nil {
			rows.Close()
			http.Error(w, err.Error(), 500)
			return
		}
		data.Identifiers = append(data.Identifiers, i)
	}
	rows.Close()

	obs, err := s.store.Pool.Query(ctx, `
		select o.kind, o.observed_at, e.canonical_name, e.kind, e.id, o.payload::text
		from observation o join entity e on e.id = o.entity_id
		where o.entity_id = $1 order by o.observed_at desc limit 100`, id)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	for obs.Next() {
		var row obsRow
		var payload string
		if err := obs.Scan(&row.Kind, &row.ObservedAt, &row.Name, &row.EntityKind, &row.EntityID, &payload); err != nil {
			obs.Close()
			http.Error(w, err.Error(), 500)
			return
		}
		row.Snippet = fact(payload)
		data.Recent = append(data.Recent, row)
	}
	obs.Close()

	changes, err := s.store.Pool.Query(ctx, `
		select c.id, c.detected_at, c.significance, c.summary, e.canonical_name, e.kind, c.units
		from change_set c join entity e on e.id = c.entity_id
		where c.entity_id = $1 order by c.detected_at desc limit 10`, id)
	if err == nil {
		for changes.Next() {
			var row changeRow
			var units []byte
			if err := changes.Scan(&row.ID, &row.DetectedAt, &row.Significance, &row.Summary,
				&row.Name, &row.Kind, &units); err != nil {
				break
			}
			_ = json.Unmarshal(units, &row.Units)
			data.Changes = append(data.Changes, row)
		}
		changes.Close()
	}

	s.render(w, "entity", data)
}

// ---- source detail ---------------------------------------------------------

type runRow struct {
	ID         string
	StartedAt  time.Time
	FinishedAt *time.Time
	Stats      string
	Error      *string
}

type sourceData struct {
	page
	Source sourceRow
	Runs   []runRow
}

func (s *Server) sourcePage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ctx := r.Context()
	var data sourceData
	err := s.store.Pool.QueryRow(ctx, `
		select s.id, s.connector, s.status,
		       (select count(*) from record r where r.source_id = s.id),
		       (select count(*) from record r where r.source_id = s.id and r.created_at > now() - interval '1 day'),
		       s.last_run_at,
		       (select max(updated_at) from cursor_state c where c.source_id = s.id),
		       (select ru.error from run ru where ru.source_id = s.id order by ru.started_at desc limit 1)
		from source s where s.id = $1`, id).
		Scan(&data.Source.ID, &data.Source.Connector, &data.Source.Status, &data.Source.Records,
			&data.Source.RecordsToday, &data.Source.LastRun, &data.Source.CursorAt, &data.Source.LastError)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	if data.Source.CursorAt != nil {
		data.Source.CursorAge = ago(*data.Source.CursorAt)
	}
	data.page = page{Title: id, Now: time.Now().UTC(), Nav: "overview", Theme: themeFor(r)}

	rows, err := s.store.Pool.Query(ctx, `
		select id, started_at, finished_at, stats::text, error
		from run where source_id = $1 order by started_at desc limit 25`, id)
	if err == nil {
		for rows.Next() {
			var run runRow
			if err := rows.Scan(&run.ID, &run.StartedAt, &run.FinishedAt, &run.Stats, &run.Error); err != nil {
				break
			}
			run.Stats = trim(run.Stats, 240)
			data.Runs = append(data.Runs, run)
		}
		rows.Close()
	}
	s.render(w, "source", data)
}

// ---- helpers ---------------------------------------------------------------

func ago(t time.Time) string {
	d := time.Since(t)
	switch {
	case d < 0:
		return "just now"
	case d < time.Minute:
		return fmt.Sprintf("%ds ago", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd ago", int(d.Hours()/24))
	}
}

func when(t time.Time) string { return t.UTC().Format("2006-01-02 15:04") }

// fact renders an observation payload as readable key/value pairs instead of raw
// JSON, so the table reads like facts rather than a dump.
func fact(payload string) string {
	var obj map[string]any
	if err := json.Unmarshal([]byte(payload), &obj); err != nil {
		return trim(payload, 160)
	}
	preferred := []string{"message", "summary", "url", "repo", "sha", "ref", "action", "title"}
	parts := make([]string, 0, 3)
	for _, key := range preferred {
		if len(parts) >= 3 {
			break
		}
		v, ok := obj[key]
		if !ok {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s %v", key, v))
	}
	if len(parts) == 0 {
		for key, v := range obj {
			if len(parts) >= 3 {
				break
			}
			parts = append(parts, fmt.Sprintf("%s %v", key, v))
		}
	}
	return trim(strings.Join(parts, " · "), 180)
}

func plural(n int64, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func duration(start time.Time, end *time.Time) string {
	if end == nil {
		return "running"
	}
	d := end.Sub(start)
	switch {
	case d < time.Second:
		return "<1s"
	case d < time.Minute:
		return fmt.Sprintf("%.1fs", d.Seconds())
	default:
		return fmt.Sprintf("%dm%02ds", int(d.Minutes()), int(d.Seconds())%60)
	}
}

func num(n int64) string {
	s := strconv.FormatInt(n, 10)
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	var out []byte
	for i, ch := range []byte(s) {
		if i > 0 && (len(s)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, ch)
	}
	if neg {
		return "-" + string(out)
	}
	return string(out)
}

func short(s string) string {
	if len(s) <= 12 {
		return s
	}
	return s[:12]
}

func trim(s string, n int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
