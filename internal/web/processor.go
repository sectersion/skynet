package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/sectersion/skynet/internal/blob"
	"github.com/sectersion/skynet/internal/store"
)

// DiffObservationVersion labels observations produced by the differ, so a future
// change to the algorithm can replay without touching what came before.
const DiffObservationVersion = 100

// Processor turns a stored web.page record into a snapshot and, when a previous
// snapshot exists, a change set.
type Processor struct {
	Store *store.Store
	Blobs *blob.Store
}

type Result struct {
	URL        string
	Baseline   bool
	SnapshotID int64
	ChangeSet  *ChangeSet
}

// ProcessRecord is idempotent: re-running it finds the snapshot already present and
// the change set already written, and reports no work.
func (p *Processor) ProcessRecord(ctx context.Context, recordID int64) (Result, error) {
	var res Result

	rec, err := p.Store.RecordByID(ctx, recordID)
	if err != nil {
		return res, err
	}
	if rec.Kind != "web.page" {
		return res, fmt.Errorf("record %d is %s, not web.page", recordID, rec.Kind)
	}
	body, err := p.Blobs.Get(ctx, rec.BlobPath, rec.ContentHash)
	if err != nil {
		return res, fmt.Errorf("read archived body: %w", err)
	}
	snap, err := Decode(body)
	if err != nil {
		return res, err
	}
	res.URL = snap.URL

	entityID, err := p.Store.EntityByPageURL(ctx, snap.URL)
	if err != nil {
		return res, fmt.Errorf("page entity for %s: %w", snap.URL, err)
	}

	blocksJSON, err := json.Marshal(snap.Blocks)
	if err != nil {
		return res, err
	}
	assetsJSON, err := json.Marshal(snap.Assets)
	if err != nil {
		return res, err
	}

	snapshotID, created, err := p.Store.SaveSnapshot(ctx, entityID, recordID, rec.FetchedAt,
		snap.StructureHash, len(snap.Blocks), blocksJSON, assetsJSON)
	if err != nil {
		return res, err
	}
	res.SnapshotID = snapshotID
	if !created {
		return res, nil // already handled
	}

	prev, prevErr := p.Store.PreviousSnapshot(ctx, entityID, recordID)
	if errors.Is(prevErr, store.ErrNotFound) {
		res.Baseline = true
		return res, p.Store.AddObservation(ctx, rec.SourceID, recordID, entityID,
			"page.baseline", rec.FetchedAt,
			mustJSON(map[string]any{"url": snap.URL, "title": snap.Title, "blocks": len(snap.Blocks)}),
			1.0, DiffObservationVersion)
	}
	if prevErr != nil {
		return res, prevErr
	}

	var prevSnap Snapshot
	if err := json.Unmarshal(prev.Blocks, &prevSnap.Blocks); err != nil {
		return res, fmt.Errorf("decode previous blocks: %w", err)
	}
	prevSnap.URL = snap.URL

	change := Diff(prevSnap, snap)
	if len(change.Units) == 0 {
		return res, nil
	}
	res.ChangeSet = &change

	csJSON, err := json.Marshal(change.Units)
	if err != nil {
		return res, err
	}
	fromID := prev.ID
	if _, err := p.Store.SaveChangeSet(ctx, entityID, &fromID, snapshotID, csJSON, change.Significance, change.Summary); err != nil {
		return res, err
	}

	payload := mustJSON(map[string]any{
		"url":          snap.URL,
		"title":        snap.Title,
		"summary":      change.Summary,
		"significance": change.Significance,
		"counts":       change.Counts,
		"units":        topUnits(change.Units, 10),
	})
	return res, p.Store.AddObservation(ctx, rec.SourceID, recordID, entityID,
		"page.changed", rec.FetchedAt, payload, change.Significance, DiffObservationVersion)
}

// topUnits keeps the heaviest units for the observation payload, so the stored
// fact stays readable while the full set lives in change_set.units.
func topUnits(units []Unit, n int) []Unit {
	if len(units) <= n {
		return units
	}
	out := make([]Unit, n)
	copy(out, units[:n])
	return out
}

func mustJSON(v any) []byte {
	out, err := json.Marshal(v)
	if err != nil {
		return []byte("{}")
	}
	return out
}

// ObservedAt is exposed for tests that need a stable timestamp.
var _ = time.RFC3339
