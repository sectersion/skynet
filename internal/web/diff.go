// Package web turns two snapshots of the same page into a structured change set:
// units added, removed, modified, or moved, each with a weight, plus one
// significance score and a summary a human can read.
package web

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
)

// Block is one normalized region of a page. Anchor is structural, Hash covers the
// stable text and attributes, Role drives significance.
type Block struct {
	Anchor string `json:"anchor"`
	Tag    string `json:"tag"`
	Role   string `json:"role"`
	Hash   string `json:"hash"`
	Text   string `json:"text"`
}

// Snapshot is the connector's normalized view of one page fetch.
type Snapshot struct {
	URL           string  `json:"url"`
	FetchedAt     string  `json:"fetched_at"`
	Status        int     `json:"status"`
	ContentType   string  `json:"content_type"`
	BodyHash      string  `json:"body_hash"`
	Title         string  `json:"title"`
	StructureHash string  `json:"structure_hash"`
	Blocks        []Block `json:"blocks"`
	Assets        []Asset `json:"assets"`
}

type Asset struct {
	URL  string `json:"url"`
	Kind string `json:"kind"`
}

// Unit is one change in a change set.
type Unit struct {
	Type       string  `json:"type"` // added | removed | modified | moved
	Role       string  `json:"role"`
	Anchor     string  `json:"anchor"`
	FromAnchor string  `json:"from_anchor,omitempty"`
	Before     string  `json:"before,omitempty"`
	After      string  `json:"after,omitempty"`
	Weight     float64 `json:"weight"`
}

// ChangeSet is the diff between two snapshots.
type ChangeSet struct {
	Units        []Unit  `json:"units"`
	Significance float32 `json:"significance"`
	Summary      string  `json:"summary"`
	Counts       map[string]int
}

// RoleWeight is how much a change to this kind of region matters. Noise is zero:
// volatile regions never enter the diff at all.
func RoleWeight(role string) float64 {
	switch role {
	case "code":
		return 0.9
	case "heading":
		return 0.6
	case "media":
		return 0.4
	case "link":
		return 0.3
	case "text":
		return 0.15
	case "nav":
		return 0.05
	case "noise":
		return 0
	default:
		return 0.2
	}
}

const maxUnits = 200

// Diff compares two snapshots. Matching happens in three passes so a block that
// moved is reported as moved rather than as a delete plus an add.
func Diff(before, after Snapshot) ChangeSet {
	oldByAnchor := make(map[string]Block, len(before.Blocks))
	for _, b := range before.Blocks {
		oldByAnchor[b.Anchor] = b
	}
	newByAnchor := make(map[string]Block, len(after.Blocks))
	for _, b := range after.Blocks {
		newByAnchor[b.Anchor] = b
	}

	usedOld := map[string]bool{}
	units := make([]Unit, 0, 16)

	// Pass 1: same anchor, changed content.
	for _, nb := range after.Blocks {
		ob, ok := oldByAnchor[nb.Anchor]
		if !ok {
			continue
		}
		usedOld[nb.Anchor] = true
		if ob.Hash == nb.Hash {
			continue
		}
		if ob.Role == "noise" || nb.Role == "noise" {
			continue
		}
		units = append(units, Unit{
			Type:   "modified",
			Role:   nb.Role,
			Anchor: nb.Anchor,
			Before: excerpt(ob.Text),
			After:  excerpt(nb.Text),
			Weight: RoleWeight(nb.Role),
		})
	}

	// Pass 2: content that survived at a new anchor is a move, not an add+remove.
	movedNew := map[string]bool{}
	for _, nb := range after.Blocks {
		if _, ok := oldByAnchor[nb.Anchor]; ok {
			continue
		}
		if nb.Role == "noise" {
			continue
		}
		for _, ob := range before.Blocks {
			if usedOld[ob.Anchor] || ob.Hash != nb.Hash || ob.Role == "noise" {
				continue
			}
			if _, stillThere := newByAnchor[ob.Anchor]; stillThere {
				continue
			}
			usedOld[ob.Anchor] = true
			movedNew[nb.Anchor] = true
			units = append(units, Unit{
				Type:       "moved",
				Role:       nb.Role,
				Anchor:     nb.Anchor,
				FromAnchor: ob.Anchor,
				After:      excerpt(nb.Text),
				Weight:     RoleWeight(nb.Role) * 0.5,
			})
			break
		}
	}

	// Pass 3: genuinely new and genuinely gone.
	for _, nb := range after.Blocks {
		if _, ok := oldByAnchor[nb.Anchor]; ok || movedNew[nb.Anchor] || nb.Role == "noise" {
			continue
		}
		units = append(units, Unit{
			Type:   "added",
			Role:   nb.Role,
			Anchor: nb.Anchor,
			After:  excerpt(nb.Text),
			Weight: RoleWeight(nb.Role),
		})
	}
	for _, ob := range before.Blocks {
		if usedOld[ob.Anchor] || ob.Role == "noise" {
			continue
		}
		units = append(units, Unit{
			Type:   "removed",
			Role:   ob.Role,
			Anchor: ob.Anchor,
			Before: excerpt(ob.Text),
			Weight: RoleWeight(ob.Role),
		})
	}

	counts := map[string]int{}
	sum := 0.0
	for _, u := range units {
		counts[u.Type]++
		sum += u.Weight
	}

	// Significance: weighted volume of change, compressed so one big page edit does
	// not saturate and one typo does not read as an incident.
	significance := 1 - math.Exp(-sum/2.5)

	truncated := false
	if len(units) > maxUnits {
		sort.SliceStable(units, func(i, j int) bool { return units[i].Weight > units[j].Weight })
		units = units[:maxUnits]
		truncated = true
	}

	cs := ChangeSet{
		Units:        units,
		Significance: float32(significance),
		Counts:       counts,
		Summary:      summarize(counts, significance, truncated),
	}
	if cs.Units == nil {
		cs.Units = []Unit{}
	}
	return cs
}

func summarize(counts map[string]int, significance float64, truncated bool) string {
	parts := make([]string, 0, 4)
	for _, kind := range []string{"modified", "added", "removed", "moved"} {
		if counts[kind] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", counts[kind], kind))
		}
	}
	if len(parts) == 0 {
		return "no stable change"
	}
	out := strings.Join(parts, ", ") + fmt.Sprintf(" (significance %.2f)", significance)
	if truncated {
		out += " [truncated to the heaviest 200]"
	}
	return out
}

func excerpt(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 220 {
		return s[:220] + "…"
	}
	return s
}

// Decode parses the connector's snapshot body.
func Decode(body []byte) (Snapshot, error) {
	var s Snapshot
	if err := json.Unmarshal(body, &s); err != nil {
		return s, fmt.Errorf("snapshot body: %w", err)
	}
	if s.URL == "" {
		return s, fmt.Errorf("snapshot body has no url")
	}
	return s, nil
}
