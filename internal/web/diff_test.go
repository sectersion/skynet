package web

import (
	"strings"
	"testing"
)

func block(anchor, role, hash, text string) Block {
	return Block{Anchor: anchor, Tag: "p", Role: role, Hash: hash, Text: text}
}

func snap(blocks ...Block) Snapshot { return Snapshot{URL: "https://example.com", Blocks: blocks} }

func TestDiffClassifiesUnits(t *testing.T) {
	before := snap(
		block("main/p[1]", "text", "h1", "Pro plan is $20"),
		block("main/p[2]", "text", "h2", "Team plan is $50"),
		block("main/p[3]", "text", "h3", "Old feature list"),
		block("main/h1[1]", "heading", "h4", "Pricing"),
	)
	after := snap(
		block("main/p[1]", "text", "h1", "Pro plan is $20"),
		block("main/p[2]", "text", "h2b", "Team plan is $60"),
		block("main/h1[1]", "heading", "h4", "Pricing"),
		block("main/p[9]", "text", "h3", "Old feature list"),
		block("main/p[4]", "text", "h5", "New feature"),
	)

	change := Diff(before, after)
	if change.Counts["modified"] != 1 {
		t.Fatalf("modified=%d, want 1", change.Counts["modified"])
	}
	if change.Counts["moved"] != 1 {
		t.Fatalf("moved=%d, want 1 (h3 survived at a new anchor)", change.Counts["moved"])
	}
	if change.Counts["added"] != 1 {
		t.Fatalf("added=%d, want 1", change.Counts["added"])
	}
	if change.Counts["removed"] != 0 {
		t.Fatalf("removed=%d, want 0: the moved block must not also count as removed", change.Counts["removed"])
	}

	var sawMoved bool
	for _, u := range change.Units {
		if u.Type == "moved" {
			sawMoved = true
			if u.FromAnchor != "main/p[3]" || u.Anchor != "main/p[9]" {
				t.Fatalf("moved unit anchors wrong: %s -> %s", u.FromAnchor, u.Anchor)
			}
			if u.Weight <= 0 {
				t.Fatal("moved unit needs a weight")
			}
		}
	}
	if !sawMoved {
		t.Fatal("moved unit missing")
	}
}

func TestNoiseBlocksAreIgnored(t *testing.T) {
	before := snap(block("ad/div[1]", "noise", "n1", "Sponsored"), block("main/p[1]", "text", "t1", "Hello"))
	after := snap(block("ad/div[1]", "noise", "n2", "Totally different ad"),
		block("main/p[1]", "text", "t1", "Hello"))

	change := Diff(before, after)
	if len(change.Units) != 0 {
		t.Fatalf("noise produced %d unit(s): %+v", len(change.Units), change.Units)
	}
	if change.Significance != 0 {
		t.Fatalf("significance=%v, want 0", change.Significance)
	}
}

func TestSignificanceRankedByWhatChanged(t *testing.T) {
	base := snap(block("main/p[1]", "text", "t1", "Body copy here"), block("main/script[1]", "code", "c1", "function a(){}"))

	textEdit := Diff(base, snap(
		block("main/p[1]", "text", "t2", "Body copy here, edited"),
		block("main/script[1]", "code", "c1", "function a(){}"),
	))
	codeEdit := Diff(base, snap(
		block("main/p[1]", "text", "t1", "Body copy here"),
		block("main/script[1]", "code", "c2", "function a(){} function b(){}"),
	))

	if !(codeEdit.Significance > textEdit.Significance) {
		t.Fatalf("code edit (%.2f) must outrank a text edit (%.2f)", codeEdit.Significance, textEdit.Significance)
	}
	if codeEdit.Significance > 1 || textEdit.Significance < 0 {
		t.Fatal("significance must stay within 0..1")
	}
}

func TestSummaryNamesTheCounts(t *testing.T) {
	change := Diff(
		snap(block("a", "text", "1", "one")),
		snap(block("a", "text", "2", "two"), block("b", "text", "3", "three")),
	)
	if change.Summary == "" {
		t.Fatal("summary must not be empty")
	}
	if strings.Contains(change.Summary, "modified") == false || strings.Contains(change.Summary, "added") == false {
		t.Fatalf("summary must name both kinds of change, got %q", change.Summary)
	}
	if !strings.Contains(change.Summary, "significance") {
		t.Fatalf("summary must carry the score, got %q", change.Summary)
	}
}

func TestDecodeRejectsBodiesWithoutURL(t *testing.T) {
	if _, err := Decode([]byte(`{"blocks":[]}`)); err == nil {
		t.Fatal("expected an error for a snapshot with no url")
	}
	if _, err := Decode([]byte(`not json`)); err == nil {
		t.Fatal("expected an error for invalid json")
	}
}
