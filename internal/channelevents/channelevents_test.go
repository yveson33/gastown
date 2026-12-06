package channelevents

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEmitToTown(t *testing.T) {
	t.Parallel()
	townRoot := t.TempDir()

	path, err := EmitToTown(townRoot, "refinery", "MERGE_READY", []string{
		"source=witness",
		"rig=dashboard",
	})
	if err != nil {
		t.Fatalf("EmitToTown failed: %v", err)
	}

	if !strings.HasSuffix(path, ".event") {
		t.Errorf("expected .event suffix, got %q", path)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading event file: %v", err)
	}

	var event map[string]interface{}
	if err := json.Unmarshal(data, &event); err != nil {
		t.Fatalf("unmarshaling event: %v", err)
	}

	if event["type"] != "MERGE_READY" {
		t.Errorf("type = %v, want MERGE_READY", event["type"])
	}
	if event["channel"] != "refinery" {
		t.Errorf("channel = %v, want refinery", event["channel"])
	}

	payload, ok := event["payload"].(map[string]interface{})
	if !ok {
		t.Fatal("payload is not a map")
	}
	if payload["source"] != "witness" {
		t.Errorf("payload.source = %v, want witness", payload["source"])
	}
	if payload["rig"] != "dashboard" {
		t.Errorf("payload.rig = %v, want dashboard", payload["rig"])
	}
}

func TestEmitToTown_InvalidChannel(t *testing.T) {
	t.Parallel()
	_, err := EmitToTown(t.TempDir(), "../escape", "TEST", nil)
	if err == nil {
		t.Error("expected error for invalid channel name")
	}
}

func TestEmitToTown_UniqueFilenames(t *testing.T) {
	t.Parallel()
	townRoot := t.TempDir()
	seen := make(map[string]bool)

	for i := 0; i < 10; i++ {
		path, err := EmitToTown(townRoot, "test", "EVENT", nil)
		if err != nil {
			t.Fatalf("iteration %d: %v", i, err)
		}
		if seen[path] {
			t.Errorf("duplicate filename: %s", path)
		}
		seen[path] = true
	}
}

func TestValidChannelName(t *testing.T) {
	t.Parallel()
	valid := []string{"refinery", "witness", "my-channel", "test_chan", "abc123"}
	for _, name := range valid {
		if !ValidChannelName.MatchString(name) {
			t.Errorf("%q should be valid", name)
		}
	}

	invalid := []string{"../escape", "has space", "has/slash", "", "has.dot"}
	for _, name := range invalid {
		if ValidChannelName.MatchString(name) {
			t.Errorf("%q should be invalid", name)
		}
	}
}

func TestEmitToTown_CreatesDirectory(t *testing.T) {
	t.Parallel()
	townRoot := t.TempDir()
	channelDir := filepath.Join(townRoot, "events", "newchannel")

	if _, err := os.Stat(channelDir); !os.IsNotExist(err) {
		t.Fatal("channel dir should not exist yet")
	}

	_, err := EmitToTown(townRoot, "newchannel", "TEST", nil)
	if err != nil {
		t.Fatalf("EmitToTown failed: %v", err)
	}

	if _, err := os.Stat(channelDir); err != nil {
		t.Errorf("channel dir should exist after emit: %v", err)
	}
}

// The refinery channel is shared by the refineries of every rig. An event whose
// payload carries a rig targets that rig only; a legacy event without a rig
// stays visible to every consumer (backward compatibility).
func TestTargetsRig(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		data string
		rig  string
		want bool
	}{
		{"unscoped consumer sees everything", `{"type":"MQ_SUBMIT","payload":{"rig":"rig-a"}}`, "", true},
		{"same rig", `{"type":"MQ_SUBMIT","payload":{"rig":"rig-a"}}`, "rig-a", true},
		{"other rig", `{"type":"MQ_SUBMIT","payload":{"rig":"rig-a"}}`, "rig-b", false},
		{"legacy event without rig", `{"type":"MQ_SUBMIT","payload":{"source":"sling"}}`, "rig-b", true},
		{"empty rig", `{"type":"MQ_SUBMIT","payload":{"rig":""}}`, "rig-b", true},
		{"no payload", `{"type":"PATROL_WAKE"}`, "rig-b", true},
		{"unparseable JSON", `not json`, "rig-b", true},
	}
	for _, tc := range cases {
		if got := TargetsRig([]byte(tc.data), tc.rig); got != tc.want {
			t.Errorf("%s: TargetsRig(%s, %q) = %v, want %v", tc.name, tc.data, tc.rig, got, tc.want)
		}
	}
}

func TestWithDefaultRig(t *testing.T) {
	t.Parallel()
	got := WithDefaultRig("refinery", []string{"source=witness"}, "rig-a")
	if strings.Join(got, ",") != "source=witness,rig=rig-a" {
		t.Errorf("refinery event without rig: got %v", got)
	}
	got = WithDefaultRig("refinery", []string{"rig=rig-b"}, "rig-a")
	if strings.Join(got, ",") != "rig=rig-b" {
		t.Errorf("explicit rig overwritten: got %v", got)
	}
	got = WithDefaultRig("refinery", []string{"source=x"}, "")
	if strings.Join(got, ",") != "source=x" {
		t.Errorf("unknown rig: got %v", got)
	}
	got = WithDefaultRig("mayor", []string{"source=x"}, "rig-a")
	if strings.Join(got, ",") != "source=x" {
		t.Errorf("non rig-scoped channel modified: got %v", got)
	}
}
