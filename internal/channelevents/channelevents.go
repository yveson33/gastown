// Package channelevents provides file-based event emission for named channels.
//
// Channel events are JSON files written to ~/gt/events/<channel>/*.event
// and consumed by await-event subscribers (e.g., the refinery watching for
// MERGE_READY events). This is distinct from the activity feed events in
// the events package (~/gt/.events.jsonl).
package channelevents

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/steveyegge/gastown/internal/workspace"
)

// ValidChannelName restricts channel names to safe characters (no path traversal).
var ValidChannelName = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// PayloadRigKey is the payload key naming the rig an event is addressed to.
//
// Event channels live at town level (~/gt/events/<channel>/) and are shared by
// the agents of every rig. An event whose payload carries a non-empty "rig"
// is addressed to that rig only: consumers scoped to another rig must neither
// read nor delete it. Events without a rig (emitted by older
// binaries or by town-level callers) remain visible to every consumer.
const PayloadRigKey = "rig"

// RigScopedChannel reports whether a channel is consumed per rig, so that
// emitters and consumers default the rig scope to the current agent's rig
// (GT_RIG) when none is given explicitly. The refinery channel is shared by
// the refineries of all rigs.
func RigScopedChannel(channel string) bool {
	return channel == "refinery"
}

// TargetsRig reports whether the raw event content is addressed to rig.
// An empty rig (unscoped consumer) matches every event. Events without a rig,
// or that cannot be parsed, match every rig so that nothing is silently
// stranded.
func TargetsRig(data []byte, rig string) bool {
	if rig == "" {
		return true
	}
	var event struct {
		Payload map[string]interface{} `json:"payload"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return true
	}
	target, _ := event.Payload[PayloadRigKey].(string)
	return target == "" || target == rig
}

// WithDefaultRig adds rig=<rig> to the payload pairs of an event emitted on a
// rig-scoped channel when the caller did not name a rig. Other channels, or an
// unknown rig, leave the payload unchanged.
func WithDefaultRig(channel string, payloadPairs []string, rig string) []string {
	if rig == "" || !RigScopedChannel(channel) {
		return payloadPairs
	}
	for _, pair := range payloadPairs {
		if key, _, found := strings.Cut(pair, "="); found && key == PayloadRigKey {
			return payloadPairs
		}
	}
	return append(append([]string(nil), payloadPairs...), PayloadRigKey+"="+rig)
}

// emitSeq is an atomic counter to ensure unique event filenames even when
// time.Now().UnixNano() has low resolution.
var emitSeq atomic.Uint64

// Emit creates an event file in the channel directory, resolving the town
// root from the current working directory.
func Emit(channel, eventType string, payloadPairs []string) (string, error) {
	if !ValidChannelName.MatchString(channel) {
		return "", fmt.Errorf("invalid channel name %q: must match [a-zA-Z0-9_-]", channel)
	}

	townRoot, err := workspace.FindFromCwd()
	if err != nil || townRoot == "" {
		home, _ := os.UserHomeDir()
		townRoot = filepath.Join(home, "gt")
	}
	eventDir := filepath.Join(townRoot, "events", channel)
	if err := os.MkdirAll(eventDir, 0755); err != nil {
		return "", fmt.Errorf("creating event directory: %w", err)
	}

	return emitToDir(eventDir, channel, eventType, payloadPairs)
}

// EmitToTown creates an event file using an explicit town root.
// Used by internal callers that already know the town root.
func EmitToTown(townRoot, channel, eventType string, payloadPairs []string) (string, error) {
	if !ValidChannelName.MatchString(channel) {
		return "", fmt.Errorf("invalid channel name %q: must match [a-zA-Z0-9_-]", channel)
	}

	eventDir := filepath.Join(townRoot, "events", channel)
	if err := os.MkdirAll(eventDir, 0755); err != nil {
		return "", fmt.Errorf("creating event directory: %w", err)
	}
	return emitToDir(eventDir, channel, eventType, payloadPairs)
}

// emitToDir writes an event file to the given directory.
func emitToDir(eventDir, channel, eventType string, payloadPairs []string) (string, error) {
	if !ValidChannelName.MatchString(channel) {
		return "", fmt.Errorf("invalid channel name %q: must match [a-zA-Z0-9_-]", channel)
	}

	payload := make(map[string]string)
	for _, pair := range payloadPairs {
		key, val, found := strings.Cut(pair, "=")
		if found {
			payload[key] = val
		}
	}

	now := time.Now()
	event := map[string]interface{}{
		"type":      eventType,
		"channel":   channel,
		"timestamp": now.Format(time.RFC3339),
		"payload":   payload,
	}

	data, err := json.MarshalIndent(event, "", "  ")
	if err != nil {
		return "", fmt.Errorf("marshaling event: %w", err)
	}

	seq := emitSeq.Add(1)
	eventFile := filepath.Join(eventDir, fmt.Sprintf("%d-%d-%d.event", now.UnixNano(), seq, os.Getpid()))
	if err := os.WriteFile(eventFile, data, 0644); err != nil {
		return "", fmt.Errorf("writing event file: %w", err)
	}

	return eventFile, nil
}
