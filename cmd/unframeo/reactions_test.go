// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/borje/unframeo/internal/frameo"
	"github.com/borje/unframeo/internal/frameo/frameotest"
)

func TestReactionsAndAckCLI(t *testing.T) {
	rx1 := frameo.Reaction{ID: 7001, MediaID: 5001, Type: 1, AcknowledgeID: 7001, TimestampMs: 1700000010000}
	rx2 := frameo.Reaction{ID: 7002, MediaID: 5002, Type: 2, AcknowledgeID: 7002, TimestampMs: 1700000020000}

	frame := frameotest.New()
	frame.QueuedReactions = []frameotest.QueuedReaction{
		{ID: int64(rx1.ID), Payload: frameo.EncodeReaction(rx1)},
		{ID: int64(rx2.ID), Payload: frameo.EncodeReaction(rx2)},
	}
	server := pairTestFrame(t, frame)

	// Drain without -ack leaves both queued on the frame.
	out, err := runCLI(t, "-server", server, "-net", "relay", "-wait", "30ms", "-json", "reactions")
	if err != nil {
		t.Fatalf("reactions: %v", err)
	}
	var got []frameo.Reaction
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("parse reactions json %q: %v", out, err)
	}
	if len(got) != 2 || got[0].Label != "heart" || got[1].Label != "laugh" {
		t.Fatalf("unexpected reactions: %+v", got)
	}
	if len(frame.RemainingReactions()) != 2 {
		t.Fatalf("reactions removed without ack: remaining=%d", len(frame.RemainingReactions()))
	}

	// Ack only rx1 via ack-reactions.
	if _, err := runCLI(t, "-server", server, "-net", "relay", "-json", "ack-reactions", "7001"); err != nil {
		t.Fatalf("ack-reactions: %v", err)
	}
	// Drain with -ack collects remaining rx2 and clears it.
	out, err = runCLI(t, "-server", server, "-net", "relay", "-wait", "30ms", "-ack", "-json", "reactions")
	if err != nil {
		t.Fatalf("reactions -ack: %v", err)
	}
	got = nil
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("parse reactions -ack json %q: %v", out, err)
	}
	if len(got) != 1 || got[0].ID != 7002 {
		t.Fatalf("expected only rx2 after partial ack, got %+v", got)
	}

	// Queue should now be empty.
	out, err = runCLI(t, "-server", server, "-net", "relay", "-wait", "30ms", "-json", "reactions")
	if err != nil {
		t.Fatalf("reactions after ack: %v", err)
	}
	if strings.TrimSpace(out) != "[]" {
		t.Fatalf("expected empty reaction array [], got %q", out)
	}

	// Verify ack-reactions also reads IDs from stdin.
	rx3 := frameo.Reaction{ID: 7003, MediaID: 5003, Type: 4, AcknowledgeID: 7003, TimestampMs: 1700000030000}
	frame.QueuedReactions = []frameotest.QueuedReaction{
		{ID: int64(rx3.ID), Payload: frameo.EncodeReaction(rx3)},
	}
	if _, err := runCLIWithStdin(t, "7003\n", "-server", server, "-net", "relay", "ack-reactions"); err != nil {
		t.Fatalf("ack-reactions stdin: %v", err)
	}
	if rem := frame.RemainingReactions(); len(rem) != 0 {
		t.Fatalf("expected 0 remaining reactions after stdin ack, got %d", len(rem))
	}
}

// TestReactionsAckAfterName covers the order a script is likely to write,
// options after the command, and a reaction whose acknowledge id differs from
// its id: the frame drops it by the acknowledge id, which is what is shown.
func TestReactionsAckAfterName(t *testing.T) {
	rx := frameo.Reaction{ID: 9001, MediaID: 5001, Type: 1, AcknowledgeID: 9901, TimestampMs: 1700000010000}
	frame := frameotest.New()
	frame.QueuedReactions = []frameotest.QueuedReaction{
		{ID: int64(rx.AcknowledgeID), Payload: frameo.EncodeReaction(rx)},
	}
	server := pairTestFrame(t, frame)

	out, err := runCLI(t, "-server", server, "-net", "relay", "reactions", "-wait", "30ms")
	if err != nil {
		t.Fatalf("reactions: %v", err)
	}
	if !strings.Contains(out, "9901") || strings.Contains(out, "9001") {
		t.Errorf("reactions should show the acknowledge id 9901 and not the id 9001:\n%s", out)
	}
	if len(frame.RemainingReactions()) != 1 {
		t.Fatal("reactions without -ack dropped the reaction")
	}

	if _, err := runCLI(t, "-server", server, "-net", "relay", "reactions", "-ack", "-wait", "30ms"); err != nil {
		t.Fatalf("reactions -ack: %v", err)
	}
	// Read as soon as the command returns: Acknowledge waits for the frame to
	// answer, so the acknowledgement has been handled by now.
	if rem := frame.RemainingReactions(); len(rem) != 0 {
		t.Fatalf("reactions -ack left %d queued", len(rem))
	}

	if _, err := runCLI(t, "-server", server, "-net", "relay", "reactions", "surplus"); err == nil {
		t.Error("reactions accepted an argument it does not take")
	}
}
