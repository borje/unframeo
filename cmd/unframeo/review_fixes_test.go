// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/borje/unframeo/internal/frameo"
	"github.com/borje/unframeo/internal/frameo/frameotest"
	"github.com/borje/unframeo/internal/frameo/pb"
)

func writePhotos(t *testing.T, n int) []string {
	t.Helper()
	dir := t.TempDir()
	var paths []string
	for i := 0; i < n; i++ {
		p := filepath.Join(dir, string(rune('a'+i))+".webp")
		if err := os.WriteFile(p, []byte("RIFF1111WEBP"), 0o600); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, p)
	}
	return paths
}

func sendBatchInput(paths []string) string {
	var b strings.Builder
	for _, p := range paths {
		line, _ := json.Marshal(map[string]string{"path": p})
		b.Write(line)
		b.WriteByte('\n')
	}
	return b.String()
}

// A refusal for lack of permission would meet every photo, so the batch stops
// at the first and names the command that fixes it.
func TestSendBatchStopsOnMissingPermission(t *testing.T) {
	frame := frameotest.New()
	server := pairTestFrame(t, frame)
	frame.RefuseTransfers = true
	frame.RefuseWith = pb.Error_MISSING_PERMISSION

	out, err := runCLIWithStdin(t, sendBatchInput(writePhotos(t, 3)), "-server", server, "-net", "relay", "send-batch")
	if err == nil {
		t.Fatal("send-batch succeeded against a frame refusing every photo")
	}
	if !strings.Contains(err.Error(), "unframeo permission manage") {
		t.Errorf("error does not point at the permission command: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 {
		t.Fatalf("got %d result lines, want 3:\n%s", len(lines), out)
	}
	for i, line := range lines[1:] {
		var r batchResult
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		if r.OK || !strings.HasPrefix(r.Error, "not sent: ") {
			t.Errorf("item %d after the refusal: %+v, want not sent", i+2, r)
		}
	}
}

// An ordinary refusal is about that photo; the rest are still tried, and the
// summary keeps the frame's answer for whatever reads it.
func TestSendBatchCarriesOnAfterAnItemRefusal(t *testing.T) {
	frame := frameotest.New()
	server := pairTestFrame(t, frame)
	frame.RefuseTransfers = true

	out, err := runCLIWithStdin(t, sendBatchInput(writePhotos(t, 3)), "-server", server, "-net", "relay", "send-batch")
	var fe *frameo.FrameError
	if !errors.As(err, &fe) {
		t.Fatalf("error %v does not carry the frame's refusal", err)
	}
	if strings.Contains(out, "not sent") {
		t.Errorf("items were skipped after an item refusal:\n%s", out)
	}
}

func TestBatchFatal(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		fatal bool
	}{
		{"unreadable file", &frameo.PhotoFileError{Path: "x", Err: os.ErrPermission}, false},
		{"item refusal", &frameo.FrameError{Code: pb.Error_FAILED_SENDING_MEDIA_ITEM}, false},
		{"missing permission", &frameo.FrameError{Code: pb.Error_MISSING_PERMISSION}, true},
		{"unauthorised", &frameo.FrameError{Code: pb.Error_UNAUTHORIZED}, true},
		{"connection", errors.New("connection reset"), true},
	}
	for _, c := range cases {
		if got := batchFatal(c.err) != nil; got != c.fatal {
			t.Errorf("%s: fatal=%v, want %v", c.name, got, c.fatal)
		}
	}
}

// A file the protocol cannot describe is refused before a frame is dialled.
func TestCheckPhotoFileRefusesOversize(t *testing.T) {
	p := filepath.Join(t.TempDir(), "huge.jpg")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(math.MaxInt32 + 1); err != nil {
		f.Close()
		t.Skipf("cannot make a sparse file here: %v", err)
	}
	f.Close()
	if err := checkPhotoFile(p); err == nil || !strings.Contains(err.Error(), "larger than the protocol") {
		t.Fatalf("checkPhotoFile = %v, want a size refusal", err)
	}
}

// Ids past 2^53 survive the trip through JSON: they are written as strings, and
// a string id is taken back as input.
func TestBatchIDsBeyondFloatPrecision(t *testing.T) {
	const big = "9007199254740993" // 2^53 + 1
	frame := frameotest.New()
	server := pairTestFrame(t, frame)

	paths := writePhotos(t, 1)
	line, _ := json.Marshal(map[string]string{"path": paths[0], "media_id": big})
	out, err := runCLIWithStdin(t, string(line)+"\n", "-server", server, "-net", "relay", "send-batch")
	if err != nil {
		t.Fatalf("send-batch: %v\n%s", err, out)
	}
	if !strings.Contains(out, `"media_id":"`+big+`"`) {
		t.Errorf("output does not give the id as a string: %s", out)
	}
	if got := frame.Photos()[0].Media.GetId(); got != 9007199254740993 {
		t.Errorf("frame got id %d", got)
	}

	for _, in := range []string{`"` + big + `"`, `{"media_id":"` + big + `"}`} {
		if _, err := parseBatchIDs(strings.NewReader(in+"\n"), "delete-batch"); err != nil {
			t.Errorf("parseBatchIDs(%s): %v", in, err)
		}
	}
}

func TestReactionsJSONWritesIDsAsStrings(t *testing.T) {
	rx := frameo.Reaction{ID: 8339213651806196088, MediaID: 0x4242000000000001, Type: 1, AcknowledgeID: 8339213651806196088}
	frame := frameotest.New()
	frame.QueuedReactions = []frameotest.QueuedReaction{
		{ID: int64(rx.AcknowledgeID), Payload: frameo.EncodeReaction(rx)},
	}
	server := pairTestFrame(t, frame)

	out, err := runCLI(t, "-server", server, "-net", "relay", "-wait", "30ms", "-json", "reactions")
	if err != nil {
		t.Fatalf("reactions: %v", err)
	}
	if !strings.Contains(out, `"acknowledge_id":"8339213651806196088"`) {
		t.Errorf("acknowledge id not written as a string: %s", out)
	}
}

// When acknowledging fails after the reactions were written, the exit status
// says so apart from a failed collection, and the output is still there.
func TestReactionsAckFailureHasItsOwnExitStatus(t *testing.T) {
	rx := frameo.Reaction{ID: 7001, MediaID: 5001, Type: 1, AcknowledgeID: 7001}
	frame := frameotest.New()
	frame.QueuedReactions = []frameotest.QueuedReaction{
		{ID: int64(rx.AcknowledgeID), Payload: frameo.EncodeReaction(rx)},
	}
	server := pairTestFrame(t, frame)
	frame.HangUpAfterAck = true

	out, err := runCLI(t, "-server", server, "-net", "relay", "-wait", "30ms", "-json", "-ack", "reactions")
	var ee *exitError
	if !errors.As(err, &ee) || ee.code != exitAckFailed {
		t.Fatalf("error %v, want exit status %d", err, exitAckFailed)
	}
	if !strings.Contains(out, `"acknowledge_id":"7001"`) {
		t.Errorf("reactions missing from output: %s", out)
	}
}
