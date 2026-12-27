// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/borje/unframeo/internal/frameo"
	"github.com/borje/unframeo/internal/frameo/frameotest"
	"github.com/borje/unframeo/internal/frameo/pb"
)

func TestSendBatch(t *testing.T) {
	frame := frameotest.New()
	server := pairTestFrame(t, frame)

	dir := t.TempDir()
	p1 := filepath.Join(dir, "one.webp")
	p2 := filepath.Join(dir, "two.webp")
	if err := os.WriteFile(p1, []byte("RIFF1111WEBP"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p2, []byte("RIFF2222WEBP"), 0o600); err != nil {
		t.Fatal(err)
	}

	b1, _ := json.Marshal(map[string]any{
		"ref":      "asset-1",
		"path":     p1,
		"media_id": int64(5001),
		"taken":    int64(1700000001000),
		"caption":  "First",
		"fit":      true,
	})
	b2, _ := json.Marshal(map[string]any{
		"ref":     "asset-2",
		"path":    p2,
		"id":      int64(5002),
		"taken":   "2024-06-01T12:00:00Z",
		"caption": "Second",
		"fit":     false,
	})
	bMissing, _ := json.Marshal(map[string]any{
		"ref":      "asset-missing",
		"path":     filepath.Join(dir, "nope.webp"),
		"media_id": int64(5003),
	})

	stdin := string(b1) + "\n\n" + string(b2) + "\n"
	out, err := runCLIWithStdin(t, stdin, "-server", server, "-net", "relay", "send-batch")
	if err != nil {
		t.Fatalf("send-batch: %v\noutput:\n%s", err, out)
	}

	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d output lines, want 2:\n%s", len(lines), out)
	}
	var r1, r2 batchResult
	if err := json.Unmarshal([]byte(lines[0]), &r1); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &r2); err != nil {
		t.Fatal(err)
	}
	if !r1.OK || r1.ID != 5001 || r1.MediaID != 5001 || r1.Ref != "asset-1" {
		t.Fatalf("unexpected r1: %+v", r1)
	}
	if !r2.OK || r2.ID != 5002 || r2.MediaID != 5002 || r2.Ref != "asset-2" {
		t.Fatalf("unexpected r2: %+v", r2)
	}

	photos := frame.Photos()
	if len(photos) != 2 {
		t.Fatalf("frame got %d photos, want 2", len(photos))
	}
	wantT2, _ := time.Parse(time.RFC3339, "2024-06-01T12:00:00Z")
	if photos[1].Media.GetCaptureDate() != wantT2.UnixMilli() {
		t.Fatalf("photo 2 capture_date=%d, want %d", photos[1].Media.GetCaptureDate(), wantT2.UnixMilli())
	}

	// Partial failure still emits JSON for both lines and exits non-zero.
	out, err = runCLIWithStdin(t, string(bMissing)+"\n"+string(b1)+"\n", "-server", server, "-net", "relay", "send-batch")
	if err == nil {
		t.Fatal("expected error when one batch item is missing")
	}
	lines = strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d lines after partial failure, want 2:\n%s", len(lines), out)
	}
	var failRes, okRes batchResult
	_ = json.Unmarshal([]byte(lines[0]), &failRes)
	_ = json.Unmarshal([]byte(lines[1]), &okRes)
	if failRes.OK || failRes.Error == "" || !okRes.OK {
		t.Fatalf("unexpected partial failure results: fail=%+v ok=%+v", failRes, okRes)
	}
}

// -scale and -focus reach every item of a batch, except that an item's own fit
// wins over -scale.
func TestSendBatchSetsScaleAndFocus(t *testing.T) {
	frame := frameotest.New()
	server := pairTestFrame(t, frame)
	path := writePhotos(t, 1)[0]

	for _, tc := range []struct {
		name   string
		args   []string
		fit    any
		scale  pb.Media_ScaleType
		cx, cy float32
	}{
		{"defaults", nil, nil, pb.Media_CENTER_POINT_CROP, 0.5, 0.5},
		{"scale fit", []string{"-scale", "fit"}, nil, pb.Media_FIT_INSIDE, 0.5, 0.5},
		{"scale none", []string{"-scale", "none"}, nil, pb.Media_NONE, 0.5, 0.5},
		{"focus", []string{"-focus", "0.2,0.75"}, nil, pb.Media_CENTER_POINT_CROP, 0.2, 0.75},
		{"item fit over scale fill", []string{"-scale", "fill"}, true, pb.Media_FIT_INSIDE, 0.5, 0.5},
		{"item fill over scale fit", []string{"-scale", "fit", "-focus", "1,0"}, false, pb.Media_CENTER_POINT_CROP, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			item := map[string]any{"path": path}
			if tc.fit != nil {
				item["fit"] = tc.fit
			}
			line, err := json.Marshal(item)
			if err != nil {
				t.Fatal(err)
			}
			before := len(frame.Photos())
			args := append([]string{"-server", server, "-net", "relay"}, tc.args...)
			if out, err := runCLIWithStdin(t, string(line), append(args, "send-batch")...); err != nil {
				t.Fatalf("send-batch: %v\noutput:\n%s", err, out)
			}
			photos := frame.Photos()
			if len(photos) != before+1 {
				t.Fatalf("the frame holds %d photos, want %d", len(photos), before+1)
			}
			m := photos[before].Media
			if m.GetScaleType() != tc.scale {
				t.Errorf("scale type = %v, want %v", m.GetScaleType(), tc.scale)
			}
			if m.GetCenterPointX() != tc.cx || m.GetCenterPointY() != tc.cy {
				t.Errorf("focus = %v,%v, want %v,%v", m.GetCenterPointX(), m.GetCenterPointY(), tc.cx, tc.cy)
			}
		})
	}
}

func TestDeleteAndHideBatch(t *testing.T) {
	frame := frameotest.New()
	frame.DeleteType = frameo.TypeDeleteMedia
	frame.VisibilityType = frameo.TypeChangeMediaVisibility
	frame.Library = []*pb.MediaMetaData{
		{MediaId: 101, IsVisible: true},
		{MediaId: 102, IsVisible: true},
		{MediaId: 103, IsVisible: true},
	}
	server := pairTestFrame(t, frame)

	// Mixed raw IDs + JSONL objects for hide-batch.
	hideIn := "101\n{\"media_id\":102,\"ref\":\"h2\"}\n\n"
	out, err := runCLIWithStdin(t, hideIn, "-server", server, "-net", "relay", "hide-batch")
	if err != nil {
		t.Fatalf("hide-batch: %v\n%s", err, out)
	}
	if frame.Library[0].GetIsVisible() || frame.Library[1].GetIsVisible() || !frame.Library[2].GetIsVisible() {
		t.Fatalf("unexpected visibility after hide-batch: %+v", frame.Library)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 {
		t.Fatalf("hide-batch emitted %d lines, want 2: %s", len(lines), out)
	}
	var h2 batchResult
	if err := json.Unmarshal([]byte(lines[1]), &h2); err != nil {
		t.Fatal(err)
	}
	if !h2.OK || h2.MediaID != 102 || h2.Ref != "h2" {
		t.Fatalf("unexpected h2 result: %+v", h2)
	}

	// Mixed raw IDs + JSONL objects for delete-batch.
	delIn := "101\n{\"id\":103,\"ref\":\"d3\"}\n"
	out, err = runCLIWithStdin(t, delIn, "-server", server, "-net", "relay", "delete-batch")
	if err != nil {
		t.Fatalf("delete-batch: %v\n%s", err, out)
	}
	deleted := frame.Deleted()
	if len(deleted) != 2 || deleted[0] != 101 || deleted[1] != 103 {
		t.Fatalf("deleted = %v, want [101 103]", deleted)
	}

	// Exactly 100 items must be accepted in one call.
	var hundred strings.Builder
	for i := int64(1); i <= maxBatchItems; i++ {
		hundred.WriteString(strconv.FormatInt(i, 10))
		hundred.WriteByte('\n')
	}
	out, err = runCLIWithStdin(t, hundred.String(), "-server", server, "-net", "relay", "hide-batch")
	if err != nil {
		t.Fatalf("hide-batch 100 items failed: %v", err)
	}
	if lines := strings.Split(strings.TrimSpace(out), "\n"); len(lines) != maxBatchItems {
		t.Fatalf("hide-batch 100 emitted %d lines, want %d", len(lines), maxBatchItems)
	}
}

func TestBatchMaxLimitEnforcedBeforeConnecting(t *testing.T) {
	frame := frameotest.New()
	frame.DeleteType = frameo.TypeDeleteMedia
	frame.VisibilityType = frameo.TypeChangeMediaVisibility
	pairTestFrame(t, frame)

	dir := t.TempDir()
	img := filepath.Join(dir, "tiny.webp")
	if err := os.WriteFile(img, []byte("RIFFxxxxWEBP"), 0o600); err != nil {
		t.Fatal(err)
	}
	lineBytes, _ := json.Marshal(map[string]any{"path": img, "media_id": 1})
	var sendOver, idOver strings.Builder
	for i := 1; i <= maxBatchItems+1; i++ {
		sendOver.Write(lineBytes)
		sendOver.WriteByte('\n')
		idOver.WriteString(strconv.FormatInt(int64(i), 10))
		idOver.WriteByte('\n')
	}

	// Point at an unreachable server; if any command attempted to connect before
	// enforcing the 100-item limit, it would fail with a connection error instead.
	for _, tc := range []struct {
		cmd   string
		stdin string
	}{
		{"send-batch", sendOver.String()},
		{"delete-batch", idOver.String()},
		{"hide-batch", idOver.String()},
	} {
		t.Run(tc.cmd, func(t *testing.T) {
			out, err := runCLIWithStdin(t, tc.stdin, "-server", "127.0.0.1:1", "-net", "relay", tc.cmd)
			if err == nil {
				t.Fatalf("%s accepted %d items", tc.cmd, maxBatchItems+1)
			}
			if !strings.Contains(err.Error(), "100") {
				t.Fatalf("%s error = %v, want message mentioning 100-item limit", tc.cmd, err)
			}
			if strings.TrimSpace(out) != "" {
				t.Fatalf("%s wrote unexpected stdout before rejecting: %q", tc.cmd, out)
			}
			if len(frame.ClientNames()) != 0 {
				t.Fatalf("%s opened a connection despite >100 items", tc.cmd)
			}
		})
	}
}

func TestBatchHelpDocumentsMaxLimit(t *testing.T) {
	withNoConfig(t)

	out, err := runCLI(t, "--help")
	if err != nil {
		t.Fatalf("--help failed: %v", err)
	}
	for _, want := range []string{"send-batch", "delete-batch", "hide-batch", "100"} {
		if !strings.Contains(out, want) {
			t.Errorf("top-level --help missing %q", want)
		}
	}

	for _, cmd := range []string{"send-batch", "delete-batch", "hide-batch"} {
		out, err := runCLI(t, cmd, "--help")
		if err != nil {
			t.Fatalf("%s --help failed: %v", cmd, err)
		}
		if !strings.Contains(out, cmd) || !strings.Contains(out, "100") {
			t.Errorf("%s --help missing command name or 100-item limit:\n%s", cmd, out)
		}
	}
}

// TestBatchReportsEveryItemWhenTheFrameIsUnreachable checks the promise of one
// result line per item holds when the batch cannot even start.
func TestBatchReportsEveryItemWhenTheFrameIsUnreachable(t *testing.T) {
	frame := frameotest.New()
	pairTestFrame(t, frame)
	// Paired, but pointed at a server that is not there.
	dead := "127.0.0.1:1"

	dir := t.TempDir()
	var stdin strings.Builder
	for i, name := range []string{"one.webp", "two.webp", "three.webp"} {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("RIFF1111WEBP"), 0o600); err != nil {
			t.Fatal(err)
		}
		line, _ := json.Marshal(map[string]any{"ref": name, "path": p, "media_id": int64(i + 1)})
		stdin.Write(line)
		stdin.WriteByte('\n')
	}

	for _, run := range []struct {
		cmd, stdin string
	}{
		{"send-batch", stdin.String()},
		{"hide-batch", "1\n2\n3\n"},
		{"delete-batch", "1\n2\n3\n"},
	} {
		out, err := runCLIWithStdin(t, run.stdin, "-server", dead, "-net", "relay", "-timeout", "5s", run.cmd)
		if err == nil {
			t.Errorf("%s succeeded with no frame to reach", run.cmd)
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) != 3 {
			t.Errorf("%s wrote %d result lines for 3 items:\n%s", run.cmd, len(lines), out)
			continue
		}
		for _, l := range lines {
			var res batchResult
			if err := json.Unmarshal([]byte(l), &res); err != nil {
				t.Fatalf("%s: %v in %q", run.cmd, err, l)
			}
			if res.OK || res.Error == "" {
				t.Errorf("%s reported %+v as done", run.cmd, res)
			}
		}
	}
}
