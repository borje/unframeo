// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/borje/unframeo/internal/frameo"
	"github.com/borje/unframeo/internal/frameo/frameotest"
	"github.com/borje/unframeo/internal/frameo/pb"
)

func TestSendExplicitIDAndTakenJSON(t *testing.T) {
	frame := frameotest.New()
	server := pairTestFrame(t, frame)

	dir := t.TempDir()
	img := filepath.Join(dir, "sample.webp")
	if err := os.WriteFile(img, []byte("RIFFxxxxWEBP"), 0o600); err != nil {
		t.Fatal(err)
	}

	const wantID int64 = 0x4242000000007777
	const wantTakenMs int64 = 1712345678901

	out, err := runCLI(t,
		"-server", server, "-net", "relay",
		"-id", strconv.FormatInt(wantID, 10),
		"-taken", strconv.FormatInt(wantTakenMs, 10),
		"-caption", "May 2024 · Montreal",
		"-fit", "-json",
		"send", img,
	)
	if err != nil {
		t.Fatalf("send: %v", err)
	}

	var got jsonSent
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &got); err != nil {
		t.Fatalf("parse json output %q: %v", out, err)
	}
	if got.ID != wantID || got.Path != img {
		t.Fatalf("got %+v, want id=%d path=%q", got, wantID, img)
	}

	photos := frame.Photos()
	if len(photos) != 1 {
		t.Fatalf("got %d photos on frame, want 1", len(photos))
	}
	m := photos[0].Media
	if m.GetId() != wantID || m.GetContentId() != wantID {
		t.Fatalf("frame media id=%d content_id=%d, want %d", m.GetId(), m.GetContentId(), wantID)
	}
	if m.GetCaptureDate() != wantTakenMs {
		t.Fatalf("capture_date=%d, want %d", m.GetCaptureDate(), wantTakenMs)
	}
	if m.GetCaption() != "May 2024 · Montreal" {
		t.Fatalf("caption=%q", m.GetCaption())
	}

	// -id with multiple paths must be rejected before sending.
	if _, err := runCLI(t, "-server", server, "-net", "relay", "-id", "123", "send", img, img); err == nil {
		t.Fatal("expected error when using -id with multiple files")
	}
}

func TestInfoAndListJSON(t *testing.T) {
	frame := frameotest.New()
	frame.ListType = frameo.TypeGetAllMediaMetaData
	server := pairTestFrame(t, frame)

	infoOut, err := runCLI(t, "-server", server, "-net", "relay", "-json", "info")
	if err != nil {
		t.Fatalf("info -json: %v", err)
	}
	var info jsonInfo
	if err := json.Unmarshal([]byte(infoOut), &info); err != nil {
		t.Fatalf("decode info json %q: %v", infoOut, err)
	}
	if info.Name != "Test Frame" || info.ScreenWidth != 1280 || info.ScreenHeight != 800 || info.Placement != "Living room" {
		t.Fatalf("unexpected info json: %+v", info)
	}

	emptyOut, err := runCLI(t, "-server", server, "-net", "relay", "-json", "list")
	if err != nil {
		t.Fatalf("empty list -json: %v", err)
	}
	if strings.TrimSpace(emptyOut) != "[]" {
		t.Fatalf("empty list json = %q, want []", strings.TrimSpace(emptyOut))
	}

	frame.Library = []*pb.MediaMetaData{
		{
			MediaId:     0x4242000000000001,
			Type:        0,
			CaptureDate: 1700000000000,
			ReceiveDate: 1700000500000,
			IsVisible:   true,
		},
	}
	listOut, err := runCLI(t, "-server", server, "-net", "relay", "-json", "list")
	if err != nil {
		t.Fatalf("list -json: %v", err)
	}
	var items []jsonMediaItem
	if err := json.Unmarshal([]byte(listOut), &items); err != nil {
		t.Fatalf("decode list json %q: %v", listOut, err)
	}
	if len(items) != 1 || items[0].MediaID != 0x4242000000000001 || items[0].Kind != "photo" || !items[0].IsVisible {
		t.Fatalf("unexpected list items: %+v", items)
	}
}
