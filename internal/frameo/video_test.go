// SPDX-License-Identifier: GPL-3.0-or-later

package frameo_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/borje/unframeo/internal/frameo"
	"github.com/borje/unframeo/internal/frameo/frameotest"
	"github.com/borje/unframeo/internal/frameo/pb"
)

func writeFile(t *testing.T, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSendVideo(t *testing.T) {
	// The video and its thumbnail travel as one series of segments, so sizes
	// either side of a segment boundary matter for both, and so does a
	// thumbnail that starts in the middle of the video's last segment.
	for _, sizes := range [][2]int{{1, 1}, {16000, 10}, {16001, 15999}, {100 << 10, 5000}} {
		frame := frameotest.New()
		c := setup(t, frame)
		video, thumb := photoBytes(sizes[0]), bytes.Repeat([]byte{0xAB}, sizes[1])
		taken := time.Date(2026, 6, 16, 21, 16, 51, 0, time.UTC)

		id, err := c.SendVideo(testCtx(t), frameo.Video{
			Path:    writeFile(t, "clip.mp4", video),
			Thumb:   writeFile(t, "clip.webp", thumb),
			Caption: "walk",
			Taken:   taken,
		})
		if err != nil {
			t.Fatalf("sizes %v: SendVideo: %v", sizes, err)
		}

		got := frame.Photos()
		if len(got) != 1 {
			t.Fatalf("sizes %v: frame holds %d items, want 1", sizes, len(got))
		}
		m := got[0].Media
		if m.GetId() != id {
			t.Errorf("sizes %v: filed under %d, we reported %d", sizes, m.GetId(), id)
		}
		if m.GetType() != pb.Media_VIDEO_WITH_THUMB {
			t.Errorf("sizes %v: type = %v", sizes, m.GetType())
		}
		if m.GetFileExtension() != "mp4" || int(m.GetSize()) != sizes[0] {
			t.Errorf("sizes %v: header declared %q, %d bytes", sizes, m.GetFileExtension(), m.GetSize())
		}
		if len(m.GetExtra()) != 1 || m.GetExtra()[0].GetFileExtension() != "webp" || int(m.GetExtra()[0].GetSize()) != sizes[1] {
			t.Errorf("sizes %v: extra = %v", sizes, m.GetExtra())
		}
		if m.GetCaption() != "walk" || m.GetCaptureDate() != taken.UnixMilli() {
			t.Errorf("sizes %v: caption %q, capture date %d", sizes, m.GetCaption(), m.GetCaptureDate())
		}
		if !bytes.Equal(got[0].Data, video) {
			t.Errorf("sizes %v: the frame received different video bytes", sizes)
		}
		if len(got[0].Extras) != 1 || !bytes.Equal(got[0].Extras[0], thumb) {
			t.Errorf("sizes %v: the frame received a different thumbnail", sizes)
		}
	}
}

func TestSendVideoTakesFormatsFromThePaths(t *testing.T) {
	frame := frameotest.New()
	c := setup(t, frame)
	if _, err := c.SendVideo(testCtx(t), frameo.Video{
		Path:  writeFile(t, "clip.MOV", photoBytes(100)),
		Thumb: writeFile(t, "still.jpeg", photoBytes(10)),
	}); err != nil {
		t.Fatal(err)
	}
	m := frame.Photos()[0].Media
	if m.GetFileExtension() != "mov" || m.GetExtra()[0].GetFileExtension() != "jpg" {
		t.Errorf("extensions = %q, %q", m.GetFileExtension(), m.GetExtra()[0].GetFileExtension())
	}
}

func TestSendVideoReportsFrameError(t *testing.T) {
	frame := frameotest.New()
	frame.RefuseTransfers = true
	c := setup(t, frame)
	_, err := c.SendVideo(testCtx(t), frameo.Video{
		Path:  writeFile(t, "clip.mp4", photoBytes(100)),
		Thumb: writeFile(t, "clip.webp", photoBytes(10)),
	})
	var fe *frameo.FrameError
	if !errors.As(err, &fe) {
		t.Fatalf("err = %v, want a FrameError", err)
	}
}

func TestSendVideoNeedsAThumbnail(t *testing.T) {
	frame := frameotest.New()
	c := setup(t, frame)
	video := writeFile(t, "clip.mp4", photoBytes(100))
	for _, thumb := range []string{filepath.Join(t.TempDir(), "missing.webp"), writeFile(t, "empty.webp", nil)} {
		if _, err := c.SendVideo(testCtx(t), frameo.Video{Path: video, Thumb: thumb}); err == nil {
			t.Errorf("thumbnail %s: sent anyway", thumb)
		}
	}
	if n := frame.Segments(); n != 0 {
		t.Errorf("%d segments reached the frame before the thumbnail was found wanting", n)
	}
}
