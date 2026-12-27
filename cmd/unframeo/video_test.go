// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// The temporary thumbnail is sent and then removed. A stand-in for ffmpeg
// keeps this independent of the real one being installed.
func TestSendVideoTakesItsOwnThumbnail(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the stand-in for ffmpeg is a shell script")
	}
	frame, server := pairedFrame(t)
	bin, tmp := t.TempDir(), t.TempDir()
	script := "#!/bin/sh\nfor out; do :; done\nprintf still > \"$out\"\n"
	if err := os.WriteFile(filepath.Join(bin, "ffmpeg"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	video := filepath.Join(t.TempDir(), "clip.mp4")
	if err := os.WriteFile(video, bytes.Repeat([]byte{1}, 4000), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	t.Setenv("TMPDIR", tmp)

	if _, err := runCLI(t, "-server", server, "send-video", video); err != nil {
		t.Fatalf("send-video: %v", err)
	}
	got := frame.Photos()
	if len(got) != 1 || len(got[0].Extras) != 1 || string(got[0].Extras[0]) != "still" {
		t.Fatalf("the frame holds %+v", got)
	}
	if ext := got[0].Media.GetExtra()[0].GetFileExtension(); ext != "webp" {
		t.Errorf("thumbnail extension = %q, want webp", ext)
	}
	if left, _ := os.ReadDir(tmp); len(left) != 0 {
		t.Errorf("send-video left %v behind", left)
	}
}

func TestSendVideoWithoutFFmpegSendsNothing(t *testing.T) {
	frame, server := pairedFrame(t)
	video := filepath.Join(t.TempDir(), "clip.mp4")
	if err := os.WriteFile(video, []byte("video"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", t.TempDir())
	if _, err := runCLI(t, "-server", server, "send-video", video); !errors.Is(err, exec.ErrNotFound) {
		t.Errorf("err = %v, want one saying ffmpeg was not found", err)
	}
	if n := len(frame.Photos()); n != 0 {
		t.Errorf("the frame holds %d items", n)
	}
}

// Two videos are a likely mistake now that one alone is accepted.
func TestSendVideoRefusesAThumbnailThatIsNoImage(t *testing.T) {
	frame, server := pairedFrame(t)
	video := filepath.Join(t.TempDir(), "clip.mp4")
	if err := os.WriteFile(video, []byte("\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, thumb := range []string{video, video + ".missing"} {
		if _, err := runCLI(t, "-server", server, "send-video", video, thumb); err == nil {
			t.Errorf("%s was accepted as a thumbnail", thumb)
		}
	}
	if n := len(frame.Photos()); n != 0 {
		t.Errorf("the frame holds %d items", n)
	}
}

// A failing ffmpeg is reported with what it said, and one that hangs is given
// up on when the context ends, even if it is a script with a child of its own.
func TestExtractThumbnailFailures(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the stand-in for ffmpeg is a shell script")
	}
	bin, out := t.TempDir(), filepath.Join(t.TempDir(), "out.webp")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	script := func(body string) {
		if err := os.WriteFile(filepath.Join(bin, "ffmpeg"), []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	script("echo no such codec >&2; exit 1")
	if err := extractThumbnail(t.Context(), "clip.mp4", out); err == nil || !strings.Contains(err.Error(), "no such codec") {
		t.Errorf("err = %v, want what ffmpeg said", err)
	}
	script("exit 0")
	if err := extractThumbnail(t.Context(), "clip.mp4", out); err == nil {
		t.Error("a missing still was not reported")
	}
	script("sleep 10; true")
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := extractThumbnail(ctx, "clip.mp4", out); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want the deadline", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("giving up took %v", took)
	}
}

// With the real ffmpeg: a clip that opens on black gets a still that is not
// black, and a name with a colon in it is taken for a file.
func TestExtractThumbnail(t *testing.T) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not installed")
	}
	dir := t.TempDir()
	name := "a:clip.mp4"
	if runtime.GOOS == "windows" {
		name = "clip.mp4"
	}
	video, out := filepath.Join(dir, name), filepath.Join(dir, "out.webp")
	if msg, err := exec.Command(ffmpeg, "-v", "error",
		"-f", "lavfi", "-i", "color=c=black:s=64x64:d=0.3:r=10",
		"-f", "lavfi", "-i", "color=c=white:s=64x64:d=2:r=10",
		"-filter_complex", "[0:v][1:v]concat=n=2:v=1:a=0", "-pix_fmt", "yuv420p",
		"file:"+video).CombinedOutput(); err != nil {
		t.Skipf("ffmpeg cannot make the test clip: %v: %s", err, msg)
	}
	t.Chdir(dir)
	if err := extractThumbnail(t.Context(), name, out); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(out)
	if err != nil || len(b) < 12 || string(b[:4]) != "RIFF" || string(b[8:12]) != "WEBP" {
		t.Fatalf("not a webp still: %d bytes, %v", len(b), err)
	}
	grey, err := exec.Command(ffmpeg, "-v", "error", "-i", out, "-f", "rawvideo", "-pix_fmt", "gray", "-").Output()
	if err != nil || len(grey) == 0 {
		t.Fatalf("reading the still back: %v", err)
	}
	if grey[0] < 200 {
		t.Errorf("the still's first pixel is %d, want white", grey[0])
	}
}
