// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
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
	if _, err := runCLI(t, "-server", server, "send-video", video); err == nil {
		t.Error("send-video made a thumbnail without ffmpeg")
	}
	if n := len(frame.Photos()); n != 0 {
		t.Errorf("the frame holds %d items", n)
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
