// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"
)

// checkThumbnail refuses a thumbnail that is not an image. Since the thumbnail
// may be left out, two videos on the command line are an easy mistake, and the
// second would otherwise be sent as the still for the first.
func checkThumbnail(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	head := make([]byte, 512) // all DetectContentType looks at
	n, err := io.ReadFull(f, head)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return err
	}
	if !strings.HasPrefix(http.DetectContentType(head[:n]), "image/") {
		return fmt.Errorf("the thumbnail %s is not an image; send-video sends one video at a time", path)
	}
	return nil
}

// thumbnailFilter picks the still. The thumbnail filter looks at the first 100
// frames and keeps the one whose colours are closest to their average, which
// passes over a black or flashed opening frame that simply taking the first
// would not. It holds all of them in memory, so they are scaled down first.
const thumbnailFilter = "scale='min(1280,iw)':'min(1280,ih)':force_original_aspect_ratio=decrease,thumbnail"

// extractThumbnail writes a webp still of video to out with ffmpeg.
func extractThumbnail(ctx context.Context, video, out string) error {
	if err := runFFmpeg(ctx, video, out); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("taking a thumbnail from %s: %w", video, ctx.Err())
		}
		return fmt.Errorf("taking a thumbnail from %s: %w (naming a thumbnail after the video avoids this step)", video, err)
	}
	return nil
}

func runFFmpeg(ctx context.Context, video, out string) error {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		return fmt.Errorf("ffmpeg is needed for this: %w", err)
	}
	// file: keeps ffmpeg from reading a name with a colon in it as a URL.
	cmd := exec.CommandContext(ctx, ffmpeg, "-v", "error", "-y", "-i", "file:"+video,
		"-vf", thumbnailFilter, "-frames:v", "1", "-c:v", "libwebp", "-quality", "85", out)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	// If ffmpeg is a wrapper script, what it started may outlive it and hold
	// stderr open; do not wait for that.
	cmd.WaitDelay = time.Second
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("ffmpeg: %w: %s", err, bytes.TrimSpace(stderr.Bytes()))
	}
	// ffmpeg can succeed without having found a frame to write.
	st, err := os.Stat(out)
	if errors.Is(err, os.ErrNotExist) || err == nil && st.Size() == 0 {
		return errors.New("ffmpeg found no picture in it")
	}
	return err
}
