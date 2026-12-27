// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
)

// extractThumbnail writes a webp still of video to out with ffmpeg. The
// thumbnail filter looks at the first 100 frames and keeps the one whose
// colours are closest to their average, which passes over a black or flashed
// opening frame that simply taking the first would not.
func extractThumbnail(ctx context.Context, video, out string) error {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		return fmt.Errorf("taking a thumbnail from the video needs ffmpeg; install it or name a thumbnail after the video: %w", err)
	}
	// file: keeps ffmpeg from reading a name with a colon in it as a URL.
	cmd := exec.CommandContext(ctx, ffmpeg, "-v", "error", "-y", "-i", "file:"+video,
		"-vf", "thumbnail", "-frames:v", "1", "-c:v", "libwebp", "-quality", "85", out)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("taking a thumbnail from %s: ffmpeg: %w: %s", video, err, bytes.TrimSpace(stderr.Bytes()))
	}
	// ffmpeg can succeed without having found a frame to write.
	if st, err := os.Stat(out); errors.Is(err, os.ErrNotExist) || err == nil && st.Size() == 0 {
		return fmt.Errorf("taking a thumbnail from %s: ffmpeg found no picture in it", video)
	} else if err != nil {
		return err
	}
	return nil
}
