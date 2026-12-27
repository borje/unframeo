// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/borje/unframeo/internal/config"
	"github.com/borje/unframeo/internal/frameo"
	"github.com/borje/unframeo/internal/frameo/pb"
)

// maxBatchItems bounds single-connection batch operations to keep frame
// transfers and protocol requests bounded.
const maxBatchItems = 100

var subcommandHelp = map[string]string{
	"send-batch": `Usage: unframeo [options] send-batch

Reads newline-delimited JSON (JSONL) upload descriptors from standard input
and sends them over a single connection to the frame, writing one JSON result
line per item to standard output.

Descriptor fields:
  path        file path to upload (required)
  media_id    optional explicit 64-bit photo id, as a number or a string
              (alias: id)
  taken       optional capture time (Unix milliseconds or RFC3339 string)
  caption     optional caption overriding -caption
  fit         optional bool overriding -fit and -scale: true shows the whole
              photo, false crops it to fill the screen
  extension   optional format override
  ref         optional opaque caller reference echoed in results

-focus applies to every item.

Limit: maximum 100 items per batch; batches containing more than 100 items are
rejected before opening a connection.
`,
	"delete-batch": `Usage: unframeo [options] delete-batch

Reads newline-delimited media IDs (integers) or JSONL objects
({"media_id": <int64 or string>, "ref": "..."}; alias: "id") from standard
input and deletes them over a single connection to the frame, writing one JSON result
line per item to standard output.

Limit: maximum 100 items per batch; batches containing more than 100 items are
rejected before opening a connection.
`,
	"hide-batch": `Usage: unframeo [options] hide-batch

Reads newline-delimited media IDs (integers) or JSONL objects
({"media_id": <int64 or string>, "ref": "..."}; alias: "id") from standard
input and hides them over a single connection to the frame, writing one JSON result line
per item to standard output.

Limit: maximum 100 items per batch; batches containing more than 100 items are
rejected before opening a connection.
`,
}

func parseTakenJSON(raw json.RawMessage) (time.Time, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return time.Time{}, nil
	}
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return time.Time{}, err
		}
		return parseTaken(s)
	}
	var ms int64
	if err := json.Unmarshal(raw, &ms); err != nil {
		return time.Time{}, fmt.Errorf("taken %s: expected integer Unix milliseconds or RFC3339 string", string(raw))
	}
	if ms == 0 {
		return time.Time{}, nil
	}
	return time.UnixMilli(ms).UTC(), nil
}

// jsonID is a 64-bit id read from JSON as either a number or a string holding
// one. Ids go past 2^53, where a JavaScript number or jq 1.6 rounds them, so the
// output writes them as strings, and input has to take back what output gave.
type jsonID int64

func (j *jsonID) UnmarshalJSON(b []byte) error {
	raw := bytes.TrimSpace(b)
	if len(raw) > 0 && raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return err
		}
		raw = []byte(s)
	}
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil {
		return fmt.Errorf("id %s: expected a 64-bit integer, as a number or a string", string(b))
	}
	*j = jsonID(n)
	return nil
}

type batchItem struct {
	Ref       string          `json:"ref,omitempty"`
	Path      string          `json:"path"`
	ID        *jsonID         `json:"id,omitempty"`
	MediaID   *jsonID         `json:"media_id,omitempty"`
	Taken     json.RawMessage `json:"taken,omitempty"`
	Caption   string          `json:"caption,omitempty"`
	Fit       *bool           `json:"fit,omitempty"`
	Extension string          `json:"extension,omitempty"`
}

type batchIDItem struct {
	Ref      string  `json:"ref,omitempty"`
	ID       *jsonID `json:"id,omitempty"`
	MediaID  *jsonID `json:"media_id,omitempty"`
	resolved int64
}

type batchResult struct {
	Ref     string `json:"ref,omitempty"`
	Path    string `json:"path,omitempty"`
	ID      int64  `json:"id,string,omitempty"`
	MediaID int64  `json:"media_id,string,omitempty"`
	OK      bool   `json:"ok"`
	Error   string `json:"error,omitempty"`
}

func resolveBatchID(id, mediaID *jsonID) (int64, error) {
	if id != nil && mediaID != nil && *id != *mediaID {
		return 0, fmt.Errorf("conflicting id (%d) and media_id (%d)", *id, *mediaID)
	}
	if mediaID != nil {
		return int64(*mediaID), nil
	}
	if id != nil {
		return int64(*id), nil
	}
	return 0, nil
}

// readBatchLines collects non-empty trimmed lines from r up to maxBatchItems.
// Returning an error as soon as item maxBatchItems+1 appears ensures oversized
// batches fail cleanly before connecting to a frame.
func readBatchLines(r io.Reader, cmdName string) ([][]byte, error) {
	reader := bufio.NewReader(r)
	var lines [][]byte
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("reading %s input: %w", cmdName, err)
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			if len(lines) >= maxBatchItems {
				return nil, fmt.Errorf("%s: batch exceeds maximum of %d items (rejected before connecting)", cmdName, maxBatchItems)
			}
			lines = append(lines, trimmed)
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	return lines, nil
}

type parsedSendItem struct {
	raw   batchItem
	id    int64
	taken time.Time
}

func parseSendBatch(r io.Reader) ([]parsedSendItem, error) {
	lines, err := readBatchLines(r, "send-batch")
	if err != nil {
		return nil, err
	}
	items := make([]parsedSendItem, 0, len(lines))
	for i, line := range lines {
		var item batchItem
		if err := json.Unmarshal(line, &item); err != nil {
			return nil, fmt.Errorf("send-batch line %d: %w", i+1, err)
		}
		id, err := resolveBatchID(item.ID, item.MediaID)
		if err != nil {
			return nil, fmt.Errorf("send-batch line %d: %w", i+1, err)
		}
		var taken time.Time
		if len(bytes.TrimSpace(item.Taken)) > 0 {
			taken, err = parseTakenJSON(item.Taken)
			if err != nil {
				return nil, fmt.Errorf("send-batch line %d: %w", i+1, err)
			}
		}
		items = append(items, parsedSendItem{raw: item, id: id, taken: taken})
	}
	return items, nil
}

func cmdSendBatch(ctx context.Context, cfg *config.Config, o *options, args []string) error {
	if len(args) > 0 {
		return errors.New("usage: unframeo send-batch")
	}
	items, err := parseSendBatch(o.in)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}

	var (
		c        *frameo.Client
		failed   int
		firstErr error
	)
	defer func() {
		if c != nil {
			_ = c.Close()
		}
	}()

	for i, entry := range items {
		sendErr, fatal := processBatchItem(ctx, cfg, o, &c, entry)
		if fatal != nil {
			// Every item still gets its line, so a caller matching results
			// to what it asked for is never left guessing.
			for _, left := range items[i+1:] {
				if werr := writeJSON(o.out, batchResult{
					Ref: left.raw.Ref, Path: left.raw.Path, ID: left.id, MediaID: left.id,
					Error: "not sent: " + fatal.Error(),
				}); werr != nil {
					return werr
				}
			}
			return fatal
		}
		if sendErr != nil {
			failed++
			if firstErr == nil {
				firstErr = sendErr
			}
		}
	}

	if failed > 0 {
		// Wrapped, so whatever reads the error, such as the hint at a missing
		// permission, still sees the frame's own answer.
		return fmt.Errorf("%d of %d batch items failed, the first with: %w", failed, len(items), firstErr)
	}
	return nil
}

func processBatchItem(ctx context.Context, cfg *config.Config, o *options, cp **frameo.Client, entry parsedSendItem) (itemErr, fatalErr error) {
	item := entry.raw
	res := batchResult{Ref: item.Ref, Path: item.Path, ID: entry.id, MediaID: entry.id}
	emitErr := func(err error) error {
		res.OK = false
		res.Error = err.Error()
		return writeJSON(o.out, res)
	}

	if strings.TrimSpace(item.Path) == "" {
		err := errors.New("missing path")
		if werr := emitErr(err); werr != nil {
			return nil, werr
		}
		return err, nil
	}
	if err := checkPhotoFile(item.Path); err != nil {
		if werr := emitErr(err); werr != nil {
			return nil, werr
		}
		return err, nil
	}

	taken := o.taken
	if !entry.taken.IsZero() {
		taken = entry.taken
	}

	if *cp == nil {
		c, _, err := connect(ctx, cfg, o)
		if err != nil {
			_ = emitErr(err)
			return err, err
		}
		*cp = c
	}

	caption := item.Caption
	if caption == "" {
		caption = o.caption
	}
	fit, scale := o.fit, o.scale
	if item.Fit != nil {
		// Photo.Scale overrides Photo.Fit, so the -scale given for the whole
		// batch is cleared for an item that says for itself.
		fit, scale = *item.Fit, frameo.ScaleDefault
	}

	id, err := (*cp).SendPhoto(ctx, frameo.Photo{
		ID:            entry.id,
		Path:          item.Path,
		Extension:     item.Extension,
		Taken:         taken,
		Caption:       caption,
		Fit:           fit,
		Scale:         scale,
		Center:        o.focus,
		SingleSegment: o.singleSegment,
	})
	if err != nil {
		if werr := emitErr(err); werr != nil {
			return nil, werr
		}
		return err, batchFatal(err)
	}

	res.ID = id
	res.MediaID = id
	res.OK = true
	if werr := writeJSON(o.out, res); werr != nil {
		return nil, werr
	}
	return nil, nil
}

// batchFatal says whether a failed send ends the batch, returning the error if
// so. A photo refused before anything was sent, or one the frame refused for
// itself, leaves the connection usable for the next. A refusal that would apply
// to every photo, such as a missing permission, ends it: the frame only says so
// after a photo has been uploaded in full, and there is no sense uploading the
// rest only to hear the same. Anything else is the connection failing.
func batchFatal(err error) error {
	var pfe *frameo.PhotoFileError
	if errors.As(err, &pfe) {
		return nil
	}
	var fe *frameo.FrameError
	if errors.As(err, &fe) {
		switch fe.Code {
		case pb.Error_MISSING_PERMISSION, pb.Error_UNAUTHORIZED:
			return err
		}
		return nil
	}
	return err
}

func parseBatchIDs(r io.Reader, cmdName string) ([]batchIDItem, error) {
	lines, err := readBatchLines(r, cmdName)
	if err != nil {
		return nil, err
	}
	items := make([]batchIDItem, 0, len(lines))
	for i, line := range lines {
		var item batchIDItem
		if line[0] == '{' {
			if err := json.Unmarshal(line, &item); err != nil {
				return nil, fmt.Errorf("%s line %d: %w", cmdName, i+1, err)
			}
			id, err := resolveBatchID(item.ID, item.MediaID)
			if err != nil {
				return nil, fmt.Errorf("%s line %d: %w", cmdName, i+1, err)
			}
			if id == 0 {
				return nil, fmt.Errorf("%s line %d: missing media_id", cmdName, i+1)
			}
			item.resolved = id
		} else {
			var id jsonID
			err := id.UnmarshalJSON(line)
			if err != nil || id == 0 {
				return nil, fmt.Errorf("%s line %d: invalid media_id %q", cmdName, i+1, string(line))
			}
			item.resolved = int64(id)
		}
		items = append(items, item)
	}
	return items, nil
}

func cmdDeleteBatch(ctx context.Context, cfg *config.Config, o *options, args []string) error {
	return runIDBatch(ctx, cfg, o, "delete-batch", args, func(c *frameo.Client, ids []int64) error {
		return c.DeleteMedia(ctx, ids)
	})
}

func cmdHideBatch(ctx context.Context, cfg *config.Config, o *options, args []string) error {
	return runIDBatch(ctx, cfg, o, "hide-batch", args, func(c *frameo.Client, ids []int64) error {
		return c.SetMediaVisible(ctx, ids, false)
	})
}

func runIDBatch(ctx context.Context, cfg *config.Config, o *options, cmdName string, args []string, op func(*frameo.Client, []int64) error) error {
	if len(args) > 0 {
		return fmt.Errorf("usage: unframeo %s", cmdName)
	}
	items, err := parseBatchIDs(o.in, cmdName)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}

	c, _, err := connect(ctx, cfg, o)
	if err != nil {
		writeIDResults(o, items, err)
		return err
	}
	defer c.Close()

	ids := make([]int64, len(items))
	for i, item := range items {
		ids[i] = item.resolved
	}
	// The frame takes the ids as one request and answers for all of them at
	// once, so one refusal is reported against every item.
	opErr := op(c, ids)
	if werr := writeIDResults(o, items, opErr); werr != nil {
		return werr
	}
	return opErr
}

// writeIDResults writes one result line per item, all failed with err, or all
// done if err is nil.
func writeIDResults(o *options, items []batchIDItem, err error) error {
	errStr := ""
	if err != nil {
		errStr = err.Error()
	}
	for _, item := range items {
		if werr := writeJSON(o.out, batchResult{
			Ref:     item.Ref,
			ID:      item.resolved,
			MediaID: item.resolved,
			OK:      err == nil,
			Error:   errStr,
		}); werr != nil {
			return werr
		}
	}
	return nil
}
