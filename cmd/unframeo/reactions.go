// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/borje/unframeo/internal/config"
	"github.com/borje/unframeo/internal/frameo"
)

// defaultCLISettle is how long reactions waits for more after the last
// message from the frame, unless -wait says otherwise.
const defaultCLISettle = time.Second

func cmdReactions(ctx context.Context, cfg *config.Config, o *options, args []string) error {
	if len(args) > 0 {
		return errors.New("usage: unframeo [-ack] [-json] [-wait <dur>] reactions")
	}
	settle := o.wait
	if settle <= 0 {
		settle = defaultCLISettle
	}

	c, frame, err := connect(ctx, cfg, o)
	if err != nil {
		return err
	}
	defer c.Close()

	reactions, _, err := c.DrainReactions(ctx, settle)
	if err != nil {
		return err
	}

	// What was collected is written before any of it is acknowledged: once
	// acknowledged, the frame forgets a reaction, so one that failed to reach
	// the output would be gone.
	if err := writeReactions(o, frame, reactions); err != nil {
		return err
	}
	if !o.ack || len(reactions) == 0 {
		return nil
	}
	ids := make([]uint64, 0, len(reactions))
	for _, r := range reactions {
		ids = append(ids, r.AcknowledgeID)
	}
	if err := c.Acknowledge(ctx, ids); err != nil {
		return &exitError{code: exitAckFailed, err: fmt.Errorf(
			"the reactions above were collected in full, but acknowledging them failed, "+
				"so the frame may or may not still hold them: %w", err)}
	}
	if !o.jsonOut {
		fmt.Fprintf(o.out, "Acknowledged %d %s on %s.\n", len(ids), plural("reaction", len(ids)), frame)
	}
	return nil
}

func writeReactions(o *options, frame *link, reactions []frameo.Reaction) error {
	if o.jsonOut {
		if reactions == nil {
			reactions = []frameo.Reaction{}
		}
		return writeJSON(o.out, reactions)
	}
	if len(reactions) == 0 {
		_, err := fmt.Fprintf(o.out, "No queued reactions on %s.\n", frame)
		return err
	}
	fmt.Fprintf(o.out, "%d %s queued on %s:\n", len(reactions), plural("reaction", len(reactions)), frame)
	// The first column is what ack-reactions takes.
	fmt.Fprintf(o.out, "  %-20s  %-20s  %-10s  %s\n", "acknowledge_id", "media_id", "reaction", "time")
	for _, r := range reactions {
		if _, err := fmt.Fprintf(o.out, "  %-20d  %-20d  %-10s  %s\n",
			r.AcknowledgeID, r.MediaID, r.Label, listedTime(r.TimestampMs)); err != nil {
			return err
		}
	}
	return nil
}

// ackIDStrings writes acknowledge ids as strings, for JSON readers that would
// round them as numbers.
func ackIDStrings(ids []uint64) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = strconv.FormatUint(id, 10)
	}
	return out
}

func cmdAckReactions(ctx context.Context, cfg *config.Config, o *options, args []string) error {
	rawIDs := args
	if len(rawIDs) == 0 {
		data, err := io.ReadAll(o.in)
		if err != nil {
			return fmt.Errorf("reading acknowledge ids: %w", err)
		}
		rawIDs = strings.Fields(string(data))
	}
	if len(rawIDs) == 0 {
		return errors.New("usage: unframeo ack-reactions <acknowledge_id>...")
	}

	ids := make([]uint64, 0, len(rawIDs))
	for _, s := range rawIDs {
		id, err := strconv.ParseUint(s, 0, 64)
		if err != nil {
			return fmt.Errorf("acknowledge id %q: %w", s, err)
		}
		ids = append(ids, id)
	}

	c, frame, err := connect(ctx, cfg, o)
	if err != nil {
		return err
	}
	defer c.Close()

	if err := c.Acknowledge(ctx, ids); err != nil {
		return err
	}
	if o.jsonOut {
		return writeJSON(o.out, struct {
			Frame        string   `json:"frame"`
			Acknowledged []string `json:"acknowledged"`
		}{
			Frame:        frame.name,
			Acknowledged: ackIDStrings(ids),
		})
	}
	fmt.Fprintf(o.out, "Acknowledged %d %s on %s.\n", len(ids), plural("reaction", len(ids)), frame)
	return nil
}
