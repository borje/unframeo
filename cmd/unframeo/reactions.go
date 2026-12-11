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

func cmdReactions(ctx context.Context, cfg *config.Config, o *options) error {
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
	if o.ack && len(reactions) > 0 {
		ids := make([]uint64, 0, len(reactions))
		for _, r := range reactions {
			ackID := r.AcknowledgeID
			if ackID == 0 {
				ackID = r.ID
			}
			ids = append(ids, ackID)
		}
		if err := c.Acknowledge(ctx, ids); err != nil {
			return err
		}
	}

	if o.jsonOut {
		if reactions == nil {
			reactions = []frameo.Reaction{}
		}
		return writeJSON(o.out, reactions)
	}
	if len(reactions) == 0 {
		fmt.Fprintf(o.out, "No queued reactions on %s.\n", frame)
		return nil
	}
	fmt.Fprintf(o.out, "%d queued reaction(s) on %s:\n", len(reactions), frame)
	fmt.Fprintf(o.out, "  %-20s  %-20s  %-10s  %s\n", "id", "media_id", "reaction", "time")
	for _, r := range reactions {
		fmt.Fprintf(o.out, "  %-20d  %-20d  %-10s  %s\n",
			r.ID, r.MediaID, r.Label, listedTime(r.TimestampMs))
	}
	return nil
}

func cmdAckReactions(ctx context.Context, cfg *config.Config, o *options, args []string) error {
	rawIDs := args
	if len(rawIDs) == 0 {
		data, err := io.ReadAll(o.in)
		if err != nil {
			return fmt.Errorf("reading reaction IDs: %w", err)
		}
		rawIDs = strings.Fields(string(data))
	}
	if len(rawIDs) == 0 {
		return errors.New("usage: unframeo ack-reactions <id>...")
	}

	ids := make([]uint64, 0, len(rawIDs))
	for _, s := range rawIDs {
		id, err := strconv.ParseUint(s, 0, 64)
		if err != nil {
			return fmt.Errorf("reaction id %q: %w", s, err)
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
			Acknowledged []uint64 `json:"acknowledged"`
		}{
			Frame:        frame.name,
			Acknowledged: ids,
		})
	}
	fmt.Fprintf(o.out, "Acknowledged %d reaction(s) on %s.\n", len(ids), frame)
	return nil
}
