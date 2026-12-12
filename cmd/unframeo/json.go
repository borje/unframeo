// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"encoding/json"
	"io"

	"github.com/borje/unframeo/internal/frameo/pb"
)

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

type jsonInfo struct {
	Frame          string `json:"frame"`
	Via            string `json:"via"`
	Name           string `json:"name"`
	Placement      string `json:"placement,omitempty"`
	ScreenWidth    int32  `json:"screen_width"`
	ScreenHeight   int32  `json:"screen_height"`
	MayView        bool   `json:"may_view"`
	MayManage      bool   `json:"may_manage"`
	MaxVideoWidth  int32  `json:"max_video_width,omitempty"`
	MaxVideoHeight int32  `json:"max_video_height,omitempty"`
}

func writeJSONInfo(w io.Writer, frame *link, info *pb.FrameInfo) error {
	out := jsonInfo{
		Frame:        frame.name,
		Via:          frame.via,
		Name:         info.GetName(),
		Placement:    info.GetPlacement(),
		ScreenWidth:  info.GetScreenWidth(),
		ScreenHeight: info.GetScreenHeight(),
		MayView:      info.GetHasPermissionViewPhotos(),
		MayManage:    info.GetHasPermissionManagePhotos(),
	}
	if cap := info.GetFrameCapabilities(); cap != nil {
		out.MaxVideoWidth = cap.GetMaxVideoWidth()
		out.MaxVideoHeight = cap.GetMaxVideoHeight()
	}
	return writeJSON(w, out)
}

type jsonSent struct {
	Frame string `json:"frame"`
	Path  string `json:"path"`
	ID    int64  `json:"id,string"`
}

func writeJSONSent(w io.Writer, frameName, path string, id int64) error {
	return writeJSON(w, jsonSent{
		Frame: frameName,
		Path:  path,
		ID:    id,
	})
}

type jsonMediaItem struct {
	MediaID       int64  `json:"media_id,string"`
	Type          int32  `json:"type"`
	Kind          string `json:"kind"`
	CaptureDateMs int64  `json:"capture_date_ms"`
	ReceiveDateMs int64  `json:"receive_date_ms"`
	IsVisible     bool   `json:"is_visible"`
}

func writeJSONList(w io.Writer, items []*pb.MediaMetaData) error {
	out := make([]jsonMediaItem, 0, len(items))
	for _, m := range items {
		out = append(out, jsonMediaItem{
			MediaID:       m.GetMediaId(),
			Type:          int32(m.GetType()),
			Kind:          mediaKind(m.GetType()),
			CaptureDateMs: m.GetCaptureDate(),
			ReceiveDateMs: m.GetReceiveDate(),
			IsVisible:     m.GetIsVisible(),
		})
	}
	return writeJSON(w, out)
}
