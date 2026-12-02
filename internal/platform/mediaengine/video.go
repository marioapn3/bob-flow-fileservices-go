package mediaengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"blob-flow/internal/media/domain"
)

type probe struct {
	Format struct {
		Duration string `json:"duration"`
	} `json:"format"`
	Streams []struct {
		Index, Width, Height int
		CodecName            string `json:"codec_name"`
		CodecType            string `json:"codec_type"`
		FrameRate            string `json:"avg_frame_rate"`
		SAR                  string `json:"sample_aspect_ratio"`
		Disposition          struct {
			Attached int `json:"attached_pic"`
		}
		SideData []struct{ Rotation float64 } `json:"side_data_list"`
	}
}

func videoFrame(ctx context.Context, input, output string) (domain.Output, error) {
	file, err := os.Open(input)
	if err != nil {
		return domain.Output{}, err
	}
	var header [12]byte
	_, readErr := io.ReadFull(file, header[:])
	file.Close()
	if readErr != nil {
		return domain.Output{}, domain.ErrInvalidMedia
	}
	switch string(header[4:8]) {
	case "ftyp", "moov", "mdat", "wide", "free", "skip":
	default:
		return domain.Output{}, domain.ErrInvalidMedia
	}
	probeCtx, cancelProbe := context.WithTimeout(ctx, 5*time.Second)
	data, err := run(probeCtx, "ffprobe", "-v", "error", "-protocol_whitelist", "file,pipe", "-format_whitelist", "mov",
		"-max_alloc", "67108864", "-probesize", "2000000", "-analyzeduration", "3000000",
		"-show_format", "-show_streams", "-of", "json", input)
	cancelProbe()
	if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return domain.Output{}, domain.ErrInvalidMedia
	}
	if err != nil {
		return domain.Output{}, err
	}
	var metadata probe
	if json.Unmarshal(data, &metadata) != nil || len(metadata.Streams) > 8 {
		return domain.Output{}, domain.ErrInvalidMedia
	}
	duration, err := strconv.ParseFloat(metadata.Format.Duration, 64)
	if err != nil || math.IsNaN(duration) || duration <= 0 || duration > 600 {
		return domain.Output{}, domain.ErrInvalidMedia
	}
	for _, stream := range metadata.Streams {
		if stream.CodecType != "video" || stream.Disposition.Attached != 0 {
			continue
		}
		w, h := stream.Width, stream.Height
		if stream.CodecName != "h264" || w <= 0 || h <= 0 || max(w, h) > 4096 || min(w, h) > 2160 || !frameRateOK(stream.FrameRate) ||
			(stream.SAR != "" && stream.SAR != "1:1" && stream.SAR != "N/A") {
			return domain.Output{}, domain.ErrInvalidMedia
		}
		for _, side := range stream.SideData {
			rotation := math.Abs(side.Rotation)
			if math.Mod(rotation, 90) != 0 {
				return domain.Output{}, domain.ErrInvalidMedia
			}
			if math.Mod(rotation, 180) == 90 {
				w, h = h, w
			}
		}
		edge := min(max(w, h), 720)
		seek := fmt.Sprintf("%.3f", min(2, duration/3))
		for _, timestamp := range []string{seek, "0"} {
			frameCtx, cancelFrame := context.WithTimeout(ctx, 8*time.Second)
			_, err = run(frameCtx, "ffmpeg", "-nostdin", "-v", "error", "-xerror", "-protocol_whitelist", "file,pipe", "-format_whitelist", "mov",
				"-max_alloc", "67108864", "-threads", "2", "-ss", timestamp, "-i", input, "-map", fmt.Sprintf("0:%d", stream.Index),
				"-an", "-sn", "-dn", "-filter_threads", "1", "-vf", fmt.Sprintf("scale=%d:%d:force_original_aspect_ratio=decrease", edge, edge),
				"-frames:v", "1", "-threads", "1", "-y", output)
			cancelFrame()
			if err == nil {
				if _, _, verifyErr := dimensions(ctx, output); verifyErr == nil {
					return domain.Output{Width: w, Height: h, DurationMS: max(1, int64(duration*1000))}, nil
				}
			}
			if ctx.Err() != nil {
				return domain.Output{}, ctx.Err()
			}
		}
		return domain.Output{}, domain.ErrInvalidMedia
	}
	return domain.Output{}, domain.ErrInvalidMedia
}

func frameRateOK(value string) bool {
	n, d, ok := strings.Cut(value, "/")
	numerator, e1 := strconv.ParseFloat(n, 64)
	denominator, e2 := strconv.ParseFloat(d, 64)
	return ok && e1 == nil && e2 == nil && numerator > 0 && denominator > 0 && numerator/denominator <= 120
}
