package mediaengine

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"blob-flow/internal/media/domain"
)

type Storage interface {
	Download(context.Context, string, string, string, int64, io.Writer) error
	PutVariant(context.Context, string, string, string, string) (string, int64, error)
}

type Engine struct {
	Objects        Storage
	DeliveryBucket string
	RecordAttempt  func(context.Context, domain.Job, string, string) error
}

type profileVariant struct {
	name          string
	edge, quality int
}

func (e Engine) Process(ctx context.Context, job domain.Job) (domain.Output, error) {
	if job.Profile != 1 || job.Size <= 0 || job.Size > 250<<20 || (job.Kind == "image" && job.Size > 20<<20) {
		return domain.Output{}, domain.ErrInvalidMedia
	}
	dir, err := os.MkdirTemp("", "blob-media-")
	if err != nil {
		return domain.Output{}, err
	}
	defer os.RemoveAll(dir)
	input := filepath.Join(dir, "source")
	file, err := os.Create(input)
	if err != nil {
		return domain.Output{}, err
	}
	downloadErr := e.Objects.Download(ctx, job.Bucket, job.Key, job.Version, job.Size, file)
	if err = errors.Join(downloadErr, file.Close()); err != nil {
		return domain.Output{}, err
	}
	output := domain.Output{}
	var variants []profileVariant
	if job.Kind == "video" {
		frame := filepath.Join(dir, "frame.png")
		output, err = videoFrame(ctx, input, frame)
		input = frame
		variants = []profileVariant{{"poster", 320, 75}, {"poster_large", 720, 80}}
	} else {
		output, err = imageInfo(ctx, input, job.MIME)
		variants = []profileVariant{{"thumb", 256, 75}, {"display", 1440, 80}}
		if job.Purpose == "avatar" {
			variants = []profileVariant{{"thumb", 128, 75}, {"display", 512, 80}}
		}
	}
	if err != nil {
		return domain.Output{}, err
	}
	prefix := fmt.Sprintf("%s/%s/%d/%s/", job.Visibility, job.FileID, job.Profile, job.Lease)
	if err := e.RecordAttempt(ctx, job, e.DeliveryBucket, prefix); err != nil {
		return domain.Output{}, err
	}
	for _, variant := range variants {
		outputPath := filepath.Join(dir, variant.name+".webp")
		options := fmt.Sprintf("[Q=%d,keep=none]", variant.quality)
		target := variant.edge
		args := []string{"--vips-concurrency=1", "--output", outputPath + options}
		if job.Purpose == "avatar" {
			target = min(target, output.Width, output.Height)
			args = append(args, "--smartcrop", "centre")
		}
		args = append(args, "--size", fmt.Sprintf("%dx%d>", target, target), input)
		_, err = run(ctx, "vipsthumbnail", args...)
		if err != nil {
			return domain.Output{}, err
		}
		w, h, err := dimensions(ctx, outputPath)
		if err != nil {
			return domain.Output{}, err
		}
		if w > variant.edge || h > variant.edge {
			return domain.Output{}, errors.New("derivative exceeded configured dimensions")
		}
		key := prefix + variant.name + ".webp"
		cache := "private, max-age=60"
		if job.Visibility == "public" {
			cache = "public, max-age=86400, immutable"
		}
		version, size, err := e.Objects.PutVariant(ctx, e.DeliveryBucket, key, outputPath, cache)
		if err != nil {
			return domain.Output{}, err
		}
		output.Variants = append(output.Variants, domain.Variant{Name: variant.name, Bucket: e.DeliveryBucket, Key: key, Version: version, Width: w, Height: h, Size: size})
	}
	return output, nil
}

func imageInfo(ctx context.Context, path, mime string) (domain.Output, error) {
	f, err := os.Open(path)
	if err != nil {
		return domain.Output{}, err
	}
	defer f.Close()
	header := make([]byte, 512)
	n, err := f.Read(header)
	if err != nil || n < 12 || http.DetectContentType(header[:n]) != mime {
		return domain.Output{}, domain.ErrInvalidMedia
	}
	switch mime {
	case "image/webp":
		if n >= 21 && string(header[12:16]) == "VP8X" && header[20]&2 != 0 {
			return domain.Output{}, domain.ErrInvalidMedia
		}
	case "image/png":
		if _, err := f.Seek(8, io.SeekStart); err != nil {
			return domain.Output{}, err
		}
		if !staticPNG(f) {
			return domain.Output{}, domain.ErrInvalidMedia
		}
	case "image/jpeg":
	default:
		return domain.Output{}, domain.ErrInvalidMedia
	}
	w, h, err := dimensions(ctx, path)
	if err != nil {
		return domain.Output{}, err
	}
	if int64(w)*int64(h) > 40_000_000 {
		return domain.Output{}, domain.ErrInvalidMedia
	}
	orientation, _ := headerInt(ctx, path, "orientation")
	if orientation >= 5 && orientation <= 8 {
		w, h = h, w
	}
	return domain.Output{Width: w, Height: h}, nil
}

func staticPNG(f *os.File) bool {
	var chunk [8]byte
	for range 1024 {
		if _, err := io.ReadFull(f, chunk[:]); err != nil {
			return false
		}
		switch string(chunk[4:]) {
		case "acTL":
			return false
		case "IDAT":
			return true
		}
		size := int64(binary.BigEndian.Uint32(chunk[:4]))
		if _, err := f.Seek(size+4, io.SeekCurrent); err != nil {
			return false
		}
	}
	return false
}

func dimensions(ctx context.Context, path string) (int, int, error) {
	w, err := headerInt(ctx, path, "width")
	if err != nil {
		return 0, 0, err
	}
	h, err := headerInt(ctx, path, "height")
	if err != nil {
		return 0, 0, err
	}
	if w <= 0 || h <= 0 || w > 65535 || h > 65535 {
		return 0, 0, domain.ErrInvalidMedia
	}
	return w, h, nil
}

func headerInt(ctx context.Context, path, field string) (int, error) {
	data, err := run(ctx, "vipsheader", "-f", field, path)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(string(data)))
}

func run(ctx context.Context, command string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, command, args...)
	stdout := boundedBuffer{limit: 64 << 10}
	cmd.Stdout = &stdout
	cmd.Stderr = io.Discard
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() > 0 {
		return nil, domain.ErrInvalidMedia
	}
	if err != nil {
		return nil, err
	}
	return stdout.Bytes(), nil
}

type boundedBuffer struct {
	bytes.Buffer
	limit int
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	n := min(len(p), b.limit-b.Len())
	_, _ = b.Buffer.Write(p[:n])
	return len(p), nil
}
