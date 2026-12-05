package claimcheck

import (
	"context"
	"crypto/md5" //nolint:gosec // MD5 is the object stores' Content-MD5 integrity checksum, not a security primitive
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"strconv"
	"time"

	"gocloud.dev/blob"
)

// Offload writes msgs as a single blob to bucket and returns the ControlMessage
// describing it. The blob key is opts.KeyPrefix + opts.KeyFunc(msgs).
func Offload(ctx context.Context, bucket *blob.Bucket, opts Options, msgs []*Message) (cm ControlMessage, err error) {
	opts.SetDefaults()

	start := time.Now()
	key := opts.KeyPrefix + opts.KeyFunc(msgs)

	defer func() {
		opts.Observer.OffloadDone(ctx, OffloadInfo{
			Key:       key,
			MsgCount:  len(msgs),
			Bytes:     cm.FileSize,
			Encoding:  opts.Transformer.ContentEncoding(),
			StartTime: start,
			Duration:  time.Since(start),
			Err:       err,
		})
	}()

	var blobMeta map[string]string

	now := time.Now().UTC().Format(time.RFC3339)
	if opts.InjectBlobMetadata {
		blobMeta = map[string]string{
			"msg_count":  strconv.Itoa(len(msgs)),
			"created_at": now,
		}
	}

	size, checksum, err := writeBlob(ctx, bucket, key, opts, msgs, blobMeta)
	if err != nil {
		return ControlMessage{}, err
	}

	return ControlMessage{
		Version:         Version,
		Key:             key,
		MessageCount:    len(msgs),
		ContentType:     opts.Serializer.ContentType(),
		ContentEncoding: opts.Transformer.ContentEncoding(),
		FileSize:        size,
		Checksum:        checksum,
		CreatedAt:       now,
	}, nil
}

// writeBlob encodes msgs through the transformer into the blob named key and
// returns the stored size and its hex MD5. On any failure after the blob
// writer is created, it best-effort deletes the blob and joins the delete
// error to the cause.
func writeBlob(
	ctx context.Context,
	bucket *blob.Bucket,
	key string,
	opts Options,
	msgs []*Message,
	blobMeta map[string]string,
) (size int64, checksum string, err error) {
	w, err := bucket.NewWriter(ctx, key, &blob.WriterOptions{
		ContentType: opts.Serializer.ContentType(),
		Metadata:    blobMeta,
	})
	if err != nil {
		return 0, "", fmt.Errorf("claimcheck: create blob writer: %w", err)
	}

	// Track size and MD5 locally to avoid a redundant Attributes network call.
	//nolint:gosec // MD5 is the checksum object stores report (Content-MD5): integrity, not a security primitive
	twrapper := &trackingWriter{w: w, h: md5.New()}

	tw, err := opts.Transformer.WrapWriter(twrapper)
	if err != nil {
		_ = w.Close()
		delErr := bucket.Delete(ctx, key)

		return 0, "", errors.Join(fmt.Errorf("claimcheck: wrap writer: %w", err), delErr)
	}

	if err := opts.Serializer.Encode(tw, msgs); err != nil {
		_ = tw.Close()
		_ = w.Close()
		delErr := bucket.Delete(ctx, key)

		return 0, "", errors.Join(fmt.Errorf("claimcheck: encode messages: %w", err), delErr)
	}

	if err := tw.Close(); err != nil {
		_ = w.Close()
		delErr := bucket.Delete(ctx, key)

		return 0, "", errors.Join(fmt.Errorf("claimcheck: close transformer: %w", err), delErr)
	}

	if err := w.Close(); err != nil {
		delErr := bucket.Delete(ctx, key)

		return 0, "", errors.Join(fmt.Errorf("claimcheck: close blob writer: %w", err), delErr)
	}

	return twrapper.n, hex.EncodeToString(twrapper.h.Sum(nil)), nil
}

type trackingWriter struct {
	w io.Writer
	h hash.Hash
	n int64
}

func (t *trackingWriter) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	if n > 0 {
		_, _ = t.h.Write(p[:n])
		t.n += int64(n)
	}

	//nolint:wrapcheck // io.Writer contract: the wrapped writer's error is returned as it is
	return n, err
}
