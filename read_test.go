package claimcheck_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"gocloud.dev/blob"
	"gocloud.dev/blob/memblob"

	claimcheck "github.com/peczenyj/go-claimcheck"
)

func TestRead_RoundTrip(t *testing.T) {
	t.Parallel()

	bucket := memblob.OpenBucket(nil)

	t.Cleanup(func() { _ = bucket.Close() })

	ctx := context.Background()
	opts := claimcheck.Options{}

	in := []*claimcheck.Message{{Body: []byte("one")}, {Body: []byte("two")}}
	cm, err := claimcheck.Offload(ctx, bucket, opts, in)
	require.NoError(t, err)

	out, err := claimcheck.Read(ctx, bucket, cm, opts)
	require.NoError(t, err)
	require.Len(t, out, 2)
	require.Equal(t, "one", string(out[0].Body))
	require.Equal(t, "two", string(out[1].Body))
}

func TestRead_MaxBatchSize(t *testing.T) {
	t.Parallel()

	bucket := memblob.OpenBucket(nil)

	t.Cleanup(func() { _ = bucket.Close() })

	ctx := context.Background()

	msgs := []*claimcheck.Message{{Body: []byte("a sizable body of bytes")}}
	cm, err := claimcheck.Offload(ctx, bucket, claimcheck.Options{}, msgs)
	require.NoError(t, err)

	_, err = claimcheck.Read(ctx, bucket, cm, claimcheck.Options{MaxBatchSize: 4})
	require.ErrorIs(t, err, claimcheck.ErrBatchTooLarge)
}

func TestRead_MaxDownloadSize(t *testing.T) {
	t.Parallel()

	bucket := memblob.OpenBucket(nil)

	t.Cleanup(func() { _ = bucket.Close() })

	ctx := context.Background()

	msgs := []*claimcheck.Message{{Body: []byte("a sizable body of bytes")}}
	cm, err := claimcheck.Offload(ctx, bucket, claimcheck.Options{}, msgs)
	require.NoError(t, err)

	_, err = claimcheck.Read(ctx, bucket, cm, claimcheck.Options{MaxDownloadSize: 4})
	require.ErrorIs(t, err, claimcheck.ErrBatchTooLarge)
}

func TestRead_VerifyChecksum_OK(t *testing.T) {
	t.Parallel()

	bucket := memblob.OpenBucket(nil)

	t.Cleanup(func() { _ = bucket.Close() })

	ctx := context.Background()
	opts := claimcheck.Options{VerifyChecksum: true}

	cm, err := claimcheck.Offload(ctx, bucket, opts, []*claimcheck.Message{{Body: []byte("ok")}})
	require.NoError(t, err)

	out, err := claimcheck.Read(ctx, bucket, cm, opts)
	require.NoError(t, err)
	require.Len(t, out, 1)
}

func TestRead_VerifyChecksum_Mismatch(t *testing.T) {
	t.Parallel()

	bucket := memblob.OpenBucket(nil)

	t.Cleanup(func() { _ = bucket.Close() })

	ctx := context.Background()
	opts := claimcheck.Options{VerifyChecksum: true}

	cm, err := claimcheck.Offload(ctx, bucket, opts, []*claimcheck.Message{{Body: []byte("ok")}})
	require.NoError(t, err)

	// Corrupt the stored blob in place but keep it valid JSON so it reaches EOF.
	tampered := []byte("{\"Body\":\"dHdv\"}\n")
	require.NoError(t, bucket.WriteAll(ctx, cm.Key, tampered, &blob.WriterOptions{ContentType: cm.ContentType}))

	_, err = claimcheck.Read(ctx, bucket, cm, opts)
	require.ErrorIs(t, err, claimcheck.ErrChecksumMismatch)
}

// https://github.com/peczenyj/go-claimcheck/issues/51
// Verification was requested but the control message has no usable MD5 (e.g. an
// S3 multipart upload populates no MD5). Fail closed rather than silently
// skipping verification.
func TestRead_VerifyChecksum_UnavailableErrors(t *testing.T) {
	t.Parallel()

	bucket := memblob.OpenBucket(nil)

	t.Cleanup(func() { _ = bucket.Close() })

	ctx := context.Background()

	cm, err := claimcheck.Offload(ctx, bucket, claimcheck.Options{}, []*claimcheck.Message{{Body: []byte("ok")}})
	require.NoError(t, err)

	cm.Checksum = "" // no MD5 available

	_, err = claimcheck.Read(ctx, bucket, cm, claimcheck.Options{VerifyChecksum: true})
	require.ErrorIs(t, err, claimcheck.ErrChecksumUnavailable)
}

func TestRead_VerifyChecksum_AllowMissing(t *testing.T) {
	t.Parallel()

	bucket := memblob.OpenBucket(nil)

	t.Cleanup(func() { _ = bucket.Close() })

	ctx := context.Background()

	cm, err := claimcheck.Offload(ctx, bucket, claimcheck.Options{}, []*claimcheck.Message{{Body: []byte("ok")}})
	require.NoError(t, err)

	cm.Checksum = "" // no MD5 available

	// Fails by default
	_, err = claimcheck.Read(ctx, bucket, cm, claimcheck.Options{VerifyChecksum: true})
	require.ErrorIs(t, err, claimcheck.ErrChecksumUnavailable)

	// Succeeds when AllowMissingChecksum is true
	out, err := claimcheck.Read(ctx, bucket, cm, claimcheck.Options{VerifyChecksum: true, AllowMissingChecksum: true})
	require.NoError(t, err)
	require.Len(t, out, 1)
}

// https://github.com/peczenyj/go-claimcheck/issues/51
// A non-hex-MD5 checksum (e.g. a multipart ETag "<hex>-<n>") is unverifiable too.
func TestRead_VerifyChecksum_NonHexErrors(t *testing.T) {
	t.Parallel()

	bucket := memblob.OpenBucket(nil)

	t.Cleanup(func() { _ = bucket.Close() })

	ctx := context.Background()

	cm, err := claimcheck.Offload(ctx, bucket, claimcheck.Options{}, []*claimcheck.Message{{Body: []byte("ok")}})
	require.NoError(t, err)

	cm.Checksum = "d41d8cd98f00b204e9800998ecf8427e-2" // multipart-style ETag

	_, err = claimcheck.Read(ctx, bucket, cm, claimcheck.Options{VerifyChecksum: true})
	require.ErrorIs(t, err, claimcheck.ErrChecksumUnavailable)
}

// Without VerifyChecksum, a missing MD5 is fine — reads are unaffected.
func TestRead_NoVerify_MissingChecksumOK(t *testing.T) {
	t.Parallel()

	bucket := memblob.OpenBucket(nil)

	t.Cleanup(func() { _ = bucket.Close() })

	ctx := context.Background()

	cm, err := claimcheck.Offload(ctx, bucket, claimcheck.Options{}, []*claimcheck.Message{{Body: []byte("ok")}})
	require.NoError(t, err)

	cm.Checksum = ""

	out, err := claimcheck.Read(ctx, bucket, cm, claimcheck.Options{})
	require.NoError(t, err)
	require.Len(t, out, 1)
}
