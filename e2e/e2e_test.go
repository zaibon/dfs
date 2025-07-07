package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zaibon/dfs/client"
	"github.com/zaibon/dfs/testutil"
)

func TestCreateFileAndGetFile(t *testing.T) {
	client, cleanup := testutil.StartSystem(t)
	t.Cleanup(cleanup)

	ctx := context.Background()

	filename := "/test/file1.txt"
	size := int64(128 * 1024 * 1024) // 128MB
	data := make([]byte, size)
	_, err := rand.Read(data)
	require.NoError(t, err, "failed to generate random data")

	err = client.Create(ctx, filename, data)
	require.NoError(t, err, "CreateFile failed")

	read, err := client.Read(ctx, filename)
	require.NoError(t, err, "GetFile failed")

	if !bytes.Equal(data, read) {
		h1 := sha256.Sum256(data)
		h2 := sha256.Sum256(read)
		t.Errorf("data mismatch: expected %s bytes, got %s bytes", hex.EncodeToString(h1[:]), hex.EncodeToString(h2[:]))
	}
}

func BenchmarkWriteRead(b *testing.B) {
	ctx := context.Background()
	mib := int64(1024 * 1024) // 1 MiB

	sizes := []int64{
		1 * mib,   // 1MB
		4 * mib,   // 4MB
		16 * mib,  // 16MB
		32 * mib,  // 32MB
		64 * mib,  // 64MB
		128 * mib, // 128MB
	}

	for _, size := range sizes {
		b.Run(fmt.Sprintf("%d_mib", size/mib), func(b *testing.B) {
			client, cleanup := testutil.StartSystem(b)
			b.Cleanup(cleanup)

			data := make([]byte, size)
			_, err := rand.Read(data)
			require.NoError(b, err, "failed to generate random data")

			benchmarkWriteRead(b, client, ctx, data)
		})
	}
}

func benchmarkWriteRead(b *testing.B, client *client.DFSClient, ctx context.Context, data []byte) {
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		filename := fmt.Sprintf("%s_%d.txt", "test", i)
		err := client.Create(ctx, filename, data)
		require.NoError(b, err, "CreateFile failed")

		read, err := client.Read(ctx, filename)
		require.NoError(b, err, "GetFile failed")
		assert.Equal(b, data, read, "data mismatch")
	}
}
