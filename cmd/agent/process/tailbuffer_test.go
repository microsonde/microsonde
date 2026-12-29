package process_test

import (
	"testing"

	"github.com/microsonde/microsonde/cmd/agent/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTailBuffer(t *testing.T) {
	t.Parallel()

	t.Run("handles empty write and partial fill", func(t *testing.T) {
		t.Parallel()

		b := process.NewTailBuffer(8)
		n, err := b.Write(nil)
		require.NoError(t, err)
		assert.Zero(t, n)

		n, err = b.Write([]byte("abc"))
		require.NoError(t, err)
		assert.Equal(t, 3, n)
		assert.Equal(t, "abc", b.String())
	})

	t.Run("wraps and keeps only last N bytes", func(t *testing.T) {
		t.Parallel()

		b := process.NewTailBuffer(4)
		_, err := b.Write([]byte("ab"))
		require.NoError(t, err)
		_, err = b.Write([]byte("cde"))
		require.NoError(t, err)
		assert.Equal(t, "bcde", b.String())

		_, err = b.Write([]byte("123456"))
		require.NoError(t, err)
		assert.Equal(t, "3456", b.String())
	})

	t.Run("drops truncated leading UTF-8 bytes", func(t *testing.T) {
		t.Parallel()

		b := process.NewTailBuffer(3)
		_, err := b.Write([]byte("a€b"))
		require.NoError(t, err)
		assert.Equal(t, "b", b.String())
	})
}
