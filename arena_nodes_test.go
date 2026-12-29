package bigqueue

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestArenaCursorWriteFailureCanRetry(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	arenaSize := os.Getpagesize()
	q, err := NewMmapQueue(dir, SetArenaSize(arenaSize))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close() })

	const first = "committed message"
	if err := q.EnqueueString(first); err != nil {
		t.Fatal(err)
	}
	originalTail := q.tail
	originalID, originalOffset := q.md.getTail()

	// Fail after writing into the first two nodes, but before the new
	// record can be committed.
	blocker := filepath.Join(dir, "2_arena.dat")
	if err := os.Mkdir(blocker, 0700); err != nil {
		t.Fatal(err)
	}
	payload := strings.Repeat("x", 3*arenaSize)
	if err := q.EnqueueString(payload); err == nil {
		t.Fatal("expected enqueue to fail when opening the third arena")
	}
	if q.tail != originalTail {
		t.Fatal("failed write moved the in-memory tail")
	}
	if id, offset := q.md.getTail(); id != originalID || offset != originalOffset {
		t.Fatalf("failed write moved persisted tail to (%d,%d)", id, offset)
	}
	expectV1Message(t, q, first)
	if !q.IsEmpty() {
		t.Fatal("failed write published a partial message")
	}

	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if err := q.EnqueueString(payload); err != nil {
		t.Fatal(err)
	}
	expectV1Message(t, q, payload)
	if !q.IsEmpty() {
		t.Fatal("retry published extra data")
	}
}

func TestArenaRecoveryRejectsMissingUnreadFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	arenaSize := os.Getpagesize()
	q, err := NewMmapQueue(dir, SetArenaSize(arenaSize))
	if err != nil {
		t.Fatal(err)
	}
	if err := q.EnqueueString(strings.Repeat("x", 3*arenaSize-cInt64Size)); err != nil {
		_ = q.Close()
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(filepath.Join(dir, "1_arena.dat")); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewMmapQueue(dir, SetArenaSize(arenaSize))
	if reopened != nil {
		_ = reopened.Close()
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected a missing arena error, got %v", err)
	}
	expectV1ArenaAbsent(t, dir, 1)
}

func TestArenaRecoveryRepairsPartiallyCreatedTail(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	arenaSize := os.Getpagesize()
	q, err := NewMmapQueue(dir, SetArenaSize(arenaSize))
	if err != nil {
		t.Fatal(err)
	}
	message := v1InitialMessage(0)
	if err := q.EnqueueString(message); err != nil {
		_ = q.Close()
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}

	// A writer was killed after creating the next file at tail (1,0)
	// and before sizing it. The committed record is still in arena 0.
	tailFile := filepath.Join(dir, "1_arena.dat")
	if err := os.WriteFile(tailFile, nil, 0600); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewMmapQueue(dir, SetArenaSize(arenaSize))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	expectV1Message(t, reopened, message)
	const later = "after recovery"
	if err := reopened.EnqueueString(later); err != nil {
		t.Fatal(err)
	}
	expectV1Message(t, reopened, later)
}
