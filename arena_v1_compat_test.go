package bigqueue

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestArenaV1Compatibility can run each phase in a separate binary. Copy this
// test into a v1 checkout to run seed and verify there and resume in the
// current checkout, all against the same BIGQUEUE_V1_TEST_DIR.
func TestArenaV1Compatibility(t *testing.T) {
	t.Parallel()

	if phase := os.Getenv("BIGQUEUE_V1_TEST_PHASE"); phase != "" {
		dir := os.Getenv("BIGQUEUE_V1_TEST_DIR")
		if dir == "" {
			t.Fatal("BIGQUEUE_V1_TEST_DIR is required for a separate compatibility phase")
		}
		runArenaV1Phase(t, dir, phase)
		return
	}

	dir := t.TempDir()
	for _, phase := range []string{"seed", "resume", "verify"} {
		runArenaV1Phase(t, dir, phase)
	}
}

func runArenaV1Phase(t *testing.T, dir, phase string) {
	t.Helper()
	q, err := NewMmapQueue(dir, SetArenaSize(os.Getpagesize()), SetMaxInMemArenas(3),
		SetMaxArenasToKeep(1), SetPeriodicFlushOps(0), SetPeriodicFlushDuration(0))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := q.Close(); err != nil {
			t.Errorf("closing the queue after %s: %v", phase, err)
		}
	}()

	slow := openV1Consumer(t, q, "slow")
	fast := openV1Consumer(t, q, "fast")
	switch phase {
	case "seed":
		seedArenaV1(t, q, slow, fast, dir)
	case "resume":
		resumeArenaV1(t, q, slow, fast, dir)
	case "verify":
		verifyArenaV1(t, q, slow, fast)
	default:
		t.Fatalf("unknown compatibility phase %q", phase)
	}
	if err := q.Flush(); err != nil {
		t.Fatal(err)
	}
}

func seedArenaV1(t *testing.T, q *MmapQueue, slow, fast *Consumer, dir string) {
	t.Helper()
	for id := range 8 {
		if err := q.EnqueueString(v1InitialMessage(id)); err != nil {
			t.Fatal(err)
		}
	}
	expectV1InitialRange(t, q, 0, 4)
	expectV1InitialRange(t, slow, 0, 3)
	expectV1InitialRange(t, fast, 0, 6)
	q.GC()
	expectV1ArenaAbsent(t, dir, 0)
	expectV1ArenaAbsent(t, dir, 1)
	// Every record fills an arena, so the persisted tail is (8, 0).
	expectV1ArenaAbsent(t, dir, 8)
}

func resumeArenaV1(t *testing.T, q *MmapQueue, slow, fast *Consumer, dir string) {
	t.Helper()
	expectV1InitialRange(t, q, 4, 5)
	expectV1InitialRange(t, slow, 3, 4)
	expectV1InitialRange(t, fast, 6, 7)
	// A second handle for the same name must see the advanced cursor.
	expectV1InitialRange(t, openV1Consumer(t, q, "fast"), 7, 8)
	if _, err := q.FromConsumer("forked", fast); err != nil {
		t.Fatal(err)
	}

	for _, message := range v1AppendedMessages() {
		if err := q.Enqueue([]byte(message)); err != nil {
			t.Fatal(err)
		}
	}
	q.GC()
	expectV1ArenaAbsent(t, dir, 2)
}

func verifyArenaV1(t *testing.T, q *MmapQueue, slow, fast *Consumer) {
	t.Helper()
	forked := openV1Consumer(t, q, "forked")
	expectV1InitialRange(t, q, 5, 8)
	expectV1InitialRange(t, slow, 4, 8)
	for _, consumer := range []v1StringConsumer{q, slow, fast, forked} {
		for _, message := range v1AppendedMessages() {
			expectV1Message(t, consumer, message)
		}
		if !consumer.IsEmpty() {
			t.Fatal("unexpected data after the last appended message")
		}
	}

	const reply = "written after reopening"
	if err := q.EnqueueString(reply); err != nil {
		t.Fatal(err)
	}
	expectV1Message(t, fast, reply)
}

type v1StringConsumer interface {
	DequeueString() (string, error)
	IsEmpty() bool
}

func openV1Consumer(t *testing.T, q *MmapQueue, name string) *Consumer {
	t.Helper()
	consumer, err := q.NewConsumer(name)
	if err != nil {
		t.Fatal(err)
	}
	return consumer
}

func v1InitialMessage(id int) string {
	return strings.Repeat(string(rune('A'+id)), os.Getpagesize()-cInt64Size)
}

func v1AppendedMessages() []string {
	// The large record spans more arenas than the mmap limit and leaves
	// three bytes of padding before the next record's length prefix.
	return []string{strings.Repeat("x", 4*os.Getpagesize()-cInt64Size-3), "after padding", ""}
}

func expectV1InitialRange(t *testing.T, consumer v1StringConsumer, start, end int) {
	t.Helper()
	for id := start; id < end; id++ {
		expectV1Message(t, consumer, v1InitialMessage(id))
	}
}

func expectV1Message(t *testing.T, consumer v1StringConsumer, want string) {
	t.Helper()
	got, err := consumer.DequeueString()
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("payload mismatch (got %d bytes, want %d)", len(got), len(want))
	}
}

func expectV1ArenaAbsent(t *testing.T, dir string, id int) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, fmt.Sprintf("%d_arena.dat", id))); !os.IsNotExist(err) {
		t.Fatalf("arena %d should be absent, got %v", id, err)
	}
}
