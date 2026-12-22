package minikafka

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// These tests say what an Index must do. Step 2 is done when all of them pass.

// ---- helpers ----

// newIndexPath returns the path of an index file that does not exist yet, in
// a folder that is deleted when the test ends.
func newIndexPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "messages.index")
}

// openIndex opens an index and closes it again when the test ends.
func openIndex(t *testing.T, path string) *Index {
	t.Helper()
	idx, err := OpenIndex(path)
	if err != nil {
		t.Fatalf("opening the index: %v", err)
	}
	if idx == nil {
		t.Fatalf("OpenIndex returned no index and no error")
	}
	t.Cleanup(func() { idx.Close() })
	return idx
}

// mustAdd adds a position and returns the number the message got.
func mustAdd(t *testing.T, idx *Index, position int64) int64 {
	t.Helper()
	number, err := idx.Add(position)
	if err != nil {
		t.Fatalf("adding position %d: %v", position, err)
	}
	return number
}

// mustFind looks up a message number and checks the position is the one
// expected.
func mustFind(t *testing.T, idx *Index, number int64, want int64) {
	t.Helper()
	got, err := idx.Position(number)
	if err != nil {
		t.Fatalf("looking up message %d: %v", number, err)
	}
	if got != want {
		t.Fatalf("message %d: got position %d, want %d", number, got, want)
	}
}

// ---- adding and looking up ----

func TestMessagesAreNumberedFromZero(t *testing.T) {
	idx := openIndex(t, newIndexPath(t))

	for want := int64(0); want < 3; want++ {
		number := mustAdd(t, idx, want*10)
		if number != want {
			t.Fatalf("a message got number %d, want %d", number, want)
		}
	}
}

func TestAPositionCanBeLookedUpByNumber(t *testing.T) {
	idx := openIndex(t, newIndexPath(t))

	positions := []int64{0, 9, 19, 300, 70000}
	for _, position := range positions {
		mustAdd(t, idx, position)
	}

	// Last to first, then first to last.
	for number := len(positions) - 1; number >= 0; number-- {
		mustFind(t, idx, int64(number), positions[number])
	}
	for number := range positions {
		mustFind(t, idx, int64(number), positions[number])
	}
}

func TestCountSaysHowManyMessagesAreKnown(t *testing.T) {
	idx := openIndex(t, newIndexPath(t))

	if count := idx.Count(); count != 0 {
		t.Fatalf("a new index says it knows %d messages, want 0", count)
	}
	for want := int64(1); want <= 4; want++ {
		mustAdd(t, idx, want*100)
		if count := idx.Count(); count != want {
			t.Fatalf("after %d messages the index says it knows %d", want, count)
		}
	}
}

// A store file can grow past 4 GB, and 4 bytes cannot hold a number that
// big. So an entry needs more than 4 bytes.
func TestVeryLargePositionsFit(t *testing.T) {
	idx := openIndex(t, newIndexPath(t))

	positions := []int64{4294967296, 5000000000, 1 << 40}
	for _, position := range positions {
		mustAdd(t, idx, position)
	}
	for number, position := range positions {
		mustFind(t, idx, int64(number), position)
	}
}

// ---- asking for what is not there ----

func TestLookingUpInAnEmptyIndexIsAnError(t *testing.T) {
	idx := openIndex(t, newIndexPath(t))

	if _, err := idx.Position(0); err == nil {
		t.Fatalf("looking up message 0 in an empty index gave no error")
	}
}

func TestLookingUpANumberThatWasNeverAddedIsAnError(t *testing.T) {
	idx := openIndex(t, newIndexPath(t))
	for i := int64(0); i < 3; i++ {
		mustAdd(t, idx, i*10)
	}

	// The index holds messages 0, 1 and 2.
	for _, number := range []int64{3, 100, -1} {
		if _, err := idx.Position(number); err == nil {
			t.Fatalf("looking up message %d, which was never added, gave no error", number)
		}
	}
}

// ---- closing and opening again ----

func TestTheIndexIsStillThereAfterReopening(t *testing.T) {
	path := newIndexPath(t)

	first, err := OpenIndex(path)
	if err != nil {
		t.Fatalf("opening the index: %v", err)
	}
	mustAdd(t, first, 0)
	mustAdd(t, first, 9)
	mustAdd(t, first, 19)
	if err := first.Close(); err != nil {
		t.Fatalf("closing the index: %v", err)
	}

	second := openIndex(t, path)
	if count := second.Count(); count != 3 {
		t.Fatalf("after reopening, the index says it knows %d messages, want 3", count)
	}
	mustFind(t, second, 0, 0)
	mustFind(t, second, 1, 9)
	mustFind(t, second, 2, 19)

	// The next message carries on from where the numbers stopped.
	if number := mustAdd(t, second, 40); number != 3 {
		t.Fatalf("after reopening, the next message got number %d, want 3", number)
	}
	mustFind(t, second, 3, 40)
}

// If every entry takes the same space, the entry for message n starts at
// n times that space. That is what lets the index jump straight to it.
func TestEveryEntryTakesTheSameSpace(t *testing.T) {
	path := newIndexPath(t)

	first, err := OpenIndex(path)
	if err != nil {
		t.Fatalf("opening the index: %v", err)
	}
	mustAdd(t, first, 7)
	if err := first.Close(); err != nil {
		t.Fatalf("closing the index: %v", err)
	}
	one := fileSize(t, path)
	if one == 0 {
		t.Fatalf("the file is empty after one entry was added and the index was closed")
	}

	second, err := OpenIndex(path)
	if err != nil {
		t.Fatalf("opening the index again: %v", err)
	}
	// A small position, a middle one and a very large one.
	mustAdd(t, second, 0)
	mustAdd(t, second, 123456)
	mustAdd(t, second, 1<<40)
	mustAdd(t, second, 99)
	if err := second.Close(); err != nil {
		t.Fatalf("closing the index: %v", err)
	}
	five := fileSize(t, path)

	if five != 5*one {
		t.Fatalf("one entry takes %d bytes, but five entries take %d bytes, want %d", one, five, 5*one)
	}
}

// fileSize returns how many bytes a file holds.
func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("looking at the file: %v", err)
	}
	return info.Size()
}

// ---- the index and the store together ----

// This is what the index is for: finding message number n in a store without
// reading the messages before it.
func TestTheIndexFindsMessagesInAStore(t *testing.T) {
	store := openStore(t, newStorePath(t))
	idx := openIndex(t, newIndexPath(t))

	// 100 messages of different lengths.
	messages := make([][]byte, 100)
	for i := range messages {
		messages[i] = []byte(fmt.Sprintf("message number %d %s", i, strings.Repeat("x", i%13)))
		position := mustAppend(t, store, messages[i])
		number := mustAdd(t, idx, position)
		if number != int64(i) {
			t.Fatalf("message %d got number %d in the index", i, number)
		}
	}

	for _, number := range []int64{57, 0, 99, 13} {
		position, err := idx.Position(number)
		if err != nil {
			t.Fatalf("looking up message %d: %v", number, err)
		}
		mustRead(t, store, position, messages[number])
	}
}
