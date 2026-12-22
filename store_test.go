package minikafka

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// These tests say what a Store must do. Step 1 is done when all of them pass.

// ---- helpers ----

// newStorePath returns the path of a store file that does not exist yet, in a
// folder that is deleted when the test ends.
func newStorePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "messages.store")
}

// openStore opens a store and closes it again when the test ends.
func openStore(t *testing.T, path string) *Store {
	t.Helper()
	s, err := OpenStore(path)
	if err != nil {
		t.Fatalf("opening the store: %v", err)
	}
	if s == nil {
		t.Fatalf("OpenStore returned no store and no error")
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// mustAppend adds a message and returns its position.
func mustAppend(t *testing.T, s *Store, message []byte) int64 {
	t.Helper()
	position, err := s.Append(message)
	if err != nil {
		t.Fatalf("appending %s: %v", show(message), err)
	}
	return position
}

// mustRead reads the message at a position and checks it is the one expected.
func mustRead(t *testing.T, s *Store, position int64, want []byte) {
	t.Helper()
	got, err := s.Read(position)
	if err != nil {
		t.Fatalf("reading at position %d: %v", position, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("reading at position %d: got %s, want %s", position, show(got), show(want))
	}
}

// show describes a message for an error text: the message itself if it is
// short, and only its size if it is long.
func show(message []byte) string {
	if len(message) > 40 {
		return fmt.Sprintf("a message of %d bytes", len(message))
	}
	return fmt.Sprintf("%q", message)
}

// ---- adding and reading ----

func TestAMessageCanBeReadBack(t *testing.T) {
	s := openStore(t, newStorePath(t))

	position := mustAppend(t, s, []byte("hello"))

	mustRead(t, s, position, []byte("hello"))
}

func TestTheFirstMessageStartsAtPositionZero(t *testing.T) {
	s := openStore(t, newStorePath(t))

	position := mustAppend(t, s, []byte("first"))

	if position != 0 {
		t.Fatalf("the first message is at position %d, want 0", position)
	}
}

func TestEachMessageStartsAfterTheOneBefore(t *testing.T) {
	s := openStore(t, newStorePath(t))

	last := int64(-1)
	for i := 0; i < 5; i++ {
		position := mustAppend(t, s, []byte("message"))
		if position <= last {
			t.Fatalf("message %d is at position %d, but the one before it was at %d", i, position, last)
		}
		last = position
	}
}

// The sizes are chosen so that a length kept in 1 byte (up to 255) or in
// 2 bytes (up to 65,535) is not enough.
func TestMessagesOfManySizesCanBeReadBackInAnyOrder(t *testing.T) {
	s := openStore(t, newStorePath(t))

	sizes := []int{1, 5, 255, 256, 300, 65535, 65536, 70000}
	messages := make([][]byte, len(sizes))
	positions := make([]int64, len(sizes))
	for i, size := range sizes {
		// Every message is filled with its own letter, so a mix-up shows.
		messages[i] = bytes.Repeat([]byte{byte('a' + i)}, size)
		positions[i] = mustAppend(t, s, messages[i])
	}

	// Last to first, then first to last.
	for i := len(sizes) - 1; i >= 0; i-- {
		mustRead(t, s, positions[i], messages[i])
	}
	for i := range sizes {
		mustRead(t, s, positions[i], messages[i])
	}
}

func TestAnEmptyMessageIsStillAMessage(t *testing.T) {
	s := openStore(t, newStorePath(t))

	before := mustAppend(t, s, []byte("before"))
	empty := mustAppend(t, s, []byte{})
	after := mustAppend(t, s, []byte("after"))

	if !(before < empty && empty < after) {
		t.Fatalf("positions are %d, %d and %d, but each should be higher than the one before", before, empty, after)
	}
	mustRead(t, s, before, []byte("before"))
	mustRead(t, s, empty, []byte{})
	mustRead(t, s, after, []byte("after"))
}

// A sender often reuses its buffer for the next message. What the store read
// back must be what was sent, not what the buffer holds now.
func TestTheStoreKeepsItsOwnCopyOfAMessage(t *testing.T) {
	s := openStore(t, newStorePath(t))

	message := []byte("original")
	position := mustAppend(t, s, message)
	copy(message, "CHANGED!")

	mustRead(t, s, position, []byte("original"))
}

// ---- closing and opening again ----

func TestMessagesAreStillThereAfterReopening(t *testing.T) {
	path := newStorePath(t)

	first, err := OpenStore(path)
	if err != nil {
		t.Fatalf("opening the store: %v", err)
	}
	one := mustAppend(t, first, []byte("one"))
	two := mustAppend(t, first, []byte("two"))
	if err := first.Close(); err != nil {
		t.Fatalf("closing the store: %v", err)
	}

	second := openStore(t, path)
	mustRead(t, second, one, []byte("one"))
	mustRead(t, second, two, []byte("two"))
}

func TestNewMessagesGoAfterTheOldOnes(t *testing.T) {
	path := newStorePath(t)

	first, err := OpenStore(path)
	if err != nil {
		t.Fatalf("opening the store: %v", err)
	}
	old := mustAppend(t, first, []byte("old message"))
	if err := first.Close(); err != nil {
		t.Fatalf("closing the store: %v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("looking at the store file: %v", err)
	}
	size := info.Size()
	if size == 0 {
		t.Fatalf("the file is empty after the store was closed, so the message never reached it")
	}

	second := openStore(t, path)
	position := mustAppend(t, second, []byte("new message"))
	if position != size {
		t.Fatalf("after reopening, the new message is at position %d, want %d (the size of the file)", position, size)
	}
	mustRead(t, second, old, []byte("old message"))
	mustRead(t, second, position, []byte("new message"))
}

// ---- reading where there is nothing ----

func TestReadingFromAnEmptyStoreIsAnError(t *testing.T) {
	s := openStore(t, newStorePath(t))

	if _, err := s.Read(0); err == nil {
		t.Fatalf("reading from an empty store gave no error")
	}
}

func TestReadingPastTheEndIsAnError(t *testing.T) {
	s := openStore(t, newStorePath(t))
	mustAppend(t, s, []byte("the only message"))

	for _, position := range []int64{1 << 20, 1 << 40} {
		if _, err := s.Read(position); err == nil {
			t.Fatalf("reading at position %d, far past the end, gave no error", position)
		}
	}
}
