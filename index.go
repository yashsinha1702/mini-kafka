package minikafka

import "errors"

// An Index is a file that remembers where each message starts in the store.
// Messages are numbered 0, 1, 2 and so on, in the order they were added. The
// index holds one entry per message, and every entry takes the same number of
// bytes, so the entry for message n can be found without reading the others.
type Index struct {
	// TODO (step 2): what does an Index need to remember?
	// Hint: the open file, and how many entries are in it so far.
}

// OpenIndex opens the index file at path. If the file is not there yet, it
// is created. If it is there, the entries it already holds are kept.
func OpenIndex(path string) (*Index, error) {
	return nil, errors.New("OpenIndex is not written yet")
}

// Add stores the position of the next message. It returns the number that
// message got: 0 for the first one, 1 for the second, and so on.
func (idx *Index) Add(position int64) (int64, error) {
	return 0, errors.New("Add is not written yet")
}

// Position returns where the message with this number starts in the store.
// Asking for a number that was never added is an error.
func (idx *Index) Position(number int64) (int64, error) {
	return 0, errors.New("Position is not written yet")
}

// Count returns how many messages the index knows about.
func (idx *Index) Count() int64 {
	return 0
}

// Close closes the file. After Close the Index must not be used.
func (idx *Index) Close() error {
	return errors.New("Close is not written yet")
}
