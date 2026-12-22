package minikafka

import (
	"os"
)

import "encoding/binary"

// A Store is one file that messages are added to, one after another.
// Nothing already in the file is ever changed. New messages only go at the
// end.
type Store struct {
	// TODO (step 1): what does a Store need to remember?
	// Hint: the open file, and how many bytes are in it so far.
	file *os.File
	size int64
}

// OpenStore opens the file at path. If the file is not there yet, it is
// created. If it is there, new messages must go after the ones it already
// holds.
func OpenStore(path string) (*Store, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()

	if err != nil {
		return nil, err
	}
	size := info.Size()
	return &Store{file: file, size: size}, nil

}

// Append adds one message to the end of the file. It returns the position
// where the message starts, which is the number of bytes that were in the
// file before it. Read needs that position to find the message again.
func (s *Store) Append(message []byte) (position int64, err error) {

	position = s.size

	record := make([]byte, 4+len(message))

	binary.BigEndian.PutUint32(record, uint32(len(message)))

	copy(record[4:], message)

	_, err = s.file.WriteAt(record, position)

	if err != nil {
		return 0, err
	}

	s.size += int64(len(record))
	return position, nil
}

// Read returns the message that starts at position. The position must be one
// that Append returned.
func (s *Store) Read(position int64) ([]byte, error) {

	head := make([]byte, 4)

	_, err := s.file.ReadAt(head, position)

	if err != nil {
		return nil, err
	}

	length := binary.BigEndian.Uint32(head)
	message := make([]byte, length)

	_, err = s.file.ReadAt(message, position+4)

	if err != nil {
		return nil, err
	}

	return message, nil

}

// Close closes the file. After Close the Store must not be used.
func (s *Store) Close() error {
	return s.file.Close()
}
