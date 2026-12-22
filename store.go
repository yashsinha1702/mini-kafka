package minikafka

import ( "errors"
			"os")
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
	file,err:= os.OpenFile(path,os.O_RDWR|os.O_CREATE|os.O_APPEND,0o644)
	if err != nil {
		return nil,err
	}
	info,err :=file.Stat()

	if err != nil {
		return nil,err
	}
	size :=info.Size()
	return &Store{file:file,size:size},nil
	
}

// Append adds one message to the end of the file. It returns the position
// where the message starts, which is the number of bytes that were in the
// file before it. Read needs that position to find the message again.
func (s *Store) Append(message []byte) (position int64, err error) {
	return 0, errors.New("Append is not written yet")
}

// Read returns the message that starts at position. The position must be one
// that Append returned.
func (s *Store) Read(position int64) ([]byte, error) {
	return nil, errors.New("Read is not written yet")
}

// Close closes the file. After Close the Store must not be used.
func (s *Store) Close() error {
	return errors.New("Close is not written yet")
}
