# mini-kafka

My practice repo. I am writing the storage part of a message broker by hand,
one small step at a time, to learn how a broker keeps messages on disk.

The real project is [acklog](https://github.com/yashsinha1702/acklog), a
broker that speaks the Kafka protocol. This repo is where I learn the ideas
under it.

## The steps

- [x] **Step 1: Store.** Add a message to a file and read it back.
- [ ] **Step 2: Index.** Find a message by its number without reading the
      whole file.
- [ ] **Step 3: Segment.** A store and its index working as one piece that
      closes when it is full.
- [ ] **Step 4: Log.** Many segments in a row: read any message, drop old
      ones.
- [ ] **Step 5: Crash check.** A checksum on every message, and a clean-up at
      startup that cuts off a half-written one.

## How a step works

Every step has a test file. The tests say what the code must do. The step is
done when they all pass.

```sh
go test                                  # run the tests
go test -v                               # same, and show each test by name
go test -run TestAMessageCanBeReadBack   # run one test
```

## Step 1: Store

A store is one file. Messages are added at the end, one after another, and
nothing already in the file is ever changed.

The problem to solve: messages have different lengths. So when the file is
read back, where does one message stop and the next one start?

One way is to write the length in front of every message:

```
position 0            position 9        position 16
|                     |                 |
[ 5 ][ h e l l o ]    [ 3 ][ a b c ]    [ 2 ][ h i ]
  |    |
  |    the message itself
  the length, always 4 bytes
```

`Append` returns the position where the message starts: 0, 9 and 16 in the
picture. `Read` is given a position. It reads the 4 length bytes there, and
then it knows how many more bytes to read.

The code goes in `store.go`. The four functions are already there, empty.

Things from Go's standard library that help:

| Need | Look at |
|---|---|
| Open a file, or create it | `os.OpenFile` with `os.O_RDWR` and `os.O_CREATE` |
| Find out how big a file is | `file.Stat()`, then `.Size()` |
| Write bytes at a place in the file | `file.WriteAt` |
| Read bytes from a place in the file | `file.ReadAt` |
| Turn a number into 4 bytes and back | `binary.BigEndian.PutUint32` and `binary.BigEndian.Uint32`, from `encoding/binary` |

Questions to think about while writing it:

- Why 4 bytes for the length, and not 1 or 2?
- What should `Read` do when the position is past the end of the file?
- After the program stops and starts again, how does `Append` know where the
  end of the file is?

## Step 2: Index

Every message gets a number: 0 for the first, 1 for the second, and so on. A
reader asks for "message 2", not for "the message at byte 19". So something
has to remember where each message starts. That is the index.

The index is a second file. It holds one entry per message, and the entry is
just the position of that message in the store:

```
store file:    [ 5 ][ h e l l o ]   [ 6 ][ a b c d e f ]   [ 2 ][ h i ]
position:      0                    9                      19

index file:    [ 0 ]   [ 9 ]   [ 19 ]        every entry takes 8 bytes
entry number:    0       1       2
```

The trick is that every entry takes the same space. So the entry for message
n starts at byte n x 8 of the index file, and the index can jump straight to
it:

```
"Where is message 2?"
   -> entry 2 starts at byte 2 x 8 = 16 of the index file
   -> the 8 bytes there say 19
   -> read the store at position 19
```

The code goes in `index.go`. It is very close to the store, so `store.go` is
the best place to look when the syntax is not clear.

What is new compared to the store:

| Need | Look at |
|---|---|
| Turn a position into 8 bytes and back | `binary.BigEndian.PutUint64` and `binary.BigEndian.Uint64` |
| Change a number's type for those two | `uint64(position)` and `int64(...)` |
| Make an error of your own | `errors.New("no message with that number")` |
| Work out how many entries a file holds | the file's size divided by 8 |

Questions to think about while writing it:

- Why 8 bytes for an entry, when the length in the store needed only 4?
- After a restart, how does `OpenIndex` know how many messages there are?
- `Position` is asked for a number that was never added. How can it tell?
