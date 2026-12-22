# mini-kafka

My practice repo. I am writing the storage part of a message broker by hand,
one small step at a time, to learn how a broker keeps messages on disk.

The real project is [acklog](https://github.com/yashsinha1702/acklog), a
broker that speaks the Kafka protocol. This repo is where I learn the ideas
under it.

## The steps

- [ ] **Step 1: Store.** Add a message to a file and read it back.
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
