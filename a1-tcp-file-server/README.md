# A1 — Multithreaded TCP File Server

A TCP server that serves many clients concurrently (one thread per connection) and an
interactive client that exposes a shell-like prompt for operating on files stored on the
server. Standard library only — no third-party packages.

## Design in one screen

**Concurrency.** The server `accept()`s in a loop on the main thread and hands each new
connection to a `ClientThread` (`threading.Thread`). Every client is served independently and
keeps its own working directory for the life of the connection.

**Message framing over a byte stream.** TCP delivers a stream of bytes with no message
boundaries, so both sides agree on a per-connection random **EOF token** (10 bytes, e.g.
`<N48X9uPe>`). A message is everything up to the token. The receive routine
(`receive_message_ending_with_token`) reads `recv()` chunks until it finds the token and:

- returns the bytes *before* the token, and
- stashes the bytes *after* the token in a residual buffer (`last_chunk`) so that when two
  messages arrive glued together in one `recv()`, the leftover of the second isn't lost. The
  next call drains `last_chunk` before touching the socket again.

**Protocol handshake.** On connect, the server sends the 10-byte EOF token, then the listing of
its current working directory. After every command the server replies with the (possibly
error-prefixed) working-directory listing, so the client always shows fresh state.

## Commands

| Command | Args | Effect (on the server) |
| --- | --- | --- |
| `cd <dir>` | 1 | change working directory (`..` for parent) |
| `mkdir <name>` | 1 | make a sub-directory |
| `rm <name>` | 1 | remove a file or directory |
| `ul <file>` | 1 | upload a local file to the server |
| `dl <file>` | 1 | download a server file to the client |
| `wordcount <file>` | 1 | count of unique whitespace-separated words |
| `wordsort <file>` | 1 | unique words, sorted alphabetically |
| `search <file> <w1,w2>` | 2 | per-word occurrence counts (case-sensitive) |
| `split <file> <s1,s2>` | 2 | split file on separators into `<name>_split_N` files |
| `exit` | 0 | close the connection |

## Run it

**Server** (listens on `0.0.0.0:65432`):

```bash
./run_server.sh
# or:  python3 server/server.py
```

Set `USE_TEMP_DIR=1` to serve each connection from a throwaway temp directory instead of the
process's real working directory — handy for experimenting without leaving files behind:

```bash
USE_TEMP_DIR=1 ./run_server.sh
```

**Client:**

```bash
python3 client/client.py
```

> Note: `run_client()` in `client/client.py` has the server address hard-coded to
> `172.17.0.2:65432` (the Docker bridge address it was tested against in the course). To talk to
> a server on your machine, change `HOST` to `127.0.0.1`. The class itself takes
> `Client(host, port)`, so the address is not baked into the protocol.

### In Docker

```bash
docker build -t distsys-file-server .
docker run --rm -p 65432:65432 distsys-file-server
```

## Test

An end-to-end test boots the real server in a background thread and drives it with the real
client over loopback, asserting on returned values (word count, sort, search, split, and a
byte-exact upload/download round trip). It runs the server with `USE_TEMP_DIR=1`, so it never
touches real files.

```bash
python3 test_file_server.py        # prints "PASS: test_file_server_commands"
# or, if pytest is installed:
pytest test_file_server.py
```

The commands are deliberately paced with a 1-second server-side sleep (kept from the original
assignment spec), so a full run takes a few seconds.

## Manual test transcript

A quick session against a locally running server (`USE_TEMP_DIR=1`):

```
$ mkdir workdir
Current Directory: /tmp/.../:
|
-- workdir
$ cd workdir
Current Directory: /tmp/.../workdir:
|
$ ul sample.txt
Current Directory: /tmp/.../workdir:
|
-- sample.txt
$ wordcount sample.txt
3
$ wordsort sample.txt
['alpha', 'beta', 'gamma']
$ search sample.txt beta,gamma
{'beta': 2, 'gamma': 3}
$ split sample.txt beta
3
$ exit
Exiting the application.
```
