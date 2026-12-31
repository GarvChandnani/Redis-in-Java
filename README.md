[![CodeCrafters progress](https://backend.codecrafters.io/progress/redis/3d9631db-1145-4f16-8d63-4394b358a8ca)](https://app.codecrafters.io/users/GarvChandnani?r=2qF)

# Redis in Java

A small, in-memory Redis-compatible server written in Java. This project was
built as part of CodeCrafters' [Build Your Own Redis challenge](https://codecrafters.io/challenges/redis),
as a hands-on implementation of the Redis wire protocol and core data
structures. It supports a focused subset of Redis commands rather than the
complete Redis feature set.

## What it supports

| Area | Commands and behavior |
| --- | --- |
| Connection and strings | `PING`, `ECHO`, `SET`, `GET`, `TYPE` |
| Lists | `LPUSH`, `RPUSH`, `LRANGE`, `LLEN`, `LPOP`, `BLPOP` |
| Streams | `XADD`, `XRANGE`, `XREAD` |

Stream support includes explicit and generated IDs, range boundaries (`-` and
`+`), multiple streams in one `XREAD`, blocking reads with a timeout or
indefinitely, and `$` to begin a blocking read after the stream's current tail.

## Requirements

- JDK 25. The project targets Java 25 and uses preview features at compile and
  run time.
- Maven.
- Optional: `redis-cli` or another RESP2-capable client for sending commands.

## Build and run

### Linux, macOS, WSL, or Git Bash

From the repository root, run:

```sh
sh ./your_program.sh
```

The script packages the application with Maven and launches the server. It
listens on TCP port `6379` and keeps running in the foreground. Stop it with
Ctrl+C.

### Windows PowerShell

You can run the packaged application directly:

```powershell
mvn -B package "-Ddir=target\redis-build"
java --enable-preview -jar target\redis-build\codecrafters-redis.jar
```

The server listens on port `6379`. Keep this terminal open while using a client
from another terminal.

## Send commands

With the server running, connect using `redis-cli`:

```sh
redis-cli -h 127.0.0.1 -p 6379
```

You can also send a single command without entering the interactive prompt:

```sh
redis-cli -h 127.0.0.1 -p 6379 PING
```

### Strings

```text
PING
ECHO hello
SET greeting hello
GET greeting
SET temporary value PX 5000
TYPE greeting
```

`PX` sets a key's expiry in milliseconds. Expired string values are treated as
missing.

### Lists

```text
RPUSH jobs first second
LPUSH jobs urgent
LRANGE jobs 0 -1
LLEN jobs
LPOP jobs
LPOP jobs 2
BLPOP jobs 1.5
```

`BLPOP` takes a timeout in seconds. A timeout of `0` waits indefinitely; a
positive timeout returns a null array if no list item arrives in time.

### Streams

Add entries with an explicit ID:

```text
XADD measurements 0-1 temperature 21 humidity 40
XADD measurements 0-2 temperature 22 humidity 38
```

IDs can also be generated with `*` or with a millisecond component and
auto-generated sequence, such as `1000-*`.

Read an inclusive ID range. `-` means the beginning of the stream and `+` means
the end:

```text
XRANGE measurements - +
XRANGE measurements 0-1 0-2
```

Read entries with IDs strictly greater than the supplied ID:

```text
XREAD STREAMS measurements 0-0
```

For multiple streams, put all keys first and then one starting ID per key:

```text
XREAD STREAMS measurements alerts 0-0 0-5
```

Use `BLOCK` to wait for new entries. A positive timeout is in milliseconds;
`0` means wait indefinitely. `$` uses each stream's current tail as the
starting ID, so only entries added after the read begins are returned:

```text
XREAD BLOCK 1000 STREAMS measurements 0-2
XREAD BLOCK 0 STREAMS measurements $
```

For a blocking read that waits for new data, issue the `XREAD` from one client
and add an entry from another client. When a positive timeout expires without
new entries, the server returns a null array.

## How it works

The entry point is `src/main/java/Main.java`.

1. The server opens a TCP socket on port `6379` and starts a handler thread for
   each client connection.
2. The handler reads commands as RESP2 arrays of bulk strings. It validates
   the framing and turns each array into command arguments.
3. A command dispatcher selects the implementation for the requested command.
   Responses are serialized back into RESP2 and written to the same connection.
4. Strings, lists, and streams are stored in in-memory maps. Stream and list
   operations coordinate concurrent clients; `XADD` wakes blocked `XREAD`
   clients when it adds an entry.

The data is not persisted: restarting the server clears all keys. This
implementation does not include Redis features such as authentication,
replication, databases, transactions, or the full command set.

## Project files

- `src/main/java/Main.java` — server, RESP handling, command implementations,
  and in-memory data structures.
- `pom.xml` — Java/Maven build configuration and executable JAR assembly.
- `your_program.sh` — local build-and-run script used by the CodeCrafters
  environment.

## Run the CodeCrafters tests

If you have the CodeCrafters CLI configured for this challenge, submit the
current solution with:

```sh
codecrafters submit
```
