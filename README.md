# python-multithreaded-webserver

A multithreaded static web server written in Python, using only the standard library (`socket` and `concurrent.futures`). It was built as an exercise to understand how HTTP works under the hood: sockets, request parsing, concurrency and resource management.

This project is the Python counterpart of the multithreaded static web server family, alongside:

- [java-multithreaded-webserver](https://github.com/alfonsof/java-multithreaded-webserver) — Java implementation
- [go-webserver](https://github.com/alfonsof/go-webserver) — Go implementation

## Features

- A `ThreadPoolExecutor` handles connections (32 worker threads by default).
- Hand-written HTTP/1.1 parser: request line and headers.
- `GET` and `HEAD` methods. Any other method returns `501`.
- Static file serving with MIME type detection and percent-decoding of URLs (`%20`, etc.).
- Files are streamed to the client in chunks (`file_buffer_size`), so large files are never loaded into memory.
- Hidden files and directories (names starting with `.`, or flagged as hidden on Windows) are never served or listed: they return `404`.
- HTML directory listings for directories without an `index.html` (can be disabled in `webserver.ini`).
- Directories requested without a trailing slash are redirected with `301`.
- Path traversal protection (`../`): paths escaping the document root return `403`.
- Per-connection timeout (`408 Request Timeout` if the request does not arrive in time) and header size limit.
- Status codes: `200`, `301`, `400`, `403`, `404`, `408`, `500` and `501`.
- Configuration through `webserver.ini` (port, document root, threads, timeouts and logging), with command-line overrides.
- Detailed logging to the console and to the `logs/` directory (rotating files, configurable console level).
- Unit test suite (`unittest`, no dependencies).

## Requirements

- **Python**: 3.8 or later.
- **Packages**: standard library only; no third-party Python packages or external binaries required.

## Usage

```bash
python webserver.py [port] [document_root]
```

Both arguments are optional and override the values in `webserver.ini` (see [Configuration](#configuration)). If the document root does not exist, it is created.

Example:

```bash
python webserver.py 9090 www
```

The repository includes a sample `www/index.html`, so it works right after cloning.

Open <http://localhost:9090> in your browser. Press `Ctrl+C` to stop the server.

## Configuration

Settings live in `webserver.ini`, next to `webserver.py`, and are read with the standard library's `configparser`:

```ini
[server]
host = 0.0.0.0
port = 9090
document_root = www
directory_listing = yes
max_workers = 32
socket_timeout = 10
max_header_bytes = 16384
file_buffer_size = 65536

[logging]
level = INFO
directory = logs
max_bytes = 5242880
backup_count = 5
```

Priority, highest first:

1. Command-line arguments (`port` and `document_root`).
2. The `LOG_LEVEL` environment variable (log level only).
3. `webserver.ini`.
4. Built-in defaults, used for any missing key or if the file does not exist.

`directory_listing` accepts `yes`/`no`, `y`/`n`, `true`/`false`, `on`/`off` or `1`/`0`. Relative paths in the file are resolved from the directory containing it, while paths given on the command line are relative to the current directory. Set `WEBSERVER_CONFIG=/path/to/other.ini` to load a different file. Invalid values (for example, a non-numeric port) stop the server at startup with an error message.

## Logging

Logging is configured with `logging.config.dictConfig` (see `setup_logging()` in `webserver.py`). On startup the server creates the log directory (`logs/` next to `webserver.py` by default, git-ignored) and writes to:

| Destination | Level | Content |
|---|---|---|
| Console | `INFO` by default | Access lines and server events |
| `logs/webserver.log` | `DEBUG` | Detailed server log: connections, parsed headers, resolved files, warnings and errors with stack traces |
| `logs/access.log` | `INFO` | One line per request: client, request, status, bytes sent and elapsed time |

Every line includes the worker thread name, and the detailed log also includes the function and line number. Rotation size and number of backups are set in `webserver.ini` (defaults: 5 MB and 5 backups).

To see everything on the console, set the `LOG_LEVEL` environment variable (it overrides `[logging] level`):

```bash
LOG_LEVEL=DEBUG python webserver.py
# Windows PowerShell
$env:LOG_LEVEL = "DEBUG"; python webserver.py
```

Example `logs/access.log`:

```
2026-12-01 22:17:22.316 | ThreadPoolExecutor-0_0 | 127.0.0.1 "GET /" 200 860B 139.2ms
2026-12-01 22:17:22.318 | ThreadPoolExecutor-0_1 | 127.0.0.1 "GET /missing" 404 185B 1.3ms
```

## Quick tests

```bash
# Normal request (200 - OK)
curl -i http://localhost:9090/

# Headers only (200 - OK)
curl -I http://localhost:9090/

# Not valid characters (400 - Bad Request)
curl -i http://localhost:9090/file%00.txt

# Path traversal attempt (403 - Forbidden)
curl -i --path-as-is http://localhost:9090/../../etc/passwd

# Missing file (404 - Not Found)
curl -i http://localhost:9090/does-not-exist.html

# Hidden file (404 - Not Found)
curl -i http://localhost:9090/.hidden-file

# Directory listing (a directory without index.html)
curl -i http://localhost:9090/test-files/

# Directory listing (a directory without index.html) redirect without trailing slash (301 - Moved Permanently) 
curl -i http://localhost:9090/test-files

# Request timeout (408): send an incomplete request and wait for socket_timeout seconds
python -c "import socket; s = socket.create_connection(('localhost', 9090)); s.sendall(b'GET / HTTP/1.1\r\nHost: x'); print(s.recv(1024).decode())"

# Not Implemented (501)
curl -i -X POST http://localhost:9090/
```

## Running the tests

The tests use only the standard library (`unittest`). From the repository root:

```bash
python -m unittest -v
```

They cover request parsing, response building, path resolution (including percent-decoding and path traversal), configuration loading (`webserver.ini`, command-line and environment overrides, invalid values), the request handler (status codes, MIME types, `HEAD`, directory listings, redirects, `408` timeouts, chunked streaming of large files, hidden files, logging), logging setup and concurrent clients. They run against temporary directories and sockets, so they do not need a running server or touch your `www/` and `logs/` directories.

If you prefer `pytest`, it discovers and runs the same tests with `pytest`.

## How it works

1. The main thread accepts connections on a TCP socket (`accept`). It wakes up every second even when nobody connects, so `Ctrl+C` is handled promptly (a blocking `accept()` cannot be interrupted on Windows).
2. Each connection is submitted to the thread pool.
3. The worker reads the headers up to the blank line (answering `408` if the client is too slow), parses the request and resolves the path inside the document root.
   - A file is streamed in chunks with its MIME type (`404` if it, or any directory above it, is hidden).
   - A directory without a trailing slash is redirected to the same URL with a slash.
   - A directory with a trailing slash serves its `index.html`, or an HTML listing if there is none and listings are enabled (otherwise `404`).
4. It sends the response and closes the connection (`Connection: close`).

## Known limitations

- No `keep-alive`: one connection per request.
- Directory listings show file names, modification dates and sizes only, with no sorting options.
- No `POST`, request bodies or HTTPS.
- On `Ctrl+C` the server waits for requests in progress (at most `socket_timeout` seconds for a stalled client) before exiting.
- Hidden files are always blocked, including useful ones such as `.well-known/`.

## License

This code is released under the MIT License. See LICENSE file.
