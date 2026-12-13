#!/usr/bin/env python3
"""Multithreaded static web server (socket + ThreadPoolExecutor).

Usage: python webserver.py [port] [document_root]

Settings are read from webserver.ini (next to this file, or the path given in
the WEBSERVER_CONFIG environment variable). Priority, highest first:
command-line arguments, the LOG_LEVEL environment variable, webserver.ini,
built-in defaults.

Logging goes to the console and to the log directory (logs/ by default).

How it works: the main thread accepts connections and hands each one to a pool of
worker threads. A worker reads the request, maps the URL to a file below the document
root and answers with the file, a directory index, a redirect or an error. Only GET and
HEAD are supported, and every connection is closed after one response.

The file is organised from top to bottom as: constants, configuration, logging, HTTP
response building, request parsing, path handling and security checks, directory
listings, replies, connection handling and server startup.
"""
import configparser
import html
import logging
import logging.config
import logging.handlers
import mimetypes
import os
import socket
import stat
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import BinaryIO, Dict, Optional, Tuple
from urllib.parse import quote, unquote

# Directory of this file: where webserver.ini is looked for by default.
BASE_DIR = Path(__file__).resolve().parent
# Configuration file used when the WEBSERVER_CONFIG environment variable is not set.
DEFAULT_CONFIG_FILE = BASE_DIR / "webserver.ini"
# Valid values for the log level (the [logging] level setting and LOG_LEVEL).
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
# How often (seconds) the accept loop wakes up so Ctrl+C is noticed: a blocking accept()
# cannot be interrupted on Windows.
ACCEPT_POLL_INTERVAL = 1.0

# Built-in default settings, used for anything webserver.ini does not set. Every value is a
# string because configparser stores strings; load_config() converts and validates them.
DEFAULTS = {
    "server": {
        "host": "0.0.0.0",
        "port": "9090",
        "document_root": "www",
        "directory_listing": "yes",
        "max_workers": "32",
        "socket_timeout": "10",
        "max_header_bytes": "16384",
        "file_buffer_size": "65536",
    },
    "logging": {
        "level": "INFO",
        "directory": "logs",
        "max_bytes": str(5 * 1024 * 1024),
        "backup_count": "5",
    },
}

# Reason phrase of each status code this server can send.
STATUS = {
    200: "OK",
    301: "Moved Permanently",
    400: "Bad Request",
    403: "Forbidden",
    404: "Not Found",
    405: "Method Not Allowed",
    408: "Request Timeout",
    500: "Internal Server Error",
    501: "Not Implemented",
}

# HTML page of a directory listing. {title} and {rows} are filled in by
# render_directory_listing(); the doubled braces in the CSS are literal braces.
LISTING_TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Index of {title}</title>
<style>
body {{ font-family: system-ui, sans-serif; margin: 2rem; color-scheme: light dark; }}
table {{ border-collapse: collapse; }}
th, td {{ text-align: left; padding: 0.2rem 1.5rem 0.2rem 0; }}
td.size, th.size {{ text-align: right; }}
</style>
</head>
<body>
<h1>Index of {title}</h1>
<table>
<tr><th>Name</th><th>Last modified</th><th class="size">Size</th></tr>
{rows}
</table>
</body>
</html>
"""

# Server log (events, warnings, errors) and access log (one line per request).
log = logging.getLogger("webserver")
access_log = logging.getLogger("webserver.access")


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Config:
    """Immutable server settings, built once by load_config() and shared by all threads.

    Attributes:
        host: Interface to listen on ("0.0.0.0" means all of them).
        port: TCP port to listen on.
        root: Absolute path of the document root.
        directory_listing: Whether to show an HTML index for directories without index.html.
        max_workers: Maximum number of worker threads.
        socket_timeout: Seconds to wait for a client before giving up on the connection.
        max_header_bytes: Largest request line plus headers accepted, in bytes.
        file_buffer_size: Size in bytes of the chunks used to stream files.
        log_level: Console log level (DEBUG, INFO, WARNING, ERROR or CRITICAL).
        log_dir: Directory where the log files are written.
        log_max_bytes: Size at which a log file is rotated, in bytes.
        log_backups: Number of rotated log files to keep.
    """
    host: str
    port: int
    root: Path
    directory_listing: bool
    max_workers: int
    socket_timeout: float
    max_header_bytes: int
    file_buffer_size: int
    log_level: str
    log_dir: Path
    log_max_bytes: int
    log_backups: int


@dataclass
class Reply:
    """What to send back: the status, the raw head (plus any small body) and, for a GET of
    a file, an open file whose first body_size bytes are streamed after the head.

    Attributes:
        status: HTTP status code (also written to the access log).
        head: Raw bytes to send first: status line and headers, plus the body when it is
            small and already in memory (errors, redirects, listings).
        body_file: Open file to stream after the head, or None. handle() closes it.
        body_size: Number of bytes of body_file to send (the Content-Length announced).
    """
    status: int
    head: bytes
    body_file: Optional[BinaryIO] = None
    body_size: int = 0


# Active configuration. It is None until main() loads it; the functions below read it as a
# global, and the tests replace it with their own Config.
config = None  # type: Config  # set in main()


def _resolve(base: Path, value: str) -> Path:
    """Turn a path from the config file into an absolute one.

    Args:
        base: Directory of the config file, used for relative paths.
        value: The path as written in the file; "~" is expanded.

    Returns:
        The absolute path (symbolic links resolved).
    """
    p = Path(value).expanduser()
    return p.resolve() if p.is_absolute() else (base / p).resolve()


def _check_port(value: int) -> int:
    """Check that a TCP port number is valid.

    Args:
        value: The port number to check.

    Returns:
        The same port number.

    Raises:
        ValueError: If it is not between 1 and 65535.
    """
    if not 1 <= value <= 65535:
        raise ValueError(f"port must be between 1 and 65535 (got {value})")
    return value


def load_config(argv) -> Tuple[Config, Path, bool]:
    """Build the configuration from the defaults, webserver.ini and the command line.

    Priority, highest first: command-line arguments (port, document root), the LOG_LEVEL
    environment variable (log level only), webserver.ini and the built-in defaults.
    Relative paths in the file are resolved from the file's directory; paths given on the
    command line are relative to the current directory. The file is optional: if it is
    missing the defaults are used.

    If anything is invalid (a non-numeric port, an unknown log level, a broken file...)
    the program exits with an explanatory message instead of starting.

    Args:
        argv: The command line, as in sys.argv: [program, port, document_root].

    Returns:
        A tuple (config, config_file_path, config_file_found).
    """
    # The file to read: WEBSERVER_CONFIG if set, otherwise webserver.ini next to this script.
    cfg_path = Path(os.environ.get("WEBSERVER_CONFIG") or DEFAULT_CONFIG_FILE).expanduser().resolve()
    parser = configparser.ConfigParser(inline_comment_prefixes=("#", ";"))
    # Accept y/n besides the usual yes/no, true/false, on/off, 1/0.
    parser.BOOLEAN_STATES = {**configparser.ConfigParser.BOOLEAN_STATES, "y": True, "n": False}
    # Start from the built-in defaults, so the file only needs to contain what it changes.
    parser.read_dict(DEFAULTS)
    found = cfg_path.is_file()

    try:
        if found:
            parser.read(cfg_path, encoding="utf-8")
        server, logs = parser["server"], parser["logging"]
        base = cfg_path.parent  # relative paths in the file start here

        # Read and validate every value; any problem ends in the error message below.

        port = _check_port(server.getint("port"))
        root = _resolve(base, server["document_root"])
        directory_listing = server.getboolean("directory_listing")
        max_workers = server.getint("max_workers")
        socket_timeout = server.getfloat("socket_timeout")
        max_header_bytes = server.getint("max_header_bytes")
        file_buffer_size = server.getint("file_buffer_size")
        if max_workers < 1:
            raise ValueError("max_workers must be at least 1")
        if socket_timeout <= 0:
            raise ValueError("socket_timeout must be greater than 0")
        if max_header_bytes < 1:
            raise ValueError("max_header_bytes must be at least 1")
        if file_buffer_size < 1:
            raise ValueError("file_buffer_size must be at least 1")

        # LOG_LEVEL in the environment overrides the level set in the file.
        level = (os.environ.get("LOG_LEVEL") or logs["level"]).strip().upper()
        if level not in LOG_LEVELS:
            raise ValueError(f"log level must be one of {', '.join(LOG_LEVELS)} (got {level!r})")
        log_max_bytes = logs.getint("max_bytes")
        log_backups = logs.getint("backup_count")
        if log_max_bytes < 0 or log_backups < 0:
            raise ValueError("max_bytes and backup_count cannot be negative")

        # Command-line arguments win over the file.
        if len(argv) > 1:
            try:
                port = _check_port(int(argv[1]))
            except ValueError as exc:
                raise ValueError(f"invalid port argument {argv[1]!r}: {exc}") from exc
        if len(argv) > 2:
            root = Path(argv[2]).expanduser().resolve()

        cfg = Config(
            host=server["host"],
            port=port,
            root=root,
            directory_listing=directory_listing,
            max_workers=max_workers,
            socket_timeout=socket_timeout,
            max_header_bytes=max_header_bytes,
            file_buffer_size=file_buffer_size,
            log_level=level,
            log_dir=_resolve(base, logs["directory"]),
            log_max_bytes=log_max_bytes,
            log_backups=log_backups,
        )
    except (ValueError, KeyError, configparser.Error) as exc:
        # Bad number, unknown level, missing section, unreadable file...: stop with a clear message.
        sys.exit(f"Invalid configuration ({cfg_path}): {exc}\n"
                 f"Usage: python {Path(argv[0]).name} [port] [document_root]")
    return cfg, cfg_path, found


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------


def setup_logging(cfg: Config) -> None:
    """Configure console and file logging, creating the log directory if needed.

    Two loggers are set up (neither one propagates to the root logger):

    - "webserver": events, warnings and errors. It goes to the console, at the level in
      cfg.log_level, and to webserver.log, which always records everything (DEBUG).
    - "webserver.access": one line per request. It goes to the console and to access.log.

    Both files rotate when they reach cfg.log_max_bytes and keep cfg.log_backups old copies.

    Args:
        cfg: The active configuration.
    """
    cfg.log_dir.mkdir(parents=True, exist_ok=True)
    logging.config.dictConfig({
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {
            "detailed": {
                "format": ("%(asctime)s.%(msecs)03d | %(levelname)-8s | %(threadName)-22s | "
                           "%(funcName)s:%(lineno)d | %(message)s"),
                "datefmt": "%Y-%m-%d %H:%M:%S",
            },
            "access": {
                "format": "%(asctime)s.%(msecs)03d | %(threadName)-22s | %(message)s",
                "datefmt": "%Y-%m-%d %H:%M:%S",
            },
        },
        "handlers": {
            "console": {
                "class": "logging.StreamHandler",
                "level": cfg.log_level,
                "formatter": "detailed",
                "stream": "ext://sys.stdout",
            },
            "file": {
                "class": "logging.handlers.RotatingFileHandler",
                "level": "DEBUG",
                "formatter": "detailed",
                "filename": str(cfg.log_dir / "webserver.log"),
                "maxBytes": cfg.log_max_bytes,
                "backupCount": cfg.log_backups,
                "encoding": "utf-8",
            },
            "access_file": {
                "class": "logging.handlers.RotatingFileHandler",
                "level": "INFO",
                "formatter": "access",
                "filename": str(cfg.log_dir / "access.log"),
                "maxBytes": cfg.log_max_bytes,
                "backupCount": cfg.log_backups,
                "encoding": "utf-8",
            },
        },
        "loggers": {
            "webserver": {"level": "DEBUG", "handlers": ["console", "file"], "propagate": False},
            "webserver.access": {"level": "INFO", "handlers": ["console", "access_file"],
                                 "propagate": False},
        },
    })


# ---------------------------------------------------------------------------
# HTTP responses
# ---------------------------------------------------------------------------


def build_response(status: int, body: bytes = b"", content_type: str = "text/plain; charset=utf-8",
                   head_only: bool = False, extra_headers: Optional[Dict[str, str]] = None,
                   content_length: Optional[int] = None) -> bytes:
    """Build a complete HTTP/1.1 response as bytes.

    Every response carries Date, Server, Content-Type, Content-Length and
    "Connection: close" (the server closes the connection after each response).

    Args:
        status: HTTP status code; it must be a key of STATUS.
        body: Body to send (empty for responses without one).
        content_type: Value of the Content-Type header.
        head_only: If True, return only the status line and headers (HEAD requests).
        extra_headers: Additional headers, such as {"Location": "/docs/"}.
        content_length: Value of Content-Length when it is not len(body): the body is
            streamed later from a file, so it is not in `body`. If None, len(body) is used.

    Returns:
        The raw response, ready to send.
    """
    headers = [
        f"HTTP/1.1 {status} {STATUS[status]}",
        f"Date: {datetime.now(timezone.utc).strftime('%a, %d %b %Y %H:%M:%S GMT')}",
        "Server: PyWebServer",
        f"Content-Type: {content_type}",
        f"Content-Length: {len(body) if content_length is None else content_length}",
    ]
    headers += [f"{name}: {value}" for name, value in (extra_headers or {}).items()]
    headers += ["Connection: close", "", ""]
    head = "\r\n".join(headers).encode("latin-1")
    return head if head_only else head + body


def error_response(status: int, head_only: bool = False) -> bytes:
    """Build an error response whose body is just the status text, e.g. "404 Not Found".

    Args:
        status: HTTP status code; it must be a key of STATUS.
        head_only: If True, send the headers only. Content-Length is still the length of
            the body a GET would receive, as HTTP requires for HEAD.

    Returns:
        The raw response, ready to send.
    """
    msg = f"{status} {STATUS[status]}\n".encode()
    return build_response(status, msg, head_only=head_only)


def redirect_response(location: str, head_only: bool = False) -> bytes:
    """Build a "301 Moved Permanently" response pointing to `location`.

    Args:
        location: Value of the Location header (a path such as "/docs/").
        head_only: If True, send the headers only.

    Returns:
        The raw response, ready to send.
    """
    body = b"301 Moved Permanently\n"
    return build_response(301, body, head_only=head_only, extra_headers={"Location": location})


# ---------------------------------------------------------------------------
# Reading and parsing requests
# ---------------------------------------------------------------------------


def read_request_head(conn: socket.socket) -> bytes:
    """Read from the client until the blank line that ends the headers.

    The size is limited by config.max_header_bytes. If the client closes the connection
    first, whatever was received so far is returned (possibly nothing).

    Args:
        conn: The client socket, with a timeout set.

    Returns:
        The raw bytes received: request line, headers and maybe the start of a body.

    Raises:
        ValueError: If the head is larger than config.max_header_bytes.
        socket.timeout: If the client takes too long to send it.
    """
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = conn.recv(4096)
        if not chunk:
            break
        data += chunk
        if len(data) > config.max_header_bytes:
            raise ValueError("headers too large")
    return data


def parse_request(raw: bytes):
    """Parse the request line and the headers of a raw request.

    Header names are converted to lower case and their values stripped; lines without a
    colon are ignored. Nothing about the headers is validated: the server ignores them.

    Args:
        raw: The bytes read by read_request_head().

    Returns:
        A tuple (method, target, version, headers) such as
        ("GET", "/index.html?x=1", "HTTP/1.1", {"host": "localhost"}).

    Raises:
        ValueError: If the request line does not have exactly three parts.
    """
    head = raw.split(b"\r\n\r\n", 1)[0].decode("latin-1")
    lines = head.split("\r\n")
    parts = lines[0].split()
    if len(parts) != 3:
        raise ValueError("invalid request line")
    method, target, version = parts
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    return method, target, version, headers


# ---------------------------------------------------------------------------
# Paths: from URL to file, and the security checks
# ---------------------------------------------------------------------------


def is_inside_root(path: Path) -> bool:
    """Check that a path is the document root or lies below it.

    Args:
        path: An already resolved path (no ".." or symbolic links left).

    Returns:
        True if the path is inside the document root.
    """
    return path == config.root or config.root in path.parents


def _is_hidden_entry(path: Path) -> bool:
    """Check whether a single file or directory is hidden.

    Hidden means its name starts with a dot or, on Windows, it has the "hidden" file
    attribute (Windows does not treat dot names as hidden, so both tests are needed).

    Args:
        path: The file or directory to check.

    Returns:
        True if it is hidden.
    """
    if path.name.startswith("."):
        return True
    try:
        attributes = getattr(path.stat(), "st_file_attributes", 0)
    except OSError:
        return False
    return bool(attributes & stat.FILE_ATTRIBUTE_HIDDEN)


def is_hidden(path: Path) -> bool:
    """True if the path, or any directory between the document root and it, is hidden.

    The path must be resolved and inside the document root. Only the part below the
    root is checked, so a root that itself lives in a hidden directory still works.

    Args:
        path: The resolved path to check.

    Returns:
        True if the path, or a directory above it below the root, is hidden.
    """
    current = config.root
    for part in path.relative_to(config.root).parts:
        current = current / part
        if _is_hidden_entry(current):
            return True
    return False


def split_target(target: str) -> Tuple[str, str]:
    """Split a request target into its path and its query string.

    A fragment ("#...") is dropped. Nothing is decoded.

    Args:
        target: The target of the request line, e.g. "/docs/a.txt?x=1#top".

    Returns:
        A tuple (path, query), e.g. ("/docs/a.txt", "x=1"); the query is "" if there is none.
    """
    path, _, query = target.split("#", 1)[0].partition("?")
    return path, query


def resolve_path(target: str):
    """Map the URL of a request to a path inside the document root (a file or a directory).

    The query string is ignored and the %xx escapes are decoded. The result is fully
    resolved (".." and symbolic links), so a path that leads out of the root is detected.
    The file does not have to exist.

    Args:
        target: The target of the request line, e.g. "/my%20file.txt?x=1".

    Returns:
        The resolved Path, or None if it lies outside the document root (path traversal).

    Raises:
        ValueError: If the decoded path contains a null byte.
    """
    path = unquote(split_target(target)[0])
    if "\x00" in path:
        raise ValueError("null byte in path")
    # lstrip("/") makes the path relative, so it is joined to the root instead of replacing it.
    candidate = (config.root / path.lstrip("/")).resolve()
    return candidate if is_inside_root(candidate) else None


# ---------------------------------------------------------------------------
# Directory listings
# ---------------------------------------------------------------------------


def format_size(num_bytes: int) -> str:
    """Format a size in bytes for people, using 1024-based units.

    Args:
        num_bytes: The size in bytes.

    Returns:
        Text such as "512 B", "1.5 KB" or "3.0 MB".
    """
    size = float(num_bytes)
    for unit in ("B", "KB", "MB"):
        if size < 1024:
            return f"{int(size)} B" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GB"


def render_directory_listing(directory: Path, url_path: str) -> bytes:
    """Build the HTML page that lists a directory.

    Directories come first, then files, each group sorted without regard to case. Each row
    shows the name (a link), the modification date and the size. Hidden files and symbolic
    links that point outside the document root are left out, names are HTML-escaped and
    links are percent-encoded. A "../" link is added except in the document root.

    Args:
        directory: The directory to list.
        url_path: The URL path of the directory, shown in the page title.

    Returns:
        The page, encoded as UTF-8.
    """
    # Collect the entries that may be shown, with what is needed to sort and display them.
    entries = []
    for entry in directory.iterdir():
        try:
            if _is_hidden_entry(entry):
                continue  # hidden files are never listed
            if not is_inside_root(entry.resolve()):
                continue  # hide symlinks that point outside the document root
            info = entry.stat()
        except OSError:
            continue
        is_dir = entry.is_dir()
        entries.append((not is_dir, entry.name.casefold(), entry.name, is_dir, info))
    entries.sort(key=lambda e: (e[0], e[1]))

    rows = []
    if directory != config.root:
        rows.append('<tr><td><a href="../">../</a></td><td></td><td class="size"></td></tr>')
    for _, _, name, is_dir, info in entries:
        suffix = "/" if is_dir else ""
        href = html.escape(quote(name) + suffix)
        label = html.escape(name + suffix)
        try:
            modified = datetime.fromtimestamp(info.st_mtime).strftime("%Y-%m-%d %H:%M")
        except (OverflowError, OSError, ValueError):
            modified = "-"
        size = "-" if is_dir else format_size(info.st_size)
        rows.append(f'<tr><td><a href="{href}">{label}</a></td><td>{modified}</td>'
                    f'<td class="size">{size}</td></tr>')

    page = LISTING_TEMPLATE.format(title=html.escape(unquote(url_path)), rows="\n".join(rows))
    return page.encode("utf-8")


# ---------------------------------------------------------------------------
# Replies
# ---------------------------------------------------------------------------


def serve_file(path: Path, head_only: bool) -> Reply:
    """Reply with a file, with its Content-Type guessed from the file name.

    For HEAD only the headers are built. For GET the file is opened here, so a permission
    error shows up before anything is sent, and it is streamed in chunks later by handle().
    The size is read from the open file, so Content-Length matches what is streamed.

    Args:
        path: The file to send.
        head_only: True for a HEAD request (no body).

    Returns:
        A Reply with status 200 (and the open file for GET).

    Raises:
        PermissionError: If the file cannot be opened.
    """
    ctype = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
    if head_only:
        size = path.stat().st_size
        log.debug("Headers only for %s (%d bytes, %s)", path, size, ctype)
        return Reply(200, build_response(200, content_type=ctype, head_only=True, content_length=size))

    body_file = open(path, "rb")
    try:
        size = os.fstat(body_file.fileno()).st_size
        log.debug("Serving %s (%d bytes, %s)", path, size, ctype)
        head = build_response(200, content_type=ctype, head_only=True, content_length=size)
    except BaseException:
        body_file.close()
        raise
    return Reply(200, head, body_file, size)


def respond_to_get(target: str, head_only: bool, client: str) -> Reply:
    """Decide what to answer to a GET or HEAD request.

    In order:

    1. A path that escapes the document root gets 403.
    2. A hidden file, or anything inside a hidden directory, gets 404.
    3. A directory: without a trailing slash, a 301 redirect to the same URL with a slash
       (so relative links work); with it, the directory's index.html, or else an HTML
       listing if directory_listing is on, or else 404.
    4. A file is served (404 if the URL ends with a slash, as in /file.txt/).
    5. Anything else gets 404.

    Args:
        target: The target of the request line (path, optional query).
        head_only: True for HEAD: the same answer, without body.
        client: The client address, only for the log.

    Returns:
        The Reply to send.

    Raises:
        ValueError: If the path contains a null byte (handle() turns it into 400).
        PermissionError: If a file cannot be opened (handle() turns it into 403).
    """
    # 1. Path traversal.
    path = resolve_path(target)
    if path is None:
        log.warning("Path traversal attempt from %s: %s", client, target)
        return Reply(403, error_response(403, head_only))
    # 2. Hidden files and directories look like they do not exist.
    if is_hidden(path):
        log.debug("Hidden path requested: %s", path)
        return Reply(404, error_response(404, head_only))

    # 3. Directories.
    url_path, query = split_target(target)
    if path.is_dir():
        if not url_path.endswith("/"):
            # Redirect so relative links inside the directory work. Collapse leading
            # slashes so the Location can never become a protocol-relative URL.
            stripped = url_path.lstrip("/")
            location = ("/" + stripped + "/" if stripped else "/") + (f"?{query}" if query else "")
            log.debug("Redirecting directory request to %s", location)
            return Reply(301, redirect_response(location, head_only))
        # With a trailing slash: the index file first, then the listing (if enabled).
        index = path / "index.html"
        if index.is_file() and not _is_hidden_entry(index) and is_inside_root(index.resolve()):
            return serve_file(index, head_only)
        if config.directory_listing:
            log.debug("Generating directory listing for %s", path)
            body = render_directory_listing(path, url_path)
            return Reply(200, build_response(200, body, "text/html; charset=utf-8", head_only))
        log.debug("Directory listing disabled, no index in %s", path)
        return Reply(404, error_response(404, head_only))

    # 4. Regular files.
    if path.is_file() and not url_path.endswith("/"):
        return serve_file(path, head_only)

    # 5. Nothing there.
    log.debug("File not found: %s", path)
    return Reply(404, error_response(404, head_only))


# ---------------------------------------------------------------------------
# Sending data
# ---------------------------------------------------------------------------


def stream_file(conn: socket.socket, body_file: BinaryIO, size: int, chunk_size: int) -> int:
    """Send up to `size` bytes of an open file in chunks of `chunk_size` bytes.

    Reading by chunks keeps memory use small however large the file is. It stops early if
    the client goes away or the file turns out shorter than announced, and it never sends
    more than `size` bytes, so the Content-Length already sent stays correct. Errors are
    logged, not raised: by now the status line has been sent and cannot be changed.

    Args:
        conn: The client socket.
        body_file: The open file to read from.
        size: The number of bytes to send (the announced Content-Length).
        chunk_size: Maximum number of bytes read and sent at a time.

    Returns:
        The number of bytes actually sent.
    """
    sent = 0
    try:
        while sent < size:
            chunk = body_file.read(min(chunk_size, size - sent))
            if not chunk:
                log.warning("File ended after %d of %d bytes", sent, size)
                break
            conn.sendall(chunk)
            sent += len(chunk)
    except socket.timeout:
        log.warning("Timeout sending file after %d of %d bytes", sent, size)
    except ConnectionError as exc:
        log.debug("Client went away after %d of %d bytes: %r", sent, size, exc)
    except OSError as exc:
        log.warning("Error sending file after %d of %d bytes: %r", sent, size, exc)
    return sent


def try_send(conn: socket.socket, data: bytes) -> int:
    """Send data to the client without raising if the connection is broken.

    Args:
        conn: The client socket.
        data: The bytes to send.

    Returns:
        The number of bytes sent: len(data), or 0 if the client is gone or too slow.
    """
    try:
        conn.sendall(data)
        return len(data)
    except OSError as exc:
        log.debug("Could not send response: %r", exc)
        return 0


# ---------------------------------------------------------------------------
# Connection handling and server
# ---------------------------------------------------------------------------


def handle(conn: socket.socket, addr) -> None:
    """Serve one client connection from start to finish; it runs in a worker thread.

    It reads the request, builds the reply, sends it and writes one line to the access log.
    The connection and any open file are always closed at the end, and a problem with one
    client never stops the server. Errors become a response:

    - malformed request, or a null byte in the path .... 400
    - client too slow .................................. 408
    - file that exists but cannot be read .............. 403
    - any other unexpected error (logged with traceback) 500
    - a method other than GET or HEAD .................. 501
    - client that disconnects: nothing can be sent, so nothing is (logged with status 0)

    Args:
        conn: The accepted client socket; it is closed when this function ends.
        addr: The client address as returned by accept(): (host, port).
    """
    # Data for the access log line, filled in as the request progresses.
    start = time.perf_counter()
    client = addr[0]
    status = 500
    request_line = "-"
    sent = 0
    reply = None  # type: Optional[Reply]
    log.debug("Connection accepted from %s:%d", addr[0], addr[1])
    with conn:
        conn.settimeout(config.socket_timeout)
        try:
            # Read and parse the request.
            raw = read_request_head(conn)
            log.debug("Read %d bytes of request head", len(raw))
            if not raw:
                log.debug("Client %s disconnected without sending data", client)
                status = 0
                sent = 0
                return
            method, target, version, headers = parse_request(raw)
            request_line = f"{method} {target}"
            log.debug("Parsed request: %s %s %s | headers=%s", method, target, version, headers)

            # Only GET and HEAD are supported.
            if method not in ("GET", "HEAD"):
                log.info("Method not allowed from %s: %s", client, method)
                reply = Reply(501, error_response(501))
            else:
                reply = respond_to_get(target, method == "HEAD", client)

            # Send the head, then stream the body of a file, if there is one.
            status = reply.status
            sent = try_send(conn, reply.head)
            if sent and reply.body_file is not None:
                sent += stream_file(conn, reply.body_file, reply.body_size, config.file_buffer_size)
        except (ValueError, UnicodeDecodeError) as exc:
            # Malformed request line, headers too large, or a null byte in the path.
            log.warning("Bad request from %s: %s", client, exc)
            status = 400
            sent = try_send(conn, error_response(400))
        except socket.timeout:
            # The client did not send the complete request in time.
            log.warning("Timeout waiting for request from %s", client)
            status = 408
            sent = try_send(conn, error_response(408))
        except ConnectionError as exc:
            # The client went away: there is nobody to answer.
            log.debug("Connection error with %s: %r", client, exc)
            status = 0
        except PermissionError as exc:
            # The file exists but the server is not allowed to read it.
            log.warning("Permission denied for '%s' from %s: %s", request_line, client, exc)
            status = 403
            sent = try_send(conn, error_response(403))
        except Exception:  # noqa: BLE001
            # A bug: log it with its traceback and answer 500 instead of dropping the connection.
            log.exception("Unhandled error handling '%s' from %s", request_line, client)
            status = 500
            sent = try_send(conn, error_response(500))
        finally:
            # Always: release the open file and write the access log line.
            if reply is not None and reply.body_file is not None:
                reply.body_file.close()
            elapsed_ms = (time.perf_counter() - start) * 1000
            access_log.info('%s "%s" %d %dB %.1fms', client, request_line, status, sent, elapsed_ms)


def accept_loop(srv: socket.socket, pool: ThreadPoolExecutor) -> None:
    """Accept connections forever and hand them to the pool.

    The listening socket must have a timeout. On Windows a blocking accept() is not
    interrupted by Ctrl+C, so the loop wakes up regularly and lets KeyboardInterrupt through.
    It only ends when an exception such as KeyboardInterrupt is raised.

    Args:
        srv: The listening socket, with a timeout set (see ACCEPT_POLL_INTERVAL).
        pool: The thread pool; each accepted connection is handled by handle() in a worker.
    """
    while True:
        try:
            conn, addr = srv.accept()
        except socket.timeout:
            continue
        pool.submit(handle, conn, addr)


def main() -> None:
    """Start the server and keep serving until Ctrl+C.

    It loads the configuration (kept in the global `config`), sets up logging, creates the
    document root if it is missing, opens the listening socket and runs accept_loop() while
    the worker threads serve the clients. On Ctrl+C it closes the listening socket and waits
    for the requests in progress to finish.
    """
    global config
    # Configuration and logging first, so everything after this can be logged.
    config, cfg_path, cfg_found = load_config(sys.argv)
    setup_logging(config)
    if cfg_found:
        log.info("Configuration loaded from %s", cfg_path)
    else:
        log.warning("Configuration file %s not found, using built-in defaults", cfg_path)
    log.debug("Effective configuration: %s", config)

    config.root.mkdir(parents=True, exist_ok=True)

    # Listening socket. SO_REUSEADDR lets the server restart right away on the same port; the
    # short timeout lets accept_loop() notice Ctrl+C.
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((config.host, config.port))
    srv.listen(128)
    srv.settimeout(ACCEPT_POLL_INTERVAL)
    log.info("Serving %s at http://localhost:%d (%d threads max, directory listing %s)",
             config.root, config.port, config.max_workers,
             "on" if config.directory_listing else "off")
    log.info("Console log level: %s | log files in %s", config.log_level, config.log_dir)

    # Leaving the "with" block waits for the worker threads to finish their requests.
    with ThreadPoolExecutor(max_workers=config.max_workers) as pool:
        try:
            accept_loop(srv, pool)
        except KeyboardInterrupt:
            log.info("Shutting down, waiting for requests in progress...")
        finally:
            srv.close()


if __name__ == "__main__":
    main()
