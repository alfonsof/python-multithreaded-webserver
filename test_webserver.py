"""Unit tests for webserver.py (standard library only).

Run from the repository root:

    python -m unittest -v

How the tests are organised: each test class covers one part of the server, from the small
pure functions (request parsing, response building, path handling, configuration) up to
HandleTests, which sends complete requests through a real socket pair, and ConcurrencyTests,
which uses real TCP connections. The tests never touch the network outside the machine and
never use the real document root: they work on temporary directories and replace the global
`webserver.config` with their own configuration.

Each test has a comment above it that says what it checks and why.
"""
import io
import logging
import os
import re
import socket
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from unittest import mock

import webserver

# Keep the library's "last resort" handler from printing warnings during the tests.
logging.getLogger("webserver").addHandler(logging.NullHandler())

# A complete configuration used as the starting point of the tests; each test changes only what it
# needs with dataclasses.replace().
BASE_CONFIG = webserver.Config(
    host="127.0.0.1",
    port=0,
    root=Path("."),
    directory_listing=True,
    max_workers=4,
    socket_timeout=2.0,
    max_header_bytes=16384,
    file_buffer_size=65536,
    log_level="INFO",
    log_dir=Path("logs"),
    log_max_bytes=1024 * 1024,
    log_backups=1,
)


def split_response(data: bytes):
    """Split a raw HTTP response into its parts.

    Args:
        data: The bytes received from the server.

    Returns:
        A tuple (status_line, headers, body); the header names are in lower case.
    """
    head, _, body = data.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    headers = {}
    for line in lines[1:]:
        key, _, value = line.partition(": ")
        headers[key.lower()] = value
    return lines[0], headers, body


class ServerTestCase(unittest.TestCase):
    """Base class for tests that need files: a temporary document root, set as the active config.

    The document root contains an index.html, a style sheet, a file with an unknown extension,
    a docs/ directory with its own index, an empty/ directory without index (with files whose
    names need escaping), hidden files and directories, and a 300 KB binary file. A file
    outside the root (secret.txt) is the target of the path traversal tests.
    """

    def setUp(self):
        """Build the temporary document root and make it the active configuration."""
        self._tmp = tempfile.TemporaryDirectory()
        base = Path(self._tmp.name)
        self.root = base / "www"
        (self.root / "docs").mkdir(parents=True)
        (self.root / "index.html").write_text("<h1>hi</h1>", encoding="utf-8")
        (self.root / "style.css").write_text("body{}", encoding="utf-8")
        (self.root / "data.unknownext").write_text("raw", encoding="utf-8")
        (self.root / "docs" / "index.html").write_text("docs index", encoding="utf-8")
        empty = self.root / "empty"  # a directory without index.html
        (empty / "sub").mkdir(parents=True)
        for name, content in (("b.txt", "bb"), ("A.txt", "a"), ("my file.txt", "spaced"), ("r&d.txt", "rd")):
            (empty / name).write_text(content, encoding="utf-8")
        # hidden files and directories
        (self.root / ".hidden.txt").write_text("hidden", encoding="utf-8")
        (self.root / ".git").mkdir()
        (self.root / ".git" / "config").write_text("[core]", encoding="utf-8")
        (self.root / "docs" / ".secret").write_text("secret", encoding="utf-8")
        (empty / ".hiddenfile").write_text("h", encoding="utf-8")
        (empty / ".hdir").mkdir()
        (empty / ".hdir" / "inside.txt").write_text("inside", encoding="utf-8")
        self.big_data = bytes(range(256)) * 1200  # 307,200 bytes
        (self.root / "big.bin").write_bytes(self.big_data)
        (base / "secret.txt").write_text("secret", encoding="utf-8")  # outside the root
        self.root = self.root.resolve()
        webserver.config = replace(BASE_CONFIG, root=self.root)

    def tearDown(self):
        """Remove the active configuration and delete the temporary files."""
        webserver.config = None
        self._tmp.cleanup()


class ParseRequestTests(unittest.TestCase):
    """Tests for parse_request(): method, target, version and headers of a raw request."""

    # A normal request: the three parts of the request line, and the headers with their values
    # stripped.
    def test_valid_request(self):
        raw = b"GET /index.html HTTP/1.1\r\nHost: localhost\r\nUser-Agent:  curl/8  \r\n\r\n"
        method, target, version, headers = webserver.parse_request(raw)
        self.assertEqual((method, target, version), ("GET", "/index.html", "HTTP/1.1"))
        self.assertEqual(headers, {"host": "localhost", "user-agent": "curl/8"})

    # Header names are case-insensitive in HTTP, so they are stored in lower case.
    def test_header_names_are_lowercased(self):
        _, _, _, headers = webserver.parse_request(b"GET / HTTP/1.1\r\nCONTENT-Type: a/b\r\n\r\n")
        self.assertEqual(headers["content-type"], "a/b")

    # A line that is not a "Name: value" header is skipped instead of breaking the parsing.
    def test_header_without_colon_is_ignored(self):
        _, _, _, headers = webserver.parse_request(b"GET / HTTP/1.1\r\nnot a header\r\nHost: x\r\n\r\n")
        self.assertEqual(headers, {"host": "x"})

    # A request line without exactly three parts (empty, too short, too long) raises ValueError,
    # which handle() turns into a 400.
    def test_invalid_request_lines(self):
        for raw in (b"", b"GET /\r\n\r\n", b"garbage\r\n\r\n", b"GET / HTTP/1.1 extra\r\n\r\n"):
            with self.subTest(raw=raw):
                with self.assertRaises(ValueError):
                    webserver.parse_request(raw)


class BuildResponseTests(unittest.TestCase):
    """Tests for build_response(), error_response() and redirect_response()."""

    # A complete response: the status line, the headers every response carries and the body.
    def test_status_line_and_headers(self):
        status_line, headers, body = split_response(webserver.build_response(200, b"hello", "text/plain"))
        self.assertEqual(status_line, "HTTP/1.1 200 OK")
        self.assertEqual(headers["content-length"], "5")
        self.assertEqual(headers["content-type"], "text/plain")
        self.assertEqual(headers["connection"], "close")
        self.assertIn("date", headers)
        self.assertIn("server", headers)
        self.assertEqual(body, b"hello")

    # For HEAD the body is left out, but Content-Length is still the length of the body a GET would
    # get.
    def test_head_only_keeps_length_but_drops_body(self):
        _, headers, body = split_response(webserver.build_response(200, b"hello", head_only=True))
        self.assertEqual(headers["content-length"], "5")
        self.assertEqual(body, b"")

    # Content-Length can be given explicitly, for bodies that are streamed from a file instead of
    # being in memory.
    def test_explicit_content_length_for_streamed_bodies(self):
        _, headers, body = split_response(
            webserver.build_response(200, content_length=12345, head_only=True))
        self.assertEqual(headers["content-length"], "12345")
        self.assertEqual(body, b"")

    # Additional headers (such as Location) are added and the standard ones are kept.
    def test_extra_headers(self):
        _, headers, _ = split_response(
            webserver.build_response(301, b"x", extra_headers={"Location": "/docs/"}))
        self.assertEqual(headers["location"], "/docs/")
        self.assertEqual(headers["connection"], "close")

    # A redirect is a 301 with a Location header and a body whose length is announced correctly.
    def test_redirect_response(self):
        status_line, headers, body = split_response(webserver.redirect_response("/docs/"))
        self.assertEqual(status_line, "HTTP/1.1 301 Moved Permanently")
        self.assertEqual(headers["location"], "/docs/")
        self.assertEqual(headers["content-length"], str(len(body)))

    # An error response has the status text as its body and a matching Content-Length.
    def test_error_response(self):
        status_line, headers, body = split_response(webserver.error_response(404))
        self.assertEqual(status_line, "HTTP/1.1 404 Not Found")
        self.assertEqual(body, b"404 Not Found\n")
        self.assertEqual(headers["content-length"], str(len(body)))

    # Every code in STATUS produces a well-formed status line with its reason phrase.
    def test_every_status_code_has_a_reason_phrase(self):
        for code, reason in webserver.STATUS.items():
            with self.subTest(code=code):
                status_line, _, _ = split_response(webserver.error_response(code))
                self.assertEqual(status_line, f"HTTP/1.1 {code} {reason}")


class ResolvePathTests(ServerTestCase):
    """Tests for resolve_path(): from URL to a path in the document root; path traversal."""

    # The URL "/" is the document root itself.
    def test_root_maps_to_the_root_directory(self):
        self.assertEqual(webserver.resolve_path("/"), self.root)

    # A URL ending in a slash maps to that directory.
    def test_directory_maps_to_the_directory(self):
        self.assertEqual(webserver.resolve_path("/docs/"), self.root / "docs")

    # The query string and the fragment are not part of the path.
    def test_query_string_and_fragment_are_ignored(self):
        self.assertEqual(webserver.resolve_path("/style.css?v=1#top"), self.root / "style.css")

    # A ".." is fine as long as the result stays inside the document root.
    def test_dotdot_that_stays_inside_the_root_is_allowed(self):
        self.assertEqual(webserver.resolve_path("/docs/../style.css"), self.root / "style.css")

    # Paths that climb out of the document root give None (the server answers 403).
    def test_path_traversal_is_rejected(self):
        for target in ("/../secret.txt", "/docs/../../secret.txt", "/../../../../etc/passwd"):
            with self.subTest(target=target):
                self.assertIsNone(webserver.resolve_path(target))

    # Leading slashes are stripped, so "//etc/passwd" is a path below the root, not the real
    # /etc/passwd.
    def test_double_slash_cannot_escape_the_root(self):
        resolved = webserver.resolve_path("//etc/passwd")
        self.assertIsNotNone(resolved)
        self.assertIn(self.root, resolved.parents)

    # %20 and similar escapes are decoded to find the real file name.
    def test_percent_escapes_are_decoded(self):
        self.assertEqual(webserver.resolve_path("/empty/my%20file.txt"), self.root / "empty" / "my file.txt")

    # Traversal hidden in percent-escapes (%2e%2e, %2f) is detected too, because the decoding
    # happens before the check.
    def test_encoded_path_traversal_is_rejected(self):
        for target in ("/%2e%2e/secret.txt", "/%2E%2E/%2E%2E/etc/passwd", "/docs/..%2f..%2fsecret.txt"):
            with self.subTest(target=target):
                self.assertIsNone(webserver.resolve_path(target))

    # A decoded null byte raises ValueError (the server answers 400).
    def test_null_byte_is_rejected(self):
        with self.assertRaises(ValueError):
            webserver.resolve_path("/index.html%00.png")


class IsHiddenTests(ServerTestCase):
    """Tests for is_hidden(): the files and directories that must never be served or listed."""

    # Normal files and directories, and the document root itself, are not hidden.
    def test_visible_paths(self):
        for rel in ("index.html", "docs/index.html", "empty/sub", "empty/my file.txt", "big.bin"):
            with self.subTest(rel=rel):
                self.assertFalse(webserver.is_hidden(self.root / rel))
        self.assertFalse(webserver.is_hidden(self.root))

    # Names that start with a dot are hidden.
    def test_hidden_files_and_directories(self):
        for rel in (".hidden.txt", ".git", "docs/.secret", "empty/.hdir"):
            with self.subTest(rel=rel):
                self.assertTrue(webserver.is_hidden(self.root / rel))

    # A hidden directory hides everything below it, even paths that do not exist.
    def test_everything_inside_a_hidden_directory_is_hidden(self):
        for rel in (".git/config", "empty/.hdir/inside.txt", ".git/does/not/exist"):
            with self.subTest(rel=rel):
                self.assertTrue(webserver.is_hidden(self.root / rel))

    # Only the part below the root counts: a root that itself lives in a hidden directory (like
    # ~/.site/www) is not hidden.
    def test_a_document_root_inside_a_hidden_directory_still_works(self):
        site = self.root.parent / ".site" / "www"
        site.mkdir(parents=True)
        (site / "a.txt").write_text("a", encoding="utf-8")
        webserver.config = replace(webserver.config, root=site.resolve())
        self.assertFalse(webserver.is_hidden(site.resolve() / "a.txt"))


class FakeConnection:
    """Fake client socket: records what stream_file() sends; can fail like a client that left."""

    def __init__(self, fail_on_call=None):
        """Create the fake connection.

        Args:
            fail_on_call: Number of the sendall() call that raises BrokenPipeError (None: never).
        """
        self.chunks = []
        self.calls = 0
        self.fail_on_call = fail_on_call

    def sendall(self, data):
        """Record the chunk, or raise BrokenPipeError on the call number given in fail_on_call."""
        self.calls += 1
        if self.calls == self.fail_on_call:
            raise BrokenPipeError("client went away")
        self.chunks.append(bytes(data))


class StreamFileTests(unittest.TestCase):
    """Tests for stream_file(): sending a file in chunks, never more than was announced."""

    # 2500 bytes with a chunk size of 1000 go out as 1000 + 1000 + 500.
    def test_sends_the_file_in_chunks(self):
        conn = FakeConnection()
        sent = webserver.stream_file(conn, io.BytesIO(b"a" * 2500), 2500, 1000)
        self.assertEqual(sent, 2500)
        self.assertEqual([len(chunk) for chunk in conn.chunks], [1000, 1000, 500])

    # If the file is longer than the announced size, only that many bytes are sent, so Content-
    # Length stays correct.
    def test_never_sends_more_than_the_announced_size(self):
        conn = FakeConnection()
        sent = webserver.stream_file(conn, io.BytesIO(b"a" * 2500), 1200, 1000)
        self.assertEqual(sent, 1200)
        self.assertEqual(b"".join(conn.chunks), b"a" * 1200)

    # If the file shrank after its size was read, sending stops at the end of the file and a warning
    # is logged.
    def test_stops_if_the_file_is_shorter_than_announced(self):
        conn = FakeConnection()
        with self.assertLogs("webserver", level="WARNING"):
            sent = webserver.stream_file(conn, io.BytesIO(b"a" * 1500), 5000, 1000)
        self.assertEqual(sent, 1500)

    # An empty file produces no chunks.
    def test_empty_file_sends_nothing(self):
        conn = FakeConnection()
        self.assertEqual(webserver.stream_file(conn, io.BytesIO(b""), 0, 1000), 0)
        self.assertEqual(conn.chunks, [])

    # If the connection breaks while sending, it stops without raising and reports the bytes that
    # did go out.
    def test_stops_quietly_when_the_client_goes_away(self):
        conn = FakeConnection(fail_on_call=2)
        sent = webserver.stream_file(conn, io.BytesIO(b"a" * 3000), 3000, 1000)
        self.assertEqual(sent, 1000)
        self.assertEqual(len(conn.chunks), 1)


class FakeListener:
    """Stand-in for a listening socket: accept() replays a script of results and exceptions."""

    def __init__(self, events):
        """Create the fake listener.

        Args:
            events: Result of each accept() call: a value is returned, an exception is raised.
        """
        self.events = list(events)
        self.calls = 0

    def accept(self):
        """Return or raise the next event of the script (and count the call)."""
        self.calls += 1
        event = self.events.pop(0)
        if isinstance(event, BaseException):
            raise event
        return event


class FakePool:
    """Stand-in for ThreadPoolExecutor that only records what is submitted to it."""

    def __init__(self):
        """Start with nothing submitted."""
        self.submitted = []

    def submit(self, function, *args):
        """Record the function and its arguments instead of running them."""
        self.submitted.append((function, args))


class AcceptLoopTests(unittest.TestCase):
    """Tests for accept_loop(): hands connections to the pool and lets Ctrl+C through."""

    # accept() timeouts only make the loop wake up; a KeyboardInterrupt (Ctrl+C) ends it.
    def test_timeouts_are_ignored_and_ctrl_c_ends_the_loop(self):
        listener = FakeListener([socket.timeout(), socket.timeout(), KeyboardInterrupt()])
        with self.assertRaises(KeyboardInterrupt):
            webserver.accept_loop(listener, FakePool())
        self.assertEqual(listener.calls, 3)

    # Each accepted connection is submitted to the pool, to be handled by handle().
    def test_accepted_connections_are_handed_to_the_pool(self):
        first, second = object(), object()
        listener = FakeListener([(first, ("10.0.0.1", 1)), socket.timeout(),
                                 (second, ("10.0.0.2", 2)), KeyboardInterrupt()])
        pool = FakePool()
        with self.assertRaises(KeyboardInterrupt):
            webserver.accept_loop(listener, pool)
        self.assertEqual(pool.submitted, [(webserver.handle, (first, ("10.0.0.1", 1))),
                                          (webserver.handle, (second, ("10.0.0.2", 2)))])

    # The wake-up interval must stay at one second or less, so Ctrl+C is noticed promptly.
    def test_poll_interval_is_short_enough_to_react_to_ctrl_c(self):
        self.assertLessEqual(webserver.ACCEPT_POLL_INTERVAL, 1.0)


class FormatSizeTests(unittest.TestCase):
    """Tests for format_size(): the human-readable sizes shown in directory listings."""

    # Bytes, KB, MB and GB, including the 1024 boundaries.
    def test_sizes(self):
        cases = {0: "0 B", 1023: "1023 B", 1024: "1.0 KB", 1536: "1.5 KB",
                 5 * 1024 * 1024: "5.0 MB", 3 * 1024 ** 3: "3.0 GB"}
        for num, expected in cases.items():
            with self.subTest(num=num):
                self.assertEqual(webserver.format_size(num), expected)


class LoadConfigTests(unittest.TestCase):
    """Tests for load_config(): defaults, file, command line, environment and validation."""

    def setUp(self):
        """Create a temporary directory for the webserver.ini files of each test."""
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name).resolve()

    def tearDown(self):
        """Delete the temporary directory."""
        self._tmp.cleanup()

    def load(self, ini_text=None, argv=(), env=None):
        """Run load_config() in a controlled environment.

        Args:
            ini_text: Contents of webserver.ini, or None to point to a file that does not exist.
            argv: Command-line arguments after the program name (port, document root).
            env: Extra environment variables; LOG_LEVEL and WEBSERVER_CONFIG are cleared first.

        Returns:
            What load_config() returns: (config, config_file_path, config_file_found).
        """
        environ = {k: v for k, v in os.environ.items() if k not in ("LOG_LEVEL", "WEBSERVER_CONFIG")}
        if ini_text is None:
            environ["WEBSERVER_CONFIG"] = str(self.tmp / "missing.ini")
        else:
            ini = self.tmp / "webserver.ini"
            ini.write_text(ini_text, encoding="utf-8")
            environ["WEBSERVER_CONFIG"] = str(ini)
        environ.update(env or {})
        with mock.patch.dict(os.environ, environ, clear=True):
            return webserver.load_config(["webserver.py", *argv])

    # Without a configuration file everything comes from the built-in defaults.
    def test_missing_file_uses_defaults(self):
        cfg, _, found = self.load()
        self.assertFalse(found)
        self.assertEqual(cfg.port, 9090)
        self.assertEqual(cfg.host, "0.0.0.0")
        self.assertEqual(cfg.max_workers, 32)
        self.assertTrue(cfg.directory_listing)
        self.assertEqual(cfg.file_buffer_size, 65536)
        self.assertEqual(cfg.socket_timeout, 10)
        self.assertEqual(cfg.log_level, "INFO")
        self.assertEqual(cfg.log_backups, 5)

    # Every setting can be read from the file; the log level is normalised to upper case.
    def test_values_from_file(self):
        cfg, path, found = self.load(
            "[server]\nhost = 127.0.0.1\nport = 8123\ndocument_root = site\n"
            "max_workers = 4\nsocket_timeout = 2.5\nmax_header_bytes = 1000\ndirectory_listing = n\nfile_buffer_size = 4096\n"
            "[logging]\nlevel = warning\ndirectory = mylogs\nmax_bytes = 2048\nbackup_count = 2\n"
        )
        self.assertTrue(found)
        self.assertEqual(path, self.tmp / "webserver.ini")
        self.assertEqual(cfg.host, "127.0.0.1")
        self.assertEqual(cfg.port, 8123)
        self.assertEqual(cfg.max_workers, 4)
        self.assertEqual(cfg.socket_timeout, 2.5)
        self.assertEqual(cfg.max_header_bytes, 1000)
        self.assertFalse(cfg.directory_listing)
        self.assertEqual(cfg.file_buffer_size, 4096)
        self.assertEqual(cfg.log_level, "WARNING")  # normalised to upper case
        self.assertEqual(cfg.log_max_bytes, 2048)
        self.assertEqual(cfg.log_backups, 2)

    # yes/no, y/n, true/false, on/off and 1/0 are all valid for a boolean setting.
    def test_directory_listing_accepts_several_boolean_spellings(self):
        cases = {"yes": True, "y": True, "true": True, "on": True, "1": True,
                 "no": False, "n": False, "false": False, "off": False, "0": False}
        for text, expected in cases.items():
            with self.subTest(text):
                cfg, _, _ = self.load(f"[server]\ndirectory_listing = {text}\n")
                self.assertEqual(cfg.directory_listing, expected)

    # Relative paths in the file start at the directory of the file, not at the current directory.
    def test_relative_paths_are_resolved_from_the_ini_directory(self):
        cfg, _, _ = self.load("[server]\ndocument_root = site\n[logging]\ndirectory = mylogs\n")
        self.assertEqual(cfg.root, self.tmp / "site")
        self.assertEqual(cfg.log_dir, self.tmp / "mylogs")

    # An absolute path in the file is used as it is.
    def test_absolute_paths_are_kept(self):
        other = self.tmp / "elsewhere"
        cfg, _, _ = self.load(f"[server]\ndocument_root = {other}\n")
        self.assertEqual(cfg.root, other)

    # A comment after a value (with ; or #) is ignored.
    def test_inline_comments_are_supported(self):
        cfg, _, _ = self.load("[server]\nport = 8124 ; inline\nmax_workers = 3 # another\n")
        self.assertEqual((cfg.port, cfg.max_workers), (8124, 3))

    # A file that sets only some values leaves the rest at their defaults.
    def test_missing_keys_and_sections_fall_back_to_defaults(self):
        cfg, _, _ = self.load("[server]\nport = 8125\n")
        self.assertEqual(cfg.port, 8125)
        self.assertEqual(cfg.max_workers, 32)
        self.assertEqual(cfg.log_level, "INFO")

    # The port and the document root given on the command line win over the file.
    def test_command_line_overrides_file(self):
        site = self.tmp / "cli_site"
        cfg, _, _ = self.load("[server]\nport = 8123\ndocument_root = site\n", argv=["9300", str(site)])
        self.assertEqual(cfg.port, 9300)
        self.assertEqual(cfg.root, site)

    # Giving only the port leaves the document root from the file.
    def test_port_argument_alone_keeps_root_from_file(self):
        cfg, _, _ = self.load("[server]\nport = 8123\ndocument_root = site\n", argv=["9301"])
        self.assertEqual(cfg.port, 9301)
        self.assertEqual(cfg.root, self.tmp / "site")

    # The LOG_LEVEL environment variable wins over the file (and is case-insensitive).
    def test_log_level_env_overrides_file(self):
        cfg, _, _ = self.load("[logging]\nlevel = WARNING\n", env={"LOG_LEVEL": "debug"})
        self.assertEqual(cfg.log_level, "DEBUG")

    # Each kind of invalid setting makes the program exit with a message instead of starting.
    def test_invalid_values_exit(self):
        bad_inis = {
            "non-numeric port": "[server]\nport = abc\n",
            "port zero": "[server]\nport = 0\n",
            "port too large": "[server]\nport = 70000\n",
            "zero workers": "[server]\nmax_workers = 0\n",
            "zero timeout": "[server]\nsocket_timeout = 0\n",
            "zero header limit": "[server]\nmax_header_bytes = 0\n",
            "invalid boolean": "[server]\ndirectory_listing = maybe\n",
            "zero file buffer": "[server]\nfile_buffer_size = 0\n",
            "unknown level": "[logging]\nlevel = LOUD\n",
            "negative backups": "[logging]\nbackup_count = -1\n",
            "no section header": "port = 9090\n",
        }
        for name, text in bad_inis.items():
            with self.subTest(name):
                with self.assertRaises(SystemExit):
                    self.load(text)

    # A port on the command line that is not a number, or is out of range, makes the program exit.
    def test_invalid_command_line_port_exits(self):
        for port in ("abc", "0", "99999"):
            with self.subTest(port=port):
                with self.assertRaises(SystemExit):
                    self.load("[server]\nport = 8123\n", argv=[port])

    # An unknown LOG_LEVEL makes the program exit too.
    def test_invalid_log_level_env_exits(self):
        with self.assertRaises(SystemExit):
            self.load("", env={"LOG_LEVEL": "LOUD"})


class HandleTests(ServerTestCase):
    """End-to-end tests of handle(): every request goes through a real socket pair.

    They cover parsing, routing, the response and the logging together, the way a client sees them.
    """

    def request(self, raw: bytes) -> bytes:
        """Run handle() on one end of a socket pair and return the full response.

        Args:
            raw: The bytes the client sends.

        Returns:
            Everything the server sent back, read until it closed the connection.
        """
        # Socket pair: handle() serves one end in a thread, the test plays the client on the other.
        server_side, client_side = socket.socketpair()
        worker = threading.Thread(target=webserver.handle, args=(server_side, ("127.0.0.1", 50000)))
        worker.start()
        client_side.settimeout(3)
        try:
            client_side.sendall(raw)
            # Read until the server closes the connection, which it does after answering.
            data = b""
            while True:
                chunk = client_side.recv(4096)
                if not chunk:
                    break
                data += chunk
        finally:
            client_side.close()
            worker.join(5)
        return data

    def get(self, target: str, method: str = "GET"):
        """Send a request for a target and parse the answer.

        Args:
            target: The request target, e.g. "/docs/?x=1".
            method: The HTTP method.

        Returns:
            A tuple (status_line, headers, body), as split_response() gives it.
        """
        return split_response(self.request(f"{method} {target} HTTP/1.1\r\nHost: test\r\n\r\n".encode()))

    # A plain GET of an existing file: 200, its content, the type from its extension and the
    # standard headers.
    def test_get_index(self):
        status_line, headers, body = self.get("/")
        self.assertEqual(status_line, "HTTP/1.1 200 OK")
        self.assertEqual(body, b"<h1>hi</h1>")
        self.assertEqual(headers["content-type"], "text/html")
        self.assertEqual(headers["content-length"], str(len(body)))
        self.assertEqual(headers["connection"], "close")

    # The Content-Type comes from the file extension, with a generic type for unknown ones.
    def test_content_types(self):
        self.assertEqual(self.get("/style.css")[1]["content-type"], "text/css")
        self.assertEqual(self.get("/data.unknownext")[1]["content-type"], "application/octet-stream")

    # A directory serves its index.html, and a query string or a fragment does not stop a file from
    # being found.
    def test_directory_index_and_query_string(self):
        self.assertEqual(self.get("/docs/")[2], b"docs index")
        self.assertEqual(self.get("/index.html?x=1#frag")[0], "HTTP/1.1 200 OK")

    # HEAD gets the same headers as GET, but no body.
    def test_head_has_headers_but_no_body(self):
        status_line, headers, body = self.get("/", method="HEAD")
        self.assertEqual(status_line, "HTTP/1.1 200 OK")
        self.assertEqual(headers["content-length"], str(len(b"<h1>hi</h1>")))
        self.assertEqual(body, b"")

    # A file that does not exist gives 404.
    def test_not_found(self):
        self.assertEqual(self.get("/missing.html")[0], "HTTP/1.1 404 Not Found")

    # A trailing slash on the URL of a file (/index.html/) does not name a file: 404.
    def test_trailing_slash_on_a_file_is_not_found(self):
        self.assertEqual(self.get("/index.html/")[0], "HTTP/1.1 404 Not Found")

    # /docs is redirected to /docs/, so the relative links inside the directory work.
    def test_directory_without_trailing_slash_redirects(self):
        status_line, headers, _ = self.get("/docs")
        self.assertEqual(status_line, "HTTP/1.1 301 Moved Permanently")
        self.assertEqual(headers["location"], "/docs/")

    # The redirect keeps the query string.
    def test_redirect_keeps_the_query_string(self):
        self.assertEqual(self.get("/docs?x=1")[1]["location"], "/docs/?x=1")

    # A request with no path, only a query ("GET ?x=1"), redirects to the root and never to "//",
    # which would mean another host.
    def test_redirect_for_an_empty_path_goes_to_the_root(self):
        status_line, headers, _ = self.get("?x=1")
        self.assertEqual(status_line, "HTTP/1.1 301 Moved Permanently")
        self.assertEqual(headers["location"], "/?x=1")  # never "//?x=1"

    # Extra slashes ("//docs") are collapsed in the redirect, so it cannot turn into a link to
    # another server.
    def test_redirect_never_points_to_another_host(self):
        status_line, headers, _ = self.get("//docs")
        self.assertEqual(status_line, "HTTP/1.1 301 Moved Permanently")
        self.assertEqual(headers["location"], "/docs/")

    # A directory without index.html gets an HTML listing: directories first, then files without
    # regard to case, with the links encoded and the names escaped.
    def test_directory_listing_is_generated_when_there_is_no_index(self):
        status_line, headers, body = self.get("/empty/")
        text = body.decode("utf-8")
        self.assertEqual(status_line, "HTTP/1.1 200 OK")
        self.assertTrue(headers["content-type"].startswith("text/html"))
        self.assertEqual(headers["content-length"], str(len(body)))
        self.assertIn("Index of /empty/", text)
        self.assertIn('href="../"', text)
        # directories first, then files sorted case-insensitively
        links = ['href="sub/"', 'href="A.txt"', 'href="b.txt"', 'href="my%20file.txt"', 'href="r%26d.txt"']
        positions = [text.index(link) for link in links]
        self.assertEqual(positions, sorted(positions))
        self.assertIn(">r&amp;d.txt<", text)

    # The listing of the document root has no "../" link: there is nothing above it to go to.
    def test_root_listing_has_no_parent_link(self):
        webserver.config = replace(webserver.config, root=self.root / "empty")
        text = self.get("/")[2].decode("utf-8")
        self.assertNotIn('href="../"', text)
        self.assertIn('href="sub/"', text)

    # A link of the listing (with %20 for a space) leads back to the file.
    def test_listing_links_can_be_followed(self):
        self.assertIn('href="my%20file.txt"', self.get("/empty/")[2].decode("utf-8"))
        self.assertEqual(self.get("/empty/my%20file.txt")[2], b"spaced")

    # HEAD on a listing sends only the headers.
    def test_head_on_a_listing_has_no_body(self):
        status_line, headers, body = self.get("/empty/", method="HEAD")
        self.assertEqual(status_line, "HTTP/1.1 200 OK")
        self.assertEqual(body, b"")
        self.assertGreater(int(headers["content-length"]), 0)

    # If the directory has an index.html, it is served instead of the listing.
    def test_index_is_served_instead_of_a_listing(self):
        self.assertEqual(self.get("/docs/")[2], b"docs index")

    # With directory_listing off, a directory without index.html gives 404, but one with index.html
    # still works.
    def test_listing_disabled_returns_not_found_but_still_serves_indexes(self):
        webserver.config = replace(webserver.config, directory_listing=False)
        self.assertEqual(self.get("/empty/")[0], "HTTP/1.1 404 Not Found")
        self.assertEqual(self.get("/docs/")[2], b"docs index")

    # A symbolic link that points outside the root is not listed and cannot be requested (403).
    # Skipped where symlinks cannot be created (some Windows setups).
    def test_listing_hides_symlinks_that_escape_the_root(self):
        try:
            os.symlink(self.root.parent / "secret.txt", self.root / "empty" / "escape.txt")
        except (OSError, NotImplementedError):
            self.skipTest("symlinks are not available here")
        self.assertNotIn("escape.txt", self.get("/empty/")[2].decode("utf-8"))
        self.assertEqual(self.get("/empty/escape.txt")[0], "HTTP/1.1 403 Forbidden")

    # Traversal written with %2e%2e is answered 403, like a plain "..".
    def test_percent_encoded_path_traversal_is_forbidden(self):
        for target in ("/%2e%2e/secret.txt", "/docs/%2E%2E/%2E%2E/secret.txt"):
            with self.subTest(target=target):
                self.assertEqual(self.get(target)[0], "HTTP/1.1 403 Forbidden")

    # A %00 in the path is a bad request (400).
    def test_null_byte_in_path_is_a_bad_request(self):
        self.assertEqual(self.get("/index.html%00.png")[0], "HTTP/1.1 400 Bad Request")

    # A client that sends an incomplete request and then stops gets 408 after the socket timeout.
    def test_request_timeout_returns_408(self):
        webserver.config = replace(webserver.config, socket_timeout=0.3)
        with self.assertLogs("webserver", level="WARNING"):
            status_line, headers, _ = split_response(self.request(b"GET / HTTP/1.1\r\nHost: te"))
        self.assertEqual(status_line, "HTTP/1.1 408 Request Timeout")
        self.assertEqual(headers["connection"], "close")

    # Climbing out of the root gives 403, serves nothing and leaves a warning in the log.
    def test_path_traversal_is_forbidden_and_logged(self):
        for target in ("/../secret.txt", "/docs/../../secret.txt"):
            with self.subTest(target=target):
                with self.assertLogs("webserver", level="WARNING") as logs:
                    status_line, _, body = self.get(target)
                self.assertEqual(status_line, "HTTP/1.1 403 Forbidden")
                self.assertNotIn(b"secret", body)
                self.assertTrue(any("Path traversal" in line for line in logs.output))

    # Methods other than GET and HEAD give 501.
    def test_unsupported_methods(self):
        for method in ("POST", "PUT", "DELETE"):
            with self.subTest(method=method):
                self.assertEqual(self.get("/", method=method)[0], "HTTP/1.1 501 Not Implemented")

    # A request line that is not "METHOD target VERSION" gives 400.
    def test_malformed_request_line(self):
        status_line, _, _ = split_response(self.request(b"garbage\r\n\r\n"))
        self.assertEqual(status_line, "HTTP/1.1 400 Bad Request")

    # A request head bigger than max_header_bytes gives 400 (the limit is lowered for the test).
    def test_oversized_headers(self):
        webserver.config = replace(webserver.config, max_header_bytes=100)
        raw = b"GET / HTTP/1.1\r\nX-Big: " + b"a" * 500 + b"\r\n\r\n"
        status_line, _, _ = split_response(self.request(raw))
        self.assertEqual(status_line, "HTTP/1.1 400 Bad Request")

    # A client that connects and closes without sending anything must not break the handler: the
    # access log shows a 400 with 0 bytes sent.
    def test_client_that_disconnects_without_sending(self):
        server_side, client_side = socket.socketpair()
        client_side.close()
        with self.assertLogs("webserver.access", level="INFO") as logs:
            webserver.handle(server_side, ("127.0.0.1", 50000))  # must not raise
        self.assertIn('"-" 0 0B', logs.output[0])  # nothing could be sent back

    # A client that connects and sends nothing gets 408 after the socket timeout.
    def test_silent_client_gets_408(self):
        webserver.config = replace(webserver.config, socket_timeout=0.3)
        with self.assertLogs("webserver", level="WARNING"):
            status_line, _, _ = split_response(self.request(b""))
        self.assertEqual(status_line, "HTTP/1.1 408 Request Timeout")

    # Each request writes exactly one line to the access log, with the client, the request and the
    # status.
    def test_access_log_line(self):
        with self.assertLogs("webserver.access", level="INFO") as logs:
            self.get("/missing.html")
        self.assertEqual(len(logs.output), 1)
        self.assertIn('127.0.0.1 "GET /missing.html" 404', logs.output[0])

    # A 300 KB file, streamed in chunks of 1000 bytes, arrives complete and unchanged.
    def test_large_file_is_streamed_in_chunks_and_arrives_intact(self):
        webserver.config = replace(webserver.config, file_buffer_size=1000)
        status_line, headers, body = self.get("/big.bin")
        self.assertEqual(status_line, "HTTP/1.1 200 OK")
        self.assertEqual(headers["content-length"], str(len(self.big_data)))
        self.assertEqual(body, self.big_data)

    # HEAD on a large file reports its size without sending it.
    def test_head_of_a_large_file_has_its_length_but_no_body(self):
        status_line, headers, body = self.get("/big.bin", method="HEAD")
        self.assertEqual(status_line, "HTTP/1.1 200 OK")
        self.assertEqual(headers["content-length"], str(len(self.big_data)))
        self.assertEqual(body, b"")

    # The bytes in the access log include the streamed body, not only the headers.
    def test_access_log_counts_the_streamed_bytes(self):
        with self.assertLogs("webserver.access", level="INFO") as logs:
            self.get("/big.bin")
        match = re.search(r'"GET /big.bin" 200 (\d+)B', logs.output[0])
        self.assertIsNotNone(match)
        self.assertGreater(int(match.group(1)), len(self.big_data))  # headers + body

    # If the client leaves in the middle of a download, the worker ends cleanly and the log still
    # shows the 200.
    def test_client_that_disconnects_mid_download(self):
        (self.root / "huge.bin").write_bytes(b"x" * 5_000_000)  # bigger than the socket buffers
        server_side, client_side = socket.socketpair()
        worker = threading.Thread(target=webserver.handle, args=(server_side, ("127.0.0.1", 50000)))
        with self.assertLogs("webserver.access", level="INFO") as logs:
            worker.start()
            client_side.sendall(b"GET /huge.bin HTTP/1.1\r\nHost: test\r\n\r\n")
            client_side.recv(100)
            client_side.close()
            worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertIn('"GET /huge.bin" 200', logs.output[0])

    # Hidden files and directories, and everything inside them, give 404 for GET and HEAD, as if
    # they did not exist.
    def test_hidden_files_and_directories_are_not_found(self):
        targets = ("/.hidden.txt", "/.git/config", "/.git", "/.git/", "/docs/.secret",
                   "/empty/.hiddenfile", "/empty/.hdir/", "/empty/.hdir/inside.txt")
        for target in targets:
            for method in ("GET", "HEAD"):
                with self.subTest(target=target, method=method):
                    self.assertEqual(self.get(target, method=method)[0], "HTTP/1.1 404 Not Found")

    # Hidden files cannot be reached by writing the dot as %2e, or by going through a "..", either.
    def test_hidden_files_cannot_be_reached_by_encoding_or_dotdot(self):
        for target in ("/%2ehidden.txt", "/docs/../.hidden.txt", "/%2Egit/config"):
            with self.subTest(target=target):
                self.assertEqual(self.get(target)[0], "HTTP/1.1 404 Not Found")

    # Hidden entries do not appear in a directory listing.
    def test_hidden_entries_are_not_listed(self):
        text = self.get("/empty/")[2].decode("utf-8")
        self.assertIn("A.txt", text)
        self.assertNotIn(".hiddenfile", text)
        self.assertNotIn(".hdir", text)

    # Hiding some files does not affect the visible ones around them.
    def test_visible_files_next_to_hidden_ones_are_still_served(self):
        self.assertEqual(self.get("/docs/index.html")[2], b"docs index")


class ConcurrencyTests(ServerTestCase):
    """Real TCP connections: many clients at the same time against a small thread pool."""

    # 30 clients connect at the same time to a server with only 4 worker threads and all of them
    # must get a complete answer: the pool makes the extra connections wait until a thread is free.
    def test_many_simultaneous_clients_with_a_small_pool(self):
        # A real listening socket; port 0 lets the system choose a free port.
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(("127.0.0.1", 0))
        listener.listen(32)
        listener.settimeout(0.2)
        port = listener.getsockname()[1]
        stop = threading.Event()
        # Only 4 workers: the other connections have to wait for a free one.
        pool = ThreadPoolExecutor(max_workers=4)

        # Plays the part of main(): accepts connections and hands them to the pool.
        def accept_loop():
            while not stop.is_set():
                try:
                    conn, addr = listener.accept()
                except socket.timeout:
                    continue
                except OSError:
                    return
                pool.submit(webserver.handle, conn, addr)

        acceptor = threading.Thread(target=accept_loop, daemon=True)
        acceptor.start()

        # One client: connect, send a request and read the answer until the server closes.
        def fetch(_):
            with socket.create_connection(("127.0.0.1", port), timeout=5) as client:
                client.sendall(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n")
                data = b""
                while True:
                    chunk = client.recv(4096)
                    if not chunk:
                        return data
                    data += chunk

        try:
            # 30 clients, 10 at a time.
            with ThreadPoolExecutor(max_workers=10) as clients:
                results = list(clients.map(fetch, range(30)))
        finally:
            # Stop accepting, close the listener and wait for the workers to finish.
            stop.set()
            acceptor.join(2)
            listener.close()
            pool.shutdown(wait=True)

        # Every client got a complete and correct answer.
        self.assertEqual(len(results), 30)
        for data in results:
            status_line, _, body = split_response(data)
            self.assertEqual(status_line, "HTTP/1.1 200 OK")
            self.assertEqual(body, b"<h1>hi</h1>")


class SetupLoggingTests(unittest.TestCase):
    """Tests for setup_logging(). Logging is global, so every test restores it afterwards."""

    NAMES = ("webserver", "webserver.access")

    def setUp(self):
        """Remember how the two server loggers are configured, to restore them later."""
        self._saved = {}
        for name in self.NAMES:
            lg = logging.getLogger(name)
            self._saved[name] = (lg.handlers[:], lg.level, lg.propagate)

    def tearDown(self):
        """Close the handlers the test added and restore the loggers as they were."""
        for name in self.NAMES:
            lg = logging.getLogger(name)
            handlers, level, propagate = self._saved[name]
            for handler in lg.handlers[:]:
                if handler not in handlers:
                    handler.close()
            lg.handlers[:] = handlers
            lg.setLevel(level)
            lg.propagate = propagate

    # Creates the log directory (also nested ones) and writes webserver.log and access.log. The file
    # gets everything (DEBUG) while the console follows the configured level.
    def test_creates_log_directory_and_writes_both_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            log_dir = Path(tmp) / "nested" / "logs"
            webserver.setup_logging(replace(BASE_CONFIG, log_dir=log_dir, log_level="WARNING"))

            webserver.log.debug("detailed debug message")
            webserver.access_log.info("access line")
            for name in self.NAMES:
                for handler in logging.getLogger(name).handlers:
                    handler.flush()

            self.assertIn("detailed debug message", (log_dir / "webserver.log").read_text(encoding="utf-8"))
            self.assertIn("access line", (log_dir / "access.log").read_text(encoding="utf-8"))

            # The console only shows what the configured level allows.
            console = [h for h in webserver.log.handlers if type(h) is logging.StreamHandler]
            self.assertEqual(len(console), 1)
            self.assertEqual(console[0].level, logging.WARNING)

            # Release the files so the temporary directory can be removed on every OS.
            for name in self.NAMES:
                lg = logging.getLogger(name)
                for handler in lg.handlers[:]:
                    handler.close()
                    lg.removeHandler(handler)


if __name__ == "__main__":
    unittest.main()
