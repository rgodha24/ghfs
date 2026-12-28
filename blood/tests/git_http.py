"""Isolated Git repositories and a loopback smart HTTP origin for integration tests."""

import http.server
import json
import os
import re
import signal
import subprocess
import threading
import time
import urllib.parse


def git_env(home):
    # Keep the caller's Git configuration and credentials out of the fixtures.
    return dict(PATH=os.environ["PATH"], HOME=str(home), GIT_CONFIG_NOSYSTEM="1",
                GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT="0")


def git(directory, *args, data=None, timeout=120):
    env = git_env(directory)
    env["GIT_AUTHOR_DATE"] = env["GIT_COMMITTER_DATE"] = "2024-01-01T00:00:00Z"
    result = subprocess.run(
        ["git", "-C", str(directory), "-c", "user.name=ghfs-e2e", "-c", "user.email=e2e@example.invalid",
         "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false", *args],
        input=data, capture_output=True, env=env, timeout=timeout,
    )
    if result.returncode:
        raise RuntimeError(f"git {args} failed: {result.stderr.decode(errors='replace')}")
    return result.stdout


def kill_backend(process):
    # http-backend can have an upload-pack child streaming a response.
    if process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=15)


class GitHttpServer:
    """Serve fixture repositories with git http-backend outside the measured daemon."""

    def __init__(self, remote, log):
        self.lock = threading.Lock()
        self.requests = []
        self.children = set()
        self.closed = False
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                parsed = urllib.parse.urlsplit(self.path)
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 <= length <= 1024 * 1024:
                    self.send_error(413)
                    return
                body = self.rfile.read(length)
                wants = re.findall(rb"want ([0-9a-f]{40})", body)
                entry = {"time": time.time(), "method": self.command,
                         "path": parsed.path, "wants": [s.decode() for s in wants]}
                env = dict(git_env(remote), GIT_PROJECT_ROOT=str(remote),
                           GIT_HTTP_EXPORT_ALL="1", PATH_INFO=parsed.path,
                           QUERY_STRING=parsed.query, REQUEST_METHOD=self.command,
                           CONTENT_TYPE=self.headers.get("Content-Type", ""),
                           CONTENT_LENGTH=str(length),
                           HTTP_GIT_PROTOCOL=self.headers.get("Git-Protocol", ""),
                           SERVER_PROTOCOL="HTTP/1.0", REMOTE_ADDR="127.0.0.1")
                with owner.lock:
                    if owner.closed:
                        return
                    owner.requests.append(entry)
                    with log.open("a") as stream:
                        stream.write(json.dumps(entry) + "\n")
                    process = subprocess.Popen(
                        ["git", "http-backend"], env=env, stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True,
                    )
                    owner.children.add(process)
                try:
                    with process.stdin:
                        process.stdin.write(body)
                    self.stream_response(process.stdout)
                    process.wait(timeout=30)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    kill_backend(process)
                    process.stdout.close()
                    with owner.lock:
                        owner.children.discard(process)

            do_POST = do_GET

            def stream_response(self, output):
                headers = []
                code = 200
                total = 0
                while True:
                    line = output.readline(65537)
                    total += len(line)
                    if total > 65536 or not line:
                        raise RuntimeError("invalid CGI response headers")
                    if line in (b"\r\n", b"\n"):
                        break
                    name, value = line.decode("latin1").rstrip("\r\n").split(":", 1)
                    if name.lower() == "status":
                        code = int(value.strip().split()[0])
                    else:
                        headers.append((name, value.strip()))
                self.send_response(code)
                for name, value in headers:
                    self.send_header(name, value)
                self.end_headers()
                while chunk := output.read(65536):
                    self.wfile.write(chunk)

        self.http = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.http.server_port}"

    def snapshot(self):
        with self.lock:
            return list(self.requests)

    def close(self):
        with self.lock:
            self.closed = True
            children = list(self.children)
        for process in children:
            kill_backend(process)
        self.http.shutdown()
        self.http.server_close()
        self.thread.join(timeout=5)
