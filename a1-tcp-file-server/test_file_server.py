"""
Integration test for the multithreaded TCP file server.

This is a post-course addition (the original COMP 6231 submission was
verified manually). It boots the real Server in a background thread, drives
it with the real Client over a loopback socket, and asserts on the values
returned by the client command methods.

The server is started with USE_TEMP_DIR=1 so every connection gets its own
throwaway working directory and the test never touches real files.

Run standalone:   python3 test_file_server.py
Run with pytest:  pytest test_file_server.py
"""

import importlib.util
import os
import socket
import tempfile
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent


def _load(module_name, relative_path):
    """Load a module directly from its file path (server/ and client/ are not packages)."""
    spec = importlib.util.spec_from_file_location(module_name, HERE / relative_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


server_mod = _load("server", "server/server.py")
client_mod = _load("client", "client/client.py")


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _start_server(host, port):
    srv = server_mod.Server(host, port)
    thread = threading.Thread(target=srv.start, daemon=True)
    thread.start()
    return srv, thread


def _connect_client(host, port, attempts=50):
    """Connect the real Client, retrying until the server is listening."""
    client = client_mod.Client(host, port)
    last_err = None
    for _ in range(attempts):
        try:
            sock, token = client.initialize(host, port)
            return client, sock, token
        except (ConnectionRefusedError, OSError) as err:
            last_err = err
            time.sleep(0.1)
    raise RuntimeError(f"Server did not become ready: {last_err}")


def test_file_server_commands():
    # Isolate each connection's server-side working directory in a temp dir.
    os.environ["USE_TEMP_DIR"] = "1"

    host, port = "127.0.0.1", _free_port()
    _start_server(host, port)

    # Run in a scratch dir so client-side upload/download files stay contained.
    original_cwd = os.getcwd()
    scratch = tempfile.mkdtemp()
    os.chdir(scratch)
    try:
        client, sock, token = _connect_client(host, port)

        # A local file to upload. Words chosen for deterministic counts:
        # unique words = {alpha, beta, gamma} = 3; beta x2, gamma x3.
        sample = "alpha beta beta gamma gamma gamma"
        Path("sample.txt").write_text(sample)

        # Directory commands
        client.issue_mkdir("mkdir workdir", sock, token)
        client.issue_cd("cd workdir", sock, token)

        # Upload the local file. The client reads sample.txt from its own cwd;
        # the server writes it (by basename) into the server-side working dir.
        client.issue_ul("ul sample.txt", sock, token)

        assert client.issue_wordcount("wordcount sample.txt", sock, token) == 3
        assert client.issue_wordsort("wordsort sample.txt", sock, token) == [
            "alpha",
            "beta",
            "gamma",
        ]
        assert client.issue_search("search sample.txt beta,gamma", sock, token) == {
            "beta": 2,
            "gamma": 3,
        }
        # Splitting on "beta" yields 3 fragments.
        assert client.issue_split("split sample.txt beta", sock, token) == 3

        # Download the server copy back and confirm the round trip is byte-exact.
        Path("sample.txt").unlink()  # remove local copy first
        client.issue_dl("dl sample.txt", sock, token)
        assert Path("sample.txt").read_text() == sample

        client.issue_exit("exit", sock, token)
    finally:
        os.chdir(original_cwd)


if __name__ == "__main__":
    test_file_server_commands()
    print("PASS: test_file_server_commands")
