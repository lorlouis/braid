#!/usr/bin/env python3
"""A prompt with no trailing newline must reach the terminal without a keypress.

The client coalesces stream output, so a prompt that does not end in a newline
must still be handed to the terminal without the next keystroke flushing it.
This drives a producer that writes a bare prompt with `os.write(2)` and then
blocks reading input, and asserts the prompt is on the terminal before any byte
is sent.

The producer generates the random token and publishes it through a side-channel
file, so it never appears in the echoed launch command. The deterministic
output/control boundary is covered by the Rust dispatch test; this suite covers
the complete user-visible path on both transports.

Both transports are covered and each is asserted to be the one in use: the
datagram case fails rather than silently retesting ssh if migration did not
happen.
"""

import os
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from drive import (  # noqa: E402
    BRD,
    DEST,
    Session,
    check,
    require_gate,
    tickets,
)

require_gate()

# os.write so nothing on the producer side buffers the tail; publish it through a
# side-channel file after the write; then block on stdin so the session stays open
# and no later output can flush the tail behind it.
PRODUCER = r"""
import os, time
mark = os.environ["BRD_TAIL_MARK"]
token = b"BRDTAIL_" + os.urandom(8).hex().encode()
os.write(1, token)
with open(mark + ".tmp", "wb") as ready:
    ready.write(token)
os.replace(mark + ".tmp", mark)
try:
    os.read(0, 1)
except Exception:
    pass
time.sleep(30)
"""


def _shellq(value: str) -> bytes:
    return ("'" + value.replace("'", "'\\''") + "'").encode()


def ssh_children(pid: int) -> int:
    out = subprocess.run(
        ["pgrep", "-P", str(pid), "-f", "ssh"], capture_output=True, text=True
    ).stdout.split()
    return len(out)


def udp_sockets(pid: int) -> int:
    out = subprocess.run(["ss", "-unap"], capture_output=True, text=True).stdout
    return len([line for line in out.splitlines() if f"pid={pid}," in line])


def run_case(name, datagram, results, workdir):
    mark = os.path.join(workdir, name)
    env = dict(os.environ)
    if not datagram:
        env["BRD_NO_DATAGRAM"] = "1"
    tickets_before = tickets()
    session = Session(argv=[BRD, "new", DEST], env=env)
    try:
        # A live shell before anything is measured; split so the command echo of
        # the sentinel cannot end the wait.
        session.send(b"printf 'BRD_SET''TLED\\n'\n")
        settled = check(
            f"{name}: shell settled", session.read_until(b"BRD_SETTLED", 20.0)
        )
        results.append(settled)
        if not settled:
            return
        # Give migration time to happen, then assert the transport actually in use
        # so a datagram case cannot pass on the ssh pipe.
        time.sleep(3.0)
        children = ssh_children(session.proc.pid)
        if datagram:
            results.append(
                check(f"{name}: session migrated off ssh ({children})", children == 0)
            )
        else:
            results.append(
                check(f"{name}: session stayed on ssh ({children})", children >= 1)
            )
        session.drain(0.6)
        # Only the mark path crosses in the command; the producer creates the
        # token, so command echo cannot satisfy the assertion below.
        session.send(
            b"BRD_TAIL_MARK=%s python3 -c %s\n"
            % (mark.encode(), _shellq(PRODUCER))
        )
        # Wait for the producer to publish the token, without sending terminal input.
        deadline = time.monotonic() + 15.0
        token = b""
        while time.monotonic() < deadline:
            if os.path.exists(mark):
                with open(mark, "rb") as ready:
                    token = ready.read()
                if token:
                    break
            session.drain(0.1)
        published = check(f"{name}: producer published the token", bool(token))
        results.append(published)
        if not published:
            return
        # A correct client shows the tail with no keypress. Several round trips is
        # ample on loopback; a stalled client shows nothing until the ' ' below.
        shown = session.read_until(token, 4.0)
        ok = check(f"{name}: tail shown before any keypress", shown)
        results.append(ok)
        if datagram:
            children = ssh_children(session.proc.pid)
            sockets = udp_sockets(session.proc.pid)
            results.append(
                check(
                    f"{name}: datagram path stayed active ({children} ssh, {sockets} udp)",
                    children == 0 and sockets >= 1,
                )
            )
        if not ok:
            session.send(b" ")
            after = session.read_until(token, 4.0)
            check(f"{name}: tail appeared only after a keypress ({after})", False)
    finally:
        # The client's quit chord closes this exact session and its shell group.
        closed = False
        try:
            session.send(b"\x1d.")
            closed = session.wait(15.0) == 0
        except OSError:
            pass
        finally:
            session.kill()
        deadline = time.monotonic() + 5.0
        while tickets() > tickets_before and time.monotonic() < deadline:
            time.sleep(0.05)
        closed = closed and tickets() <= tickets_before
        results.append(check(f"{name}: session closed", closed))


def main():
    results = []
    with tempfile.TemporaryDirectory(prefix="brd-tail-") as workdir:
        run_case("ssh", False, results, workdir)
        run_case("dgram", True, results, workdir)
    print()
    print(f"{sum(1 for ok in results if ok)}/{len(results)} checks passed")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
