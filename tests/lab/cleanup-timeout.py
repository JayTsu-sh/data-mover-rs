#!/usr/bin/env python3
"""Run one Linux lab cleanup under a deadline, including its process group."""
import argparse
import os
import signal
import subprocess


def run(command, timeout, grace):
    # Block before spawning so even an immediate exit or cancellation is
    # observed. This single-threaded supervisor alone holds flock's descriptor.
    events = {signal.SIGCHLD, signal.SIGALRM}
    watched = events | {signal.SIGTERM, signal.SIGINT, signal.SIGHUP}
    previous = signal.pthread_sigmask(signal.SIG_BLOCK, watched)
    child = subprocess.Popen(
        command, start_new_session=True, close_fds=True,
        preexec_fn=lambda: signal.pthread_sigmask(signal.SIG_SETMASK, previous),
    )

    def wait(seconds, signals):
        signal.setitimer(signal.ITIMER_REAL, seconds)
        while True:
            event = signal.sigwait(signals)
            if event != signal.SIGCHLD:
                return event
            # Ignore stop/continue notifications. Keep the leader's PID
            # reserved until the last group signal, even if Cargo exits first.
            if os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT):
                return None

    def send(sig):
        try:
            os.killpg(child.pid, sig)
        except ProcessLookupError:
            pass

    try:
        stop = wait(timeout, watched)
        if stop is not None:
            send(signal.SIGTERM)
            if wait(grace, events) is not None:
                return 137
            return 124 if stop == signal.SIGALRM else 128 + stop
    finally:
        # A worker can ignore TERM and outlive both Cargo and its shell.
        send(signal.SIGKILL)
        status = child.wait()
    return status if status >= 0 else 128 - status


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--grace", type=float, required=True)
    parser.add_argument("timeout", type=float)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.command or not (0 < args.timeout < float("inf") and 0 < args.grace < float("inf")):
        parser.error("expected a command and positive finite cleanup budgets in seconds")
    try:
        raise SystemExit(run(args.command, args.timeout, args.grace))
    except FileNotFoundError as error:
        parser.exit(127, f"Cannot start cleanup: {error}\n")
    except PermissionError as error:
        parser.exit(126, f"Cannot start cleanup: {error}\n")
