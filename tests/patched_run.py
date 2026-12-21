"""Run reddit_zst_filter_zstandard.py with one thing changed, for tests of what a
test cannot cause from outside the process (see conftest.Child):

  python patched_run.py interrupt-on-file <file> <arguments>
      Ctrl+C once <file> exists. Like a real Ctrl+C on Windows, the main thread
      notices it only when it runs Python code, not while it waits for a lock.
      (A file, not stdin: on Windows a thread blocked reading a pipe can stall the others.)
  python patched_run.py manifest-fails <arguments>
      Writing _manifest.jsonl fails as on a full disk.
"""
import _thread
import os
import runpy
import sys
import threading
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(REPO, "reddit_zst_filter_zstandard.py")


def interrupt_on_file(path):
    while not os.path.exists(path):
        time.sleep(0.05)
    _thread.interrupt_main()


def append_manifest_fails(output_dir, record):
    raise OSError(28, "No space left on device")


if __name__ == "__main__":
    sys.path.insert(0, REPO)
    mode = sys.argv.pop(1)
    if mode == "interrupt-on-file":
        threading.Thread(target=interrupt_on_file, args=(sys.argv.pop(1),), daemon=True).start()
    elif mode == "manifest-fails":
        import reddit_run_state
        reddit_run_state.append_manifest = append_manifest_fails  # before the script imports it
    else:
        sys.exit(f"unknown mode {mode}")
    sys.argv[0] = SCRIPT
    runpy.run_path(SCRIPT, run_name="__main__")
