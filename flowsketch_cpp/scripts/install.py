"""Install verified ZIP inputs in place. Compatible with the container's Python 2.7."""
from __future__ import print_function
import fcntl
import os
import re
import socket
import sys
import tempfile
import zipfile

ROOT = os.environ.get("FLOWSKETCH_ROOT") or "/home/yzy/flowsketch"
CONTAINER_HOST = os.environ.get("FLOWSKETCH_CONTAINER_HOST") or "yzy_flowsketch"
CACHE = "flowsketch.zip"


def inputs(archive):
    files = {}
    for key in archive.namelist():
        if (not re.match(r"^(CMakeLists\.txt|(src|bin|scripts|tests|third_party|wire)/[\w./-]+)\Z", key)
                or any(part in ("", ".", "..") for part in key.split("/")) or key in files):
            raise ValueError("Invalid input: " + key)
        files[key] = archive.read(key)
    return files


def install(staged):
    if (ROOT == "/" or os.getcwd() != ROOT or not os.path.isfile("/.dockerenv")
            or socket.gethostname() != CONTAINER_HOST
            or os.readlink("/proc/self/fd/9") != ROOT + "/.flowsketch.lock"):
        raise RuntimeError("Expected the locked FlowSketch container workspace")
    fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if staged != CACHE and not re.match(r"^\.upload\.[A-Za-z0-9]{8}\Z", staged):
        raise ValueError("Unexpected staged ZIP")
    if os.path.islink(CACHE) or os.path.islink(staged):
        raise RuntimeError("Refusing linked ZIP")
    if not os.path.isfile(CACHE):
        for path in ("CMakeLists.txt", "src", "bin", "tests", "third_party", "scripts", "wire",
                     "tmp", "build", "build.log", "sapp_run", "history"):
            if os.path.lexists(path):
                raise RuntimeError("Unmanaged path in new workspace: " + path)
        old = {}
    else:
        with zipfile.ZipFile(CACHE) as archive:
            old = inputs(archive)
    with zipfile.ZipFile(staged) as archive:
        new = inputs(archive)

    # Check the entire update before writing. Keep unchanged mtimes for CMake.
    changed, removed = [], []
    for path in sorted(set(old) | set(new)):
        if os.path.realpath(path) != os.path.join(ROOT, path):
            raise RuntimeError("Linked path: " + path)
        current = None
        if os.path.lexists(path):
            if not os.path.isfile(path) or os.stat(path).st_nlink != 1:
                raise RuntimeError("Expected regular file: " + path)
            with open(path, "rb") as f:
                current = f.read()
        if current == new.get(path):
            continue
        if current is not None and current != old.get(path):
            raise RuntimeError("Unpublished edit in container: " + path)
        (changed if path in new else removed).append(path)

    if removed:
        if os.path.islink("history"):
            raise RuntimeError("Linked history directory")
        if not os.path.isdir("history"):
            os.mkdir("history")
        backup = tempfile.mkdtemp(prefix="removed.", dir="history")
        for path in removed:
            target = os.path.join(backup, path)
            if not os.path.isdir(os.path.dirname(target)):
                os.makedirs(os.path.dirname(target))
            os.rename(path, target)
    for path in changed:
        parent = os.path.dirname(path) or "."
        if not os.path.isdir(parent):
            os.makedirs(parent)
        fd, temp = tempfile.mkstemp(dir=parent)
        with os.fdopen(fd, "wb") as f:
            f.write(new[path])
        os.rename(temp, path)
    if staged != CACHE:
        os.rename(staged, CACHE)
    print("Inputs: %d changed, %d unchanged, %d retired" %
          (len(changed), len(new) - len(changed), len(removed)))


if __name__ == "__main__":
    install(sys.argv[1])
