"""Package FlowSketch locally and sync only to its verified Docker workspace."""
import argparse
import base64
import getpass
import hashlib
import io
import os
from pathlib import Path
import re
import time
import zipfile

ROOT = Path(__file__).resolve().parent
ARCHIVE = ROOT / "flowsketch.zip"
JUMP = "10.26.22.142"
SERVER = "10.26.22.70"
CONTAINER = "yzy_flowsketch"
WORK = "/home/yzy/flowsketch"
BASE = "/home/mesasoft/sapp_run"
# Include only source inputs. Never ship wire/direct.*, deps, logs, WALs or captures.
PATTERNS = (
    "CMakeLists.txt", "src/CMakeLists.txt", "src/*.cpp", "src/*.h",
    "bin/*.inf", "bin/flowsketch.conf", "bin/tableinfo.conf", "bin/*.json",
    "scripts/*.sh", "scripts/*.py", "scripts/*.cmake",
    "tests/CMakeLists.txt", "tests/*.cpp", "tests/*.py",
    "wire/*.sh", "wire/*.cpp", "wire/*.py", "wire/*.tsv", "wire/*.proto",
    "wire/java/*.java", "wire/README.md",
    "third_party/datasketches/LICENSE", "third_party/datasketches/NOTICE",
    "third_party/datasketches/common/include/*.h*",
    "third_party/datasketches/fi/include/*.h*",
    "third_party/datasketches/hll/include/*.h*",
)


def package():
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        for pattern in PATTERNS:
            paths = sorted(ROOT.glob(pattern))
            if not paths:
                raise RuntimeError("Missing source: " + pattern)
            for path in paths:
                name = path.relative_to(ROOT).as_posix()
                if (not path.is_file() or path.resolve() != path or path.is_symlink()
                        or path.stat().st_nlink != 1 or not re.fullmatch(r"[\w./-]+", name)):
                    raise RuntimeError("Unsafe source: " + name)
                data = path.read_bytes().replace(b"\r\n", b"\n")
                archive.writestr(zipfile.ZipInfo(name), data, zipfile.ZIP_DEFLATED)
    data = stream.getvalue()
    print("ZIP", len(archive.namelist()), "files,", len(data), "bytes, SHA256",
          hashlib.sha256(data).hexdigest(), flush=True)
    return data


class Session:
    def __init__(self, client):
        self.channel = client.invoke_shell(width=160, height=40)
        self.channel.settimeout(20)

    def line(self, command):
        self.channel.sendall((command + "\r").encode())

    def wait(self, pattern, timeout=30):
        end = time.monotonic() + timeout
        buf = bytearray()
        while time.monotonic() < end:
            if self.channel.recv_ready():
                buf.extend(self.channel.recv(32768))
                text = re.sub(r"\x1b\[[0-9;?]*[a-zA-Z]", "", buf.decode(errors="replace"))
                text = text.replace("\r", "")
                if re.search(pattern, text):
                    return text
            elif self.channel.closed:
                break
            else:
                time.sleep(0.02)
        raise RuntimeError("Missing SSH response: " + pattern)

    def verify(self):
        self.wait("Opt>")
        self.line(SERVER)
        menu = self.wait("ID>")
        choices = re.findall(r"(\d+)\s*\|\s*ssh\b", menu, re.I)
        if len(choices) != 1:
            raise RuntimeError("Expected a unique SSH menu entry")
        self.line(choices[0])
        host_prompt = r"\[root@localhost [^\]]+\]#"
        self.wait(host_prompt)
        self.line(' unset HISTFILE; set +o history; echo "$SSH_CONNECTION"')
        connection = self.wait(host_prompt)
        match = re.search(r"\n(\S+ \d+ " + re.escape(SERVER) + r" 22)\n", connection)
        if not match:
            raise RuntimeError("Unexpected SSH server")
        print("SSH_CONNECTION", match[1], flush=True)
        self.line("docker inspect --type container -f '{{.Name}} {{.State.Status}} "
                  "{{.HostConfig.NetworkMode}} {{range .Mounts}}{{.Destination}} {{end}}' " + CONTAINER)
        inspect = self.wait(host_prompt)
        expected = "/" + CONTAINER + " running host"
        if not any(line.rstrip() == expected for line in inspect.splitlines()):
            raise RuntimeError("Unexpected name, status, network mode or mounts")
        print(expected, "mounts=[]", flush=True)
        self.line("docker exec " + CONTAINER + " sh -c 'test -f /.dockerenv && hostname && pwd'")
        if "\n" + CONTAINER + "\n" + BASE + "\n" not in self.wait(host_prompt):
            raise RuntimeError("Unexpected Docker environment, hostname or working directory")
        print("/.dockerenv OK", CONTAINER, BASE, flush=True)
        self.line("docker exec -it -e HISTFILE=/dev/null -e PS1='fs> ' " + CONTAINER +
                  " bash --noprofile --norc")
        self.wait(r"\nfs> ")
        self.line("stty -echo && set +o history && umask 077 && set -o pipefail && "
                  "test -f /.dockerenv && test \"$(hostname)\" = " + CONTAINER +
                  " && cd /home && pwd -P && stat -f -c %T .")
        if "\n/home\noverlayfs\n" not in self.wait(r"\nfs> "):
            raise RuntimeError("Expected /home on container overlayfs")
        # Even /home/yzy can be absent on a fresh container. Keep inspect read-only.
        for path in ("/home/yzy", WORK):
            self.run(f'test ! -L {path} && test "$(realpath -m {path})" = {path} && '
                     f'if test -e {path}; then test -d {path} && '
                     f'test "$(stat -f -c %T {path})" = overlayfs && '
                     f'echo "Existing {path} overlayfs"; else echo "New {path}"; fi')

    def run(self, command, timeout=30, show=True):
        self.line(command + "; echo FS_RESULT=$?")
        out = self.wait(r"\n?FS_RESULT=\d+\nfs> ", timeout)
        result, status = out.rsplit("FS_RESULT=", 1)
        if show and result.strip():
            print(result.strip(), flush=True)
        if not status.startswith("0\n"):
            raise RuntimeError("Container command failed: " + command[:60])
        return result.strip()

    def sync(self, data):
        self.run("mkdir -p " + WORK + " && cd " + WORK + " && test \"$(pwd -P)\" = " + WORK +
                 " && test \"$(stat -f -c %T .)\" = overlayfs && pwd -P && stat -f -c %T .")
        self.run("""test ! -L .flowsketch.lock && test ! -L flowsketch.zip &&
                 { test -z "$(ls -A)" ||
                   { test -f flowsketch.zip && test -f .flowsketch.lock &&
                     test "$(stat -c %h .flowsketch.lock)" = 1 &&
                     test "$(stat -c %h flowsketch.zip)" = 1; }; } &&
                 exec 9>>.flowsketch.lock && flock -n 9""".replace("\n", " "))
        sha = hashlib.sha256(data).hexdigest()
        name = self.run("if test -f flowsketch.zip && echo '" + sha +
                        "  flowsketch.zip' | sha256sum -c --status; then echo flowsketch.zip; "
                        "else mktemp .upload.XXXXXXXX; fi", show=False)
        if name == "flowsketch.zip":
            print("Reusing matching archive", flush=True)
        elif re.fullmatch(r"\.upload\.[A-Za-z0-9]{8}", name):
            encoded = base64.b64encode(data).decode("ascii")
            for i in range(0, len(encoded), 3000):
                self.run("printf %s " + encoded[i:i+3000] + " | base64 -d >>" + name, show=False)
        else:
            raise RuntimeError("Invalid staging path")
        self.run(f"echo '{sha}  {name}' | sha256sum -c - && "
                 f"unzip -p {name} scripts/install.py | python -B - {name}")

    def test(self, smoke=False):
        # Never run the direct producer or pass it a broker socket.
        self.run("unset FLOWSKETCH_BROKER_FD FLOWSKETCH_KAFKA FLOWSKETCH_WIRE_NODE "
                 "FLOWSKETCH_WIRE_OBS FLOWSKETCH_ROOT FLOWSKETCH_CONTAINER_HOST FLOWSKETCH_SAPP_BASE")
        replay = "grep -qx 'send_kafka_flag = 0' bin/flowsketch.conf && bash scripts/replay.sh"
        self.run(replay + (" --smoke" if smoke else ""), 900)
        self.run("cat sapp_run/exports.txt && test -f sapp_run/plug/business/flowsketch/flowsketch.so")
        if smoke:
            return
        self.run("bash scripts/clock_replay.sh 1", 120)
        self.run('d=$(mktemp -d "$PWD/wire/direct.XXXXXXXX") && echo "$d"')
        self.run('bash wire/direct.sh "$d" build && test -x "$d/build/src/wire_isolated"', 900)
        self.run('bash wire/sender_test.sh "$d/build"', 120)
        self.run('bash wire/outputs_test.sh "$d"', 360)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["pack", "inspect", "sync", "smoke", "test"])
    parser.add_argument("--key", type=Path, help="SSH private key instead of interactive password")
    args = parser.parse_args()
    data = None if args.mode == "inspect" else package()
    if args.mode == "pack":
        with ARCHIVE.open("xb") as out:
            out.write(data)
        return

    import paramiko
    with paramiko.SSHClient() as client:
        client.load_host_keys(str(Path.home() / ".ssh" / "known_hosts"))
        if args.key:
            auth = {"key_filename": str(args.key.expanduser())}
        else:
            auth = {"password": os.environ.pop("FLOWSKETCH_JUMP_PASSWORD", None)
                    or getpass.getpass("JumpServer password: ")}
        client.connect(JUMP, 2222, username="yangzeyu", timeout=15,
                       allow_agent=False, look_for_keys=False, **auth)
        session = Session(client)
        session.verify()
        if data is not None:
            session.sync(data)
        if args.mode in ("smoke", "test"):
            session.test(smoke=args.mode == "smoke")
        session.line("exit")
        session.wait(r"\[root@localhost [^\]]+\]#")
        session.line("exit")


if __name__ == "__main__":
    main()
