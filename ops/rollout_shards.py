import argparse
import json
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path


def run(*command, capture=False, timeout=None):
    return subprocess.run(command, check=True, text=True, capture_output=capture, timeout=timeout).stdout


def build(args):
    run("docker", "build", "-t", args.image, args.context)
    run("docker", "run", "--rm", "--network", "none", args.image, "python", "-m", "unittest", "discover", "-s", "tests")


READINESS = """import sys, urllib.error, urllib.request
try:
    with urllib.request.urlopen('http://127.0.0.1:' + sys.argv[1] + '/readyz', timeout=2) as response:
        print(response.read().decode())
except urllib.error.HTTPError as error:
    print(error.read().decode())
"""


class Rollout:
    def __init__(self, args):
        self.args = args
        self.groups = json.loads(args.plan.read_text())["groups"]
        self.overrides = {"services": {}}
        if args.versions.exists():
            self.overrides = json.loads(args.versions.read_text())
        self.base = ["docker", "compose", "-f", str(args.compose), "-f", str(args.versions)]

    def save(self):
        with tempfile.NamedTemporaryFile(mode="w", dir=self.args.versions.parent, delete=False) as file:
            json.dump(self.overrides, file, indent=2)
        Path(file.name).replace(self.args.versions)

    def container(self, group):
        return run(*self.base, "ps", "-a", "-q", group, capture=True, timeout=15).strip()

    def revision(self, container):
        return run("docker", "inspect", "--format", "{{.Image}}", container, capture=True, timeout=10).strip()

    def readiness(self, container):
        if not container:
            return None
        try:
            output = run("docker", "exec", container, "python", "-c", READINESS, str(self.args.port), capture=True, timeout=8)
            return json.loads(output)
        except (subprocess.SubprocessError, ValueError):
            return None

    def wait(self, group):
        started = time.monotonic()
        deadline = started + self.args.timeout
        configured = False
        while time.monotonic() < deadline:
            state = self.readiness(self.container(group))
            if state:
                if not configured and state.get("expected_shards"):
                    deadline = max(deadline, started + state["startup_timeout"])
                    configured = True
                if state.get("ready") and sorted(self.groups[group]) == state.get("ready_shards"):
                    return state
                print(json.dumps({"group": group, **state}), flush=True)
            time.sleep(3)
        raise TimeoutError(f"Shard group {group} did not become ready")

    def record(self, event, group, previous, image, **extra):
        row = {"event": event, "at_utc": datetime.now(timezone.utc).isoformat(),
               "group": group, "previous_image": previous, "image": image, **extra}
        with self.args.journal.open("a", encoding="utf-8") as file:
            file.write(json.dumps(row) + "\n")
        print(json.dumps(row), flush=True)

    def switch(self, group, image):
        versions = self.overrides["services"]
        spec = dict(versions.get(group, {}))
        spec.update(image=image, stop_grace_period="45s")
        versions[group] = spec
        self.save()
        run(*self.base, "up", "-d", "--no-deps", "--no-build", "--pull", "never", group, timeout=90)
        return self.wait(group)

    def roll(self, groups, image):
        target = run("docker", "image", "inspect", "--format", "{{.Id}}", image, capture=True, timeout=10).strip()
        for group in groups:
            for other in self.groups.keys() - {group}:
                state = self.readiness(self.container(other))
                if not state or not state.get("ready") or state.get("ready_shards") != sorted(self.groups[other]):
                    raise RuntimeError(f"Other shard group {other} is unavailable")
            previous_container = self.container(group)
            if not previous_container:
                raise RuntimeError(f"Group {group} has no container to roll back to")
            previous = self.revision(previous_container)
            if previous == target:
                self.wait(group)
                continue
            previous_tag = "vocard-rollback:" + previous.removeprefix("sha256:")[:20]
            run("docker", "image", "tag", previous, previous_tag, timeout=20)
            started = time.monotonic()
            try:
                report = self.switch(group, image)
                actual = self.revision(self.container(group))
                if actual != target:
                    raise RuntimeError("Unexpected running image")
            except Exception as error:
                self.record("shard_rollout_failed", group, previous, target, error=type(error).__name__)
                try:
                    self.switch(group, previous_tag)
                    if self.revision(self.container(group)) != previous:
                        raise RuntimeError("Unexpected rollback image")
                except Exception as rollback_error:
                    self.record("shard_rollback_failed", group, target, previous, error=type(rollback_error).__name__)
                    raise
                self.record("shard_rollback_ready", group, target, previous)
                raise
            self.record("shard_rollout_ready", group, previous, actual,
                        service_interruption_seconds=round(time.monotonic() - started, 2),
                        ready_shards=report["ready_shards"], restored_players=report["restored_players"])


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    builder = commands.add_parser("build")
    builder.add_argument("--image", required=True)
    builder.add_argument("--context", default=".")
    switcher = commands.add_parser("switch")
    switcher.add_argument("--image", required=True)
    switcher.add_argument("--compose", required=True, type=Path)
    switcher.add_argument("--plan", required=True, type=Path)
    switcher.add_argument("--versions", required=True, type=Path)
    switcher.add_argument("--journal", default=Path("DEPLOYMENT_LOG.jsonl"), type=Path)
    switcher.add_argument("--port", default=8081, type=int)
    switcher.add_argument("--timeout", default=120, type=int)
    switcher.add_argument("--group", action="append")
    args = parser.parse_args()
    if args.command == "build":
        build(args)
        return
    import fcntl

    lock = args.versions.with_suffix(args.versions.suffix + ".lock")
    with lock.open("a") as file:
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        rollout = Rollout(args)
        groups = args.group or list(rollout.groups)
        if len(set(groups)) != len(groups) or not set(groups) <= rollout.groups.keys():
            parser.error("Unknown or repeated shard group")
        rollout.save()
        rollout.roll(groups, args.image)


if __name__ == "__main__":
    main()
