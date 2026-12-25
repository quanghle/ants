#!/usr/bin/env python3
"""Service-split e2e fixture and its standard-library-only contract tests."""

import argparse
import contextlib
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
import urllib.error
import urllib.request


ROOT = Path(__file__).resolve().parent.parent
PIN = ROOT / "crates/ants-server/previous.sha256"
ACCOUNT = "AAXEXIVBAQGS6YVKZSYHQY2QOSNWGWBG3HZS2UVXLOWOHCJ5NQAKFDGF"
SURFACES = ("login", "ask", "reply", "inbox", "thread", "task", "board", "milestone", "trail")


def command(args, **kwargs):
    try:
        return subprocess.run([str(arg) for arg in args], check=True, text=True, capture_output=True, **kwargs)
    except subprocess.CalledProcessError as error:
        if error.stdout: print(error.stdout, file=sys.stderr)
        if error.stderr: print(error.stderr, file=sys.stderr)
        raise


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]

def released_protocol():
    return json.loads((ROOT / "api/openapi.json").read_text())["info"]["x-ants-protocol"]


def http_request(url, path="/v1/version", protocol=None):
    headers = {"Ants-Protocol": str(protocol)} if protocol is not None else {}
    request = urllib.request.Request(url + path, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=2) as response:
            return response.status, response.headers, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, error.headers, json.load(error)


def ready(process, url):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"ants-server exited {process.returncode}")
        try:
            status, _, body = http_request(url)
            if status == 200 and body["server"] == "ants-server":
                return body
        except (OSError, urllib.error.URLError, http.client.HTTPException):
            time.sleep(0.1)
    raise RuntimeError(f"ants-server was not ready at {url}")


def pins(path=PIN):
    records = []
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if len(fields) != 4 or not re.fullmatch("[0-9a-f]{64}", fields[0]):
            raise ValueError(f"invalid previous-release pin: {line}")
        digest, tag, target, asset = fields
        if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9.-]+)?", tag):
            raise ValueError(f"invalid previous-release tag: {tag}")
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", target) or not re.fullmatch(r"[A-Za-z0-9_.-]+\.(?:tar\.gz|zip)", asset):
            raise ValueError(f"invalid previous-release asset: {line}")
        if target not in ("x86_64-unknown-linux-gnu", "aarch64-apple-darwin"):
            raise ValueError(f"unsupported previous-release target: {target}")
        records.append((digest, tag, target, asset))
    return records


def previous(pin, target, out, download, role="ants"):
    matching = [row for row in pins(pin) if row[2] == target]
    if not matching:
        return None
    if len(matching) != 1:
        raise ValueError(f"multiple previous-release pins for {target}")
    digest, tag, _, asset = matching[0]
    archive = out / asset
    if not archive.exists():
        download(tag, asset, archive)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
        raise ValueError(f"previous-release digest mismatch: {asset}")
    shutil.unpack_archive(str(archive), str(out))
    binaries = list(out.glob(f"ants-*/{target}/{role}")) + list(out.glob(f"ants-*/{role}"))
    if len(binaries) != 1:
        raise ValueError(f"expected exactly one {role} binary in {asset}, found {len(binaries)}")
    return binaries[0]


def download(tag, asset, archive):
    command(["gh", "release", "download", tag, "--repo", "quanghle/ants", "--pattern", asset, "--dir", archive.parent])


def cli_env(home, binary):
    env = {key: value for key, value in os.environ.items()
           if key not in ("ANTS_CREDS", "ANTS_NATS_URL", "ANTS_JS_DOMAIN", "ANTS_COLONY", "ANTS_SERVER")
           and not key.startswith("CARGO_")}
    env.update(HOME=str(home), USERPROFILE=str(home), XDG_CONFIG_HOME=str(home / "config"),
               XDG_DATA_HOME=str(home / "data"), PATH=str(binary.parent))
    return env


def probe_client(binary, expected):
    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(self.headers.get("Ants-Protocol"))
            data = b'{"release":"test","protocol":1,"min_protocol":1,"server":"probe"}'
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_):
            pass

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            command([binary, "--server", f"http://127.0.0.1:{server.server_port}", "version"])
        finally:
            server.shutdown()
            thread.join()
    if seen != [str(expected)]:
        raise RuntimeError(f"{binary} advertised {seen}, expected protocol {expected}")


def cli_help(cli, env):
    return command([cli, "--help"], env=env).stdout


def service_probe(cli, url, env):
    data = json.loads(command([cli, "--server", url, "version"], env=env).stdout)
    if data.get("server") != "ants-server":
        raise RuntimeError("version did not reach ants-server")
    doctor = subprocess.run([str(cli), "--server", url, "doctor", "--json"], env=env, text=True, capture_output=True)
    diagnostics = [json.loads(line) for line in doctor.stdout.splitlines() if line.startswith("{")]
    if not any(row.get("check") == "service" and row.get("status") == "ok" for row in diagnostics):
        raise RuntimeError(f"doctor did not reach ants-server: {doctor.stdout} {doctor.stderr}")
    return data


def cli_scenario(cli, url, env):
    help_text = cli_help(cli, env)
    missing = [name for name in SURFACES if not re.search(rf"^\s+{name}\s", help_text, re.M)]
    if missing:
        raise RuntimeError("CLI-only service surfaces are not implemented: " + ", ".join(missing))
    for args in (["login", "--help"], ["ask", "--help"], ["reply", "--help"], ["inbox", "--help"], ["thread", "--help"],
                 ["task", "--help"], ["board", "--help"], ["milestone", "--help"], ["trail", "--help"]):
        if not command([cli, *args], env=env).stdout.strip():
            raise RuntimeError(f"no CLI surface for {' '.join(args)}")
    service_probe(cli, url, env)
    if os.environ.get("ANTS_E2E_EXTERNAL"):
        return
    node = os.environ.get("ANTS_E2E_NODE")
    if not node or not Path(node).is_file():
        raise RuntimeError("the CLI-only fixture needs ANTS_E2E_NODE pointing to a built ants-node binary")
    command(["cargo", "test", "--locked", "-p", "ants", "--test", "cli_api",
             "cli_only_clean_home_drives_real_operations", "--", "--ignored", "--nocapture"],
            env={**os.environ, "ANTS_E2E_CLI": str(cli), "ANTS_E2E_NODE": str(Path(node).resolve()),
                  "ANTS_E2E_SERVICE": os.environ.get("ANTS_E2E_SERVICE", ""),
                  "ANTS_E2E_HOME": env["HOME"]})


@contextlib.contextmanager
def service(binary, home):
    address = port()
    state = home / "state"
    config = home / "server.toml"
    config.write_text(f'[server]\nlisten = "127.0.0.1:{address}"\ncolony = "{ACCOUNT}"\n'
                      f'state_dir = "{state.as_posix()}"\n')
    log = home / "service.log"
    with log.open("w") as output:
        process = subprocess.Popen([str(binary), "serve", "--config", str(config)], stdout=output, stderr=output)
        url = f"http://127.0.0.1:{address}"
        try:
            yield process, url, ready(process, url)
        except Exception:
            print(log.read_text(), file=sys.stderr)
            raise
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def client_only(cli, home):
    dest = home / "bin"
    dest.mkdir(parents=True)
    binary = dest / ("ants.exe" if os.name == "nt" else "ants")
    shutil.copy2(cli, binary)
    return binary, cli_env(home, binary)


def fixture(args):
    with tempfile.TemporaryDirectory(prefix="ants-service-") as tmp:
        root = Path(tmp)
        home = root / "client"
        home.mkdir()
        cli, env = client_only(Path(args.cli).resolve(), home)
        if shutil.which("nats-server", path=env["PATH"]):
            raise RuntimeError("the CLI-only home unexpectedly has nats-server")
        def run(url, version):
            if args.probe:
                data = service_probe(cli, url, env)
                if data["protocol"] != version["protocol"] or data["colony"] != version["colony"]:
                    raise RuntimeError("version did not reach the service")
                print(f"CLI-only HTTP probe passed: protocol={version['protocol']}")
            else:
                cli_scenario(cli, url, env)
        if args.url:
            os.environ["ANTS_E2E_EXTERNAL"] = "1"
            status, _, version = http_request(args.url)
            if status != 200:
                raise RuntimeError(f"external service version: {status}")
            run(args.url, version)
        else:
            with service(Path(args.service).resolve(), root) as (_, url, version):
                os.environ["ANTS_E2E_SERVICE"] = str(Path(args.service).resolve())
                if os.environ.get("ANTS_E2E_NODE"):
                    os.environ["ANTS_E2E_NODE"] = str(Path(os.environ["ANTS_E2E_NODE"]).resolve())
                run(url, version)


def versions(args):
    with tempfile.TemporaryDirectory(prefix="ants-version-") as tmp:
        with service(Path(args.service).resolve(), Path(tmp)) as (_, url, version):
            current = version["protocol"]
            minimum = version["min_protocol"]
            if current != released_protocol():
                raise RuntimeError(f"service protocol {current} does not match checked-in OpenAPI {released_protocol()}")
            if minimum != current - 1 and minimum != current:
                raise RuntimeError(f"invalid service protocol window: {minimum}..{current}")
            binaries = []
            if current != 1:
                if not pins():
                    raise RuntimeError("protocol N-1 must be pinned after the first API release")
                target = "aarch64-apple-darwin" if sys.platform == "darwin" else "x86_64-unknown-linux-gnu"
                previous_cli = previous(PIN, target, Path(tmp), download)
                if previous_cli is None:
                    raise RuntimeError(f"protocol N-1 is not pinned for {target}")
                probe_client(previous_cli, current - 1)
                binaries.append(("N-1", previous_cli))
            else:
                if pins():
                    raise RuntimeError("protocol 1 has no released predecessor")
                print("N-1: none (first API protocol)")
            binaries.extend((("N", args.cli), ("N+1", args.next_cli)))
            for name, binary in binaries:
                if binary is None:
                    continue
                if name != "N-1":
                    probe_client(binary, current if name == "N" else current + 1)
                data = json.loads(command([binary, "--server", url, "version"]).stdout)
                if data["protocol"] != current or data["min_protocol"] != minimum:
                    raise RuntimeError(f"{name} did not read actual service support")
                doctor = subprocess.run([str(binary), "--server", url, "doctor", "--json"],
                                        text=True, capture_output=True)
                if name == "N+1":
                    if doctor.returncode == 0 or "ants-server update" not in doctor.stdout + doctor.stderr:
                        raise RuntimeError(f"N+1 doctor did not name the service upgrade: {doctor.stdout} {doctor.stderr}")
                elif doctor.returncode == 0 or '"check":"service","status":"ok"' not in doctor.stdout:
                    raise RuntimeError(f"{name} doctor did not reach the service: {doctor.stdout} {doctor.stderr}")
                print(f"{name}: advertised={data['min_protocol']}..{data['protocol']}")
            for protocol in (current - 1, current, current + 1):
                if protocol < 1:
                    continue
                status, headers, body = http_request(url, f"/v1/colonies/{ACCOUNT}/session", protocol)
                if minimum <= protocol <= current:
                    if status != 401 or body["code"] != "unauthenticated":
                        raise RuntimeError(f"supported {protocol} did not reach authentication: {status} {body}")
                else:
                    if status != 426 or body["code"] != "version_mismatch" or not body.get("fix"):
                        raise RuntimeError(f"unsupported {protocol}: {status} {body}")
                    if protocol < minimum and "ants update" not in body["fix"]:
                        raise RuntimeError(f"wrong client fix: {body['fix']}")
                    if protocol > current and "ants-server update" not in body["fix"]:
                        raise RuntimeError(f"wrong service fix: {body['fix']}")
                if headers.get("Ants-Protocol") != str(current):
                    raise RuntimeError(f"wrong advertised response protocol: {headers}")
                print(f"pair={protocol}/{current} status={status} fix={body.get('fix', '-')}")
            if current == 1:
                status, _, body = http_request(url, f"/v1/colonies/{ACCOUNT}/session", 0)
                if status != 426 or body["code"] != "version_mismatch":
                    raise RuntimeError("protocol 0 was not refused")


def previous_command(args):
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    target = "aarch64-apple-darwin" if sys.platform == "darwin" else "x86_64-unknown-linux-gnu"
    binary = previous(PIN, target, out, download, role=args.role)
    if binary:
        print(binary)
    else:
        print("no previous release (first API protocol)")


class ServiceTests(unittest.TestCase):
    def test_workflows_gate_releases_and_record_windows(self):
        ci = (ROOT / ".github/workflows/ci.yml").read_text()
        release = (ROOT / ".github/workflows/release.yml").read_text()
        e2e = (ROOT / ".github/workflows/e2e.yml").read_text()
        anthub = (ROOT / ".anthub/ci.toml").read_text()
        for name in ("ci", "release", "e2e"):
            data = {"ci": ci, "release": release, "e2e": e2e}[name]
            self.assertNotIn("\t", data)
        self.assertIn("timeout-minutes: 10", ci)
        self.assertIn("cargo test -p ants --bin ants", ci)
        self.assertIn("cargo test -p ants-proto --test api", ci)
        self.assertIn("api/vectors/", ci)
        self.assertIn("windows-transcripts", ci)
        self.assertIn("windows-transcripts.txt", ci)
        self.assertIn("windows_replays_recorded_reconnect_resync_and_revocation_transcripts", ci)
        self.assertIn("timeout-minutes: 45", e2e)
        self.assertIn("schedule:", e2e)
        self.assertIn("workflow_dispatch:", e2e)
        self.assertIn("workflow_call:", e2e)
        self.assertIn("ubuntu-26.04", e2e)
        self.assertIn("macos-26", e2e)
        self.assertIn("windows-latest", e2e)
        self.assertIn("needs: [version, checks, build, e2e]", release)
        self.assertIn("needs.e2e.result == 'success'", release)
        self.assertIn("uses: ./.github/workflows/e2e.yml", release)
        self.assertIn("test-protocol-next", e2e)
        self.assertIn("GH_TOKEN: ${{ github.token }}", e2e.split("  versions:\n", 1)[1].split("  recovery:\n", 1)[0])
        self.assertIn("steps.protocol.outputs.next", e2e)
        self.assertNotIn('ANTS_PROTOCOL: "2"', e2e)
        self.assertIn("scripts/e2e-service.sh", e2e)
        self.assertIn("cargo test --locked -p ants --test cli_api", e2e)
        self.assertIn("cargo test --locked -p ants-server --test e2e_recovery", e2e)
        self.assertIn("signing::registrar::http::tests::", e2e)
        self.assertIn("acknowledged_revocations_survive_restart_and_do_not_cross_colonies", e2e)
        self.assertIn("scripts/e2e-service.sh previous", e2e)
        self.assertIn("scripts/test-e2e-service.sh", anthub)

    def test_pin_is_empty_for_protocol_one_and_refuses_bad_records(self):
        if released_protocol() == 1:
            self.assertEqual(pins(), [])
        else:
            self.assertTrue(pins())
        self.assertEqual(len(ACCOUNT), 56)
        self.assertTrue(ACCOUNT.startswith("A"))
        vectors = json.loads((ROOT / "api/vectors/events.json").read_text())
        self.assertEqual(ACCOUNT, vectors["home_account"])
        with tempfile.TemporaryDirectory() as tmp:
            pin = Path(tmp) / "pin"
            pin.write_text("no  data\n")
            with self.assertRaisesRegex(ValueError, "invalid previous-release pin"):
                pins(pin)
            pin.write_text("a" * 64 + " v0.17.0 x86_64-unknown-linux-gnu ants.tar.gz\n")
            self.assertEqual(len(pins(pin)), 1)

    def test_previous_download_is_verified_before_unpacking(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pin = root / "pin"
            target = "x86_64-unknown-linux-gnu"
            pin.write_text("0" * 64 + f" v0.17.0 {target} ants.tar.gz\n")
            archive = root / "ants.tar.gz"
            archive.write_bytes(b"wrong")
            calls = []
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                previous(pin, target, root, lambda *args: calls.append(args))
            self.assertEqual(calls, [])
            archive.unlink()
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                previous(pin, target, root, lambda tag, asset, dest: dest.write_bytes(b"wrong"))
            pin.write_text("# no previous release\n")
            self.assertIsNone(previous(pin, target, root, lambda *args: self.fail("unexpected download")))

    def test_cli_home_has_only_the_cli_and_never_bus_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            source.write_text("cli")
            home = root / "home"
            home.mkdir()
            cli, env = client_only(source, home)
            self.assertEqual(cli.read_text(), "cli")
            self.assertEqual(list(cli.parent.iterdir()), [cli])
            self.assertEqual(env["HOME"], str(home))
            self.assertNotIn("ANTS_CREDS", env)
            self.assertNotIn("ANTS_NATS_URL", env)
            self.assertIsNone(shutil.which("nats-server", path=env["PATH"]))

    def test_missing_cli_surfaces_fail_instead_of_passing(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            cli = home / "ants"
            cli.write_text("#!/bin/sh\nprintf 'Usage: ants <COMMAND>\\n  version\\n'\n")
            cli.chmod(0o755)
            with self.assertRaisesRegex(RuntimeError, "CLI-only service surfaces are not implemented: login"):
                cli_scenario(cli, "http://localhost", cli_env(home, cli))

    def test_ready_handles_a_refused_connection(self):
        process = mock.Mock()
        process.poll.return_value = None
        address = port()
        with mock.patch("time.monotonic", side_effect=[0, 0, 16]), mock.patch("time.sleep"):
            with self.assertRaisesRegex(RuntimeError, "ants-server was not ready"):
                ready(process, f"http://127.0.0.1:{address}")

    def test_probe_client_uses_the_actual_stub_cli(self):
        with tempfile.TemporaryDirectory() as tmp:
            cli = Path(tmp) / "ants"
            cli.write_text("#!/usr/bin/env python3\n"
                           "import sys, urllib.request\n"
                           "if sys.argv[1:] == ['--server', sys.argv[2], 'version']:\n"
                           "    request = urllib.request.Request(sys.argv[2] + '/v1/version', headers={'Ants-Protocol': '1'})\n"
                           "    urllib.request.urlopen(request).read()\n")
            cli.chmod(0o755)
            probe_client(cli, 1)

    def test_workflow_pipelines_fail_with_their_commands(self):
        data = (ROOT / ".github/workflows/e2e.yml").read_text()
        for name, marker in (("fixture", "service-fixture.log"), ("recovery", "recovery.log")):
            job = re.split(r"\n  [a-z]+:\n", data.split(f"\n  {name}:\n", 1)[1], maxsplit=1)[0]
            self.assertIn(marker, job)
            step = next(step for step in job.split("      - ")[1:] if marker in step)
            self.assertRegex(step, r"(?m)^\s*shell: bash$")
            pipeline = next(line for line in step.splitlines() if "|" in line and marker in line)
            suffix = pipeline.split("|", 1)[1].replace(marker, "/dev/null")
            for flags, expected in ((["-e"], 0), (["-e", "-o", "pipefail"], 42)):
                result = subprocess.run(["bash", *flags, "-c", f"exit 42 | {suffix}"], capture_output=True)
                self.assertEqual(result.returncode, expected)

    def test_cli_scenario_requires_real_operations(self):
        with tempfile.TemporaryDirectory() as tmp:
            cli = Path(tmp) / "ants"
            cli.write_text("#!/bin/sh\nprintf 'Usage: ants <COMMAND>\\n  login\\n  ask\\n  reply\\n  inbox\\n  thread\\n  task\\n  board\\n  milestone\\n  trail\\n'\n")
            cli.chmod(0o755)
            def run(args, **kwargs):
                if args[0] == "cargo":
                    self.assertIn("cli_only_clean_home_drives_real_operations", args)
                    raise RuntimeError("login")
                if args[-1] == "version":
                    return subprocess.CompletedProcess(args, 0, '{"server":"ants-server"}', "")
                if args[-1] == "--json":
                    return subprocess.CompletedProcess(args, 0, '{"check":"service","status":"ok"}', "")
                return subprocess.CompletedProcess(args, 0, "Usage: ants <COMMAND>\n  login\n  ask\n  reply\n  inbox\n  thread\n  task\n  board\n  milestone\n  trail\n", "")
            with mock.patch("subprocess.run", side_effect=run), mock.patch.dict(os.environ, {"ANTS_E2E_NODE": str(cli)}):
                with self.assertRaisesRegex(RuntimeError, "login"):
                    cli_scenario(cli, "http://localhost", cli_env(Path(tmp), cli))

    def test_versions_checks_n_and_next_doctor_commands(self):
        args = argparse.Namespace(service="server", cli="current", next_cli="next")
        version = {"protocol": 1, "min_protocol": 1}
        service_fixture = mock.MagicMock()
        service_fixture.__enter__.return_value = (None, "http://service", version)
        def run(args, **kwargs):
            if args[0] == "next":
                return subprocess.CompletedProcess(args, 1, '{"check":"version","status":"fail","fix":["run ants-server update"]}', "")
            return subprocess.CompletedProcess(args, 1, '{"check":"service","status":"ok"}', "")
        def raw(url, path, protocol):
            return (401 if protocol == 1 else 426, {"Ants-Protocol": "1"},
                    {"code": "unauthenticated" if protocol == 1 else "version_mismatch",
                     "fix": "run ants-server update"})
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.dict(globals(), {"service": mock.Mock(return_value=service_fixture),
                                                           "released_protocol": mock.Mock(return_value=1),
                                                           "pins": mock.Mock(return_value=[]),
                                                           "probe_client": mock.Mock(),
                                                           "http_request": raw}))
            stack.enter_context(mock.patch("subprocess.run", side_effect=run))
            stack.enter_context(mock.patch.dict(globals(), {"command": mock.Mock(return_value=subprocess.CompletedProcess([], 0, json.dumps(version), ""))}))
            versions(args)
            def run_next(args, **kwargs):
                if args[0] == "current":
                    return run(args, **kwargs)
                return subprocess.CompletedProcess(args, 0, "{}", "")
            stack.enter_context(mock.patch("subprocess.run", side_effect=run_next))
            with self.assertRaisesRegex(RuntimeError, "N\\+1 doctor did not name the service upgrade"):
                versions(args)

    def test_versions_accepts_pinned_predecessor_against_the_real_service(self):
        args = argparse.Namespace(service="server", cli="current", next_cli="next")
        version = {"protocol": 2, "min_protocol": 1}
        service_fixture = mock.MagicMock()
        service_fixture.__enter__.return_value = (None, "http://service", version)
        def run(args, **kwargs):
            if args[0] == "next" and args[-1] == "--json":
                return subprocess.CompletedProcess(args, 1, '{"fix":["run ants-server update"]}', "")
            if args[-1] == "--json":
                return subprocess.CompletedProcess(args, 1, '{"check":"service","status":"ok"}', "")
            return subprocess.CompletedProcess(args, 0, json.dumps(version), "")
        def raw(url, path, protocol):
            if protocol == 0 or protocol > 2:
                return 426, {"Ants-Protocol": "2"}, {"code": "version_mismatch", "fix": "run ants-server update"}
            return 401, {"Ants-Protocol": "2"}, {"code": "unauthenticated"}
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.dict(globals(), {"service": mock.Mock(return_value=service_fixture),
                                                           "released_protocol": mock.Mock(return_value=2),
                                                           "pins": mock.Mock(return_value=[("pin",)]),
                                                           "previous": mock.Mock(return_value="old"),
                                                           "probe_client": mock.Mock(),
                                                           "http_request": raw}))
            doctor_mock = stack.enter_context(mock.patch("subprocess.run", side_effect=run))
            command_mock = mock.Mock(side_effect=lambda args: run(args))
            stack.enter_context(mock.patch.dict(globals(), {"command": command_mock}))
            versions(args)
            self.assertTrue(any(call.args[0][0] == "old" and call.args[0][1:3] == ["--server", "http://service"]
                                and call.args[0][3:] == ["version"] for call in command_mock.call_args_list))
            self.assertTrue(any(call.args[0][0] == "old" and call.args[0][3:] == ["doctor", "--json"]
                                for call in doctor_mock.call_args_list))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--self-test", action="store_true")
    commands = parser.add_subparsers(dest="mode")
    commands.add_parser("protocol")
    fixture_parser = commands.add_parser("fixture")
    fixture_parser.add_argument("--service")
    fixture_parser.add_argument("--cli", required=True)
    fixture_parser.add_argument("--url")
    fixture_parser.add_argument("--probe", action="store_true")
    version_parser = commands.add_parser("versions")
    version_parser.add_argument("--service", required=True)
    version_parser.add_argument("--cli", required=True)
    version_parser.add_argument("--next-cli")
    previous_parser = commands.add_parser("previous")
    previous_parser.add_argument("--out", required=True)
    previous_parser.add_argument("--role", choices=("ants", "ants-node", "ants-server"), default="ants-server")
    args = parser.parse_args()
    if args.self_test:
        unittest.main(argv=[sys.argv[0]])
    elif args.mode == "protocol":
        print(released_protocol() + 1)
    elif args.mode == "fixture":
        if not (args.service or args.url):
            parser.error("fixture needs --service or --url")
        fixture(args)
    elif args.mode == "versions":
        versions(args)
    elif args.mode == "previous":
        previous_command(args)
    else:
        parser.error("select fixture or versions")


if __name__ == "__main__":
    main()
