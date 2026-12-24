import importlib.util
import json
import os
import shutil
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import pytest

_PROFILE_SETUP_PATH = Path(__file__).resolve().parents[1] / "scripts" / "configure_profiles.py"
_PROFILE_SETUP_SPEC = importlib.util.spec_from_file_location(
    "configure_profiles", _PROFILE_SETUP_PATH
)
assert _PROFILE_SETUP_SPEC is not None and _PROFILE_SETUP_SPEC.loader is not None
_profile_setup = importlib.util.module_from_spec(_PROFILE_SETUP_SPEC)
_PROFILE_SETUP_SPEC.loader.exec_module(_profile_setup)

END_MARKER = _profile_setup.END_MARKER
START_MARKER = _profile_setup.START_MARKER
ProfileSetupError = _profile_setup.ProfileSetupError
ensure_cao_mcp_server = _profile_setup.ensure_cao_mcp_server
replace_managed_section = _profile_setup.replace_managed_section
configure_profiles = _profile_setup.configure_profiles


def test_managed_section_is_replaced_idempotently():
    content = f"---\nname: developer\n---\n\n{START_MARKER}\nold\n{END_MARKER}\n"

    updated = replace_managed_section(content, "new instructions")
    repeated = replace_managed_section(updated, "new instructions")

    assert updated == repeated
    assert updated.count(START_MARKER) == 1
    assert "old" not in updated
    assert "new instructions" in updated


def test_managed_section_rejects_unbalanced_markers():
    with pytest.raises(ProfileSetupError, match="malformed"):
        replace_managed_section(f"{START_MARKER}\npartial", "instructions")


def test_adds_mcp_server_without_removing_other_servers():
    source = (
        "---\n"
        "name: developer\n"
        "mcpServers:\n"
        "  filesystem:\n"
        "    type: stdio\n"
        "    command: fs-server\n"
        "provider: codex\n"
        "---\n"
        "# Developer\n"
    )

    updated = ensure_cao_mcp_server(source, {"mcpServers": {"filesystem": {}}})

    assert "  filesystem:\n    type: stdio\n    command: fs-server" in updated
    assert (
        "  cao-mcp-server:\n"
        "    type: stdio\n"
        "    command: cao-mcp-server\n"
        "    args: []\n"
        "provider: codex"
    ) in updated


def test_existing_cao_server_configuration_is_preserved():
    source = (
        "---\n"
        "name: code_supervisor\n"
        "mcpServers:\n"
        "  cao-mcp-server:\n"
        "    type: stdio\n"
        "    command: custom-cao-mcp-server\n"
        "    args: [--existing]\n"
        "---\n"
    )

    assert ensure_cao_mcp_server(
        source, {"mcpServers": {"cao-mcp-server": {"command": "custom"}}}
    ) == source


def test_inline_mcp_configuration_is_not_rewritten_unsafely():
    source = "---\nname: developer\nmcpServers: {}\nprovider: codex\n---\n"

    with pytest.raises(ProfileSetupError, match="inline"):
        ensure_cao_mcp_server(source, {})


def test_configure_profiles_preserves_content_and_is_idempotent(monkeypatch, tmp_path):
    profiles = {
        name: (
            f"---\nname: {name}\nrole: developer\nprovider: codex\n---\n"
            f"# Existing {name} profile\n"
        )
        for name in ("code_supervisor", "developer")
    }

    class Handler(BaseHTTPRequestHandler):
        def _respond(self, value, status=200):
            body = json.dumps(value).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = urlsplit(self.path).path
            parts = path.strip("/").split("/")
            name = parts[2] if len(parts) > 2 else ""
            if len(parts) == 4 and parts[-1] == "source" and name in profiles:
                self._respond({"content": profiles[name]})
            elif len(parts) == 3 and parts[:2] == ["agents", "profiles"] and name in profiles:
                servers = (
                    {"cao-mcp-server": {"type": "stdio"}}
                    if "  cao-mcp-server:" in profiles[name]
                    else {}
                )
                self._respond({"name": name, "mcpServers": servers})
            else:
                self._respond({"detail": "not found"}, status=404)

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self._respond({"valid": START_MARKER in payload["content"]})

        def do_PUT(self):
            name = urlsplit(self.path).path.rsplit("/", 1)[-1]
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            profiles[name] = payload["content"]
            self._respond({"name": name, "warnings": []})

        def log_message(self, *_args):
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    try:
        base_url = f"http://127.0.0.1:{server.server_port}"

        changed = configure_profiles(base_url)
        unchanged = configure_profiles(base_url)

        assert set(changed) == {"code_supervisor", "developer"}
        assert unchanged == []
        for name, content in profiles.items():
            assert f"# Existing {name} profile" in content
            assert START_MARKER in content and END_MARKER in content
            assert "  cao-mcp-server:" in content
        backups = list((tmp_path / "cao-octopus" / "profile-backups").glob("*.md"))
        assert len(backups) == 2
    finally:
        server.shutdown()
        thread.join(timeout=2)
        server.server_close()


@pytest.mark.skipif(shutil.which("bash") is None, reason="installer requires Bash")
def test_installer_runs_from_stdin_without_unbound_bash_source(tmp_path, monkeypatch):
    repository_root = Path(__file__).resolve().parents[1]
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "uv").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    (bin_dir / "curl").write_text(
        "#!/bin/sh\n"
        "output=\n"
        "previous=\n"
        "for argument do\n"
        '  if [ "$previous" = "-o" ]; then output=$argument; previous=; continue; fi\n'
        '  if [ "$argument" = "-o" ]; then previous=-o; fi\n'
        "done\n"
        'if [ -n "$output" ]; then printf \'%s\\n\' '
        '\'print("mock profile configurator ran")\' > "$output"; fi\n'
        "exit 0\n",
        encoding="utf-8",
    )
    for executable in (bin_dir / "uv", bin_dir / "curl"):
        executable.chmod(0o755)

    monkeypatch.setenv(
        "PATH",
        os.pathsep.join((str(bin_dir), os.environ.get("PATH", ""))),
    )
    monkeypatch.setenv("NO_COLOR", "1")
    result = subprocess.run(
        ["bash", "-s"],
        input=(repository_root / "install.sh").read_text(encoding="utf-8"),
        text=True,
        capture_output=True,
        cwd=repository_root,
        check=False,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert "mock profile configurator ran" in result.stdout
    assert "Installation complete" in result.stdout
    assert "unbound variable" not in result.stderr
