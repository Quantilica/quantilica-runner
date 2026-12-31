"""Lock da geração: geração por índice, lock recebido, validação e instalação."""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import urllib.request
import zipfile
from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest
from support.index_world import (
    World,
    build_wheel,
    default_world,
    installed_managed_pythons,
    normalize,
)

from quantilica.runner.generations import lockfile
from quantilica.runner.generations.lockfile import (
    MAX_LOCK_BYTES,
    LockError,
    LockNotExact,
    LockTooLarge,
    PythonMissing,
    SdistOnly,
    Uv,
    UvFailed,
    UvResult,
    UvTooOld,
    fetch_lock,
    generate_lock,
    index_origin,
    is_current_lock,
    lock_requirements,
    resolve_python,
    sanitize_url,
    validate_lock,
)


def _probe_pythons() -> list[str]:
    with tempfile.TemporaryDirectory(prefix="quantilica-sonda-") as tmp:
        found = installed_managed_pythons(World(Path(tmp)))
    # O mundo de teste exige Python >= 3.12 (requires-python dos pacotes de mentira):
    # uma versão mais velha instalada no host não serve para o lock.
    return [p for p in found if tuple(int(n) for n in p.split(".")) >= (3, 12)]


PYTHONS = _probe_pythons()
needs_managed = pytest.mark.skipif(
    not PYTHONS, reason="nenhum Python gerenciado do uv instalado (uv python list)"
)

LOCK_OK = """\
lock-version = "1.0"
requires-python = "==3.13.18"

[[packages]]
name = "alfa"
version = "1.0.0"
wheels = [{ url = "file:///x/alfa.whl", hashes = { sha256 = "aa" } }]

[[packages]]
name = "beta"
version = "2.0.0"
sdist = { url = "file:///x/beta.tar.gz", hashes = { sha256 = "bb" } }
wheels = [{ url = "file:///x/beta.whl", hashes = { sha256 = "cc" } }]
"""


class FakeRunner:
    """Troca de :func:`lockfile.run_uv`: grava as chamadas e responde por script."""

    def __init__(
        self,
        replies: Mapping[str, UvResult] | None = None,
        default: UvResult | None = None,
    ) -> None:
        self.calls: list[tuple[list[str], dict[str, str], Path | None]] = []
        self.replies = dict(replies or {})
        self.default = default or UvResult(0, "", "")

    def __call__(
        self,
        argv: Sequence[str],
        env: Mapping[str, str],
        cwd: Path | None,
        timeout: float | None,
    ) -> UvResult:
        self.calls.append((list(argv), dict(env), cwd))
        for key, reply in self.replies.items():
            if key in " ".join(argv):
                return reply
        return self.default


def fake_uv(runner: FakeRunner) -> Uv:
    return Uv(env={"HOME": "/nada"}, runner=runner)


def python_list(*versions: str) -> UvResult:
    return UvResult(0, json.dumps([{"version": v} for v in versions]))


# --- validação --------------------------------------------------------------------


def test_validate_lock_reads_python_packages_and_sha() -> None:
    info = validate_lock(LOCK_OK)
    assert info.python == "3.13.18"
    assert info.package_versions == {"alfa": "1.0.0", "beta": "2.0.0"}
    assert info.sha256 == lockfile.lock_sha256(LOCK_OK.encode())
    assert validate_lock(LOCK_OK.encode()).sha256 == info.sha256


def test_validate_lock_lists_only_what_this_platform_installs() -> None:
    here = sys.platform
    text = LOCK_OK + (
        f"""
[[packages]]
name = "so-aqui"
version = "3.0.0"
marker = "sys_platform == '{here}'"
wheels = [{{ url = "file:///x/a.whl", hashes = {{ sha256 = "dd" }} }}]

[[packages]]
name = "so-fora"
version = "4.0.0"
marker = "sys_platform != '{here}'"
wheels = [{{ url = "file:///x/b.whl", hashes = {{ sha256 = "ee" }} }}]

[[packages]]
name = "python-velho"
version = "5.0.0"
marker = "python_full_version < '3.12'"
wheels = [{{ url = "file:///x/c.whl", hashes = {{ sha256 = "ff" }} }}]

[[packages]]
name = "marcador-torto"
version = "6.0.0"
marker = "isto nao e um marcador"
wheels = [{{ url = "file:///x/d.whl", hashes = {{ sha256 = "11" }} }}]
"""
    )
    info = validate_lock(text)
    assert info.package_versions == {
        "alfa": "1.0.0",
        "beta": "2.0.0",
        "so-aqui": "3.0.0",
        "marcador-torto": "6.0.0",
    }
    # o lock em si segue inteiro: o `lock` conta tudo, e o sha não muda
    assert len(info.packages) == 6
    assert info.sha256 == lockfile.lock_sha256(text)


@pytest.mark.parametrize(
    "requires",
    ['">=3.12"', '"==3.13.*"', '"==3.13"', '"~=3.13.18"', '"==3.13.18 "'],
)
def test_validate_lock_refuses_range_python(requires: str) -> None:
    text = LOCK_OK.replace('"==3.13.18"', requires)
    with pytest.raises(LockNotExact, match="sem Python exato") as info:
        validate_lock(text)
    assert info.value.exit_code == 1


def test_validate_lock_refuses_missing_requires_python() -> None:
    with pytest.raises(LockNotExact, match="ausente"):
        validate_lock('lock-version = "1.0"\n')


def test_validate_lock_refuses_sdist_without_wheels_naming_package() -> None:
    text = LOCK_OK + (
        '\n[[packages]]\nname = "gama"\nversion = "3"\n'
        'sdist = { url = "file:///x/g.tar.gz", hashes = { sha256 = "dd" } }\n'
    )
    with pytest.raises(SdistOnly, match="gama") as info:
        validate_lock(text)
    assert info.value.names == ("gama",)
    assert info.value.exit_code == 1


def test_validate_lock_lists_every_sdist_only_package() -> None:
    extra = "".join(
        f'\n[[packages]]\nname = "{n}"\nversion = "1"\n'
        'sdist = { url = "file:///x", hashes = { sha256 = "dd" } }\n'
        for n in ("um", "dois")
    )
    with pytest.raises(SdistOnly) as info:
        validate_lock(LOCK_OK + extra)
    assert info.value.names == ("um", "dois")


def test_validate_lock_refuses_unreadable_and_oversized() -> None:
    with pytest.raises(LockError, match="ilegível"):
        validate_lock("isto = não é toml [")
    with pytest.raises(LockError, match="ilegível"):
        validate_lock(b"\xff\xfe\x00")
    with pytest.raises(LockTooLarge):
        validate_lock(b"#" * (MAX_LOCK_BYTES + 1))


def test_is_current_lock_equal_sha_and_force() -> None:
    info = validate_lock(LOCK_OK)
    current = {"lock_sha256": info.sha256}
    assert is_current_lock(info, current) is True
    assert is_current_lock(info, current, force=True) is False
    assert is_current_lock(info, {"lock_sha256": "0" * 64}) is False
    assert is_current_lock(info, None) is False


# --- lock recebido ----------------------------------------------------------------


def test_fetch_lock_copies_local_file(tmp_path: Path) -> None:
    source = tmp_path / "meu-lock.toml"
    source.write_text(LOCK_OK)
    dest = tmp_path / "geracao" / "pylock.toml"
    origin = fetch_lock(str(source), dest)
    assert (origin.kind, origin.detail) == ("arquivo", "meu-lock.toml")
    assert dest.read_text() == LOCK_OK


def test_fetch_lock_reads_file_url(tmp_path: Path) -> None:
    source = tmp_path / "pasta com espaço" / "l.toml"
    source.parent.mkdir()
    source.write_text(LOCK_OK)
    origin = fetch_lock(source.as_uri(), tmp_path / "pylock.toml")
    assert origin.kind == "url"
    assert origin.detail == source.as_uri().replace("%20", "%20")
    assert (tmp_path / "pylock.toml").read_text() == LOCK_OK


def test_fetch_lock_limit_is_five_mib(tmp_path: Path) -> None:
    exact = tmp_path / "exato.toml"
    exact.write_bytes(b"#" * MAX_LOCK_BYTES)
    fetch_lock(str(exact), tmp_path / "ok" / "pylock.toml")
    big = tmp_path / "grande.toml"
    big.write_bytes(b"#" * (MAX_LOCK_BYTES + 1))
    dest = tmp_path / "no" / "pylock.toml"
    with pytest.raises(LockTooLarge):
        fetch_lock(str(big), dest)
    with pytest.raises(LockTooLarge):
        fetch_lock(big.as_uri(), dest)
    assert not dest.exists()


def test_fetch_lock_https_through_opener_limits_and_hides_credentials(
    tmp_path: Path,
) -> None:
    asked: list[str] = []

    def opener(url: str) -> io.BytesIO:
        asked.append(url)
        return io.BytesIO(LOCK_OK.encode())

    origin = fetch_lock(
        "https://usuario:segredo@exemplo.test:8443/locks/a.toml?token=x#f",
        tmp_path / "pylock.toml",
        opener=opener,
    )
    assert origin.kind == "url"
    assert origin.detail == "https://exemplo.test:8443/locks/a.toml"
    assert "segredo" not in origin.detail and "token" not in origin.detail
    assert len(asked) == 1
    with pytest.raises(LockTooLarge):
        fetch_lock(
            "https://exemplo.test/x",
            tmp_path / "grande.toml",
            opener=lambda url: io.BytesIO(b"#" * (MAX_LOCK_BYTES + 1)),
        )


@pytest.mark.parametrize(
    "spec", ["http://exemplo.test/l.toml", "ftp://exemplo.test/l", "gopher://x/y"]
)
def test_fetch_lock_refuses_other_schemes(tmp_path: Path, spec: str) -> None:
    with pytest.raises(LockError, match="não aceito"):
        fetch_lock(spec, tmp_path / "pylock.toml", opener=lambda url: io.BytesIO(b""))


def test_fetch_lock_missing_file_is_a_lock_error(tmp_path: Path) -> None:
    with pytest.raises(LockError, match="não consegui ler"):
        fetch_lock(str(tmp_path / "nao-existe.toml"), tmp_path / "pylock.toml")


def test_fetch_lock_never_executes_content(tmp_path: Path) -> None:
    marker = tmp_path / "executado"
    source = tmp_path / "l.toml"
    source.write_text(f"import os; os.mknod({str(marker)!r})\n" + LOCK_OK)
    fetch_lock(str(source), tmp_path / "pylock.toml")
    assert not marker.exists()


def test_redirect_to_another_scheme_is_refused() -> None:
    handler = lockfile._SameSchemeRedirect()
    request = urllib.request.Request("https://exemplo.test/a")
    with pytest.raises(LockError, match="outro esquema"):
        handler.redirect_request(
            request, io.BytesIO(), 302, "Found", {}, "http://exemplo.test/b"
        )
    with pytest.raises(LockError, match="outro esquema"):
        handler.redirect_request(
            request, io.BytesIO(), 302, "Found", {}, "file:///etc/passwd"
        )
    follow = handler.redirect_request(
        request, io.BytesIO(), 302, "Found", {}, "https://exemplo.test/b"
    )
    assert follow is not None and follow.full_url == "https://exemplo.test/b"


def test_sanitize_url_and_index_origin() -> None:
    assert (
        sanitize_url("https://u:p@host.test/simple/?a=1") == "https://host.test/simple/"
    )
    assert index_origin("https://u:p@host.test/simple/").detail == (
        "https://host.test/simple/"
    )
    assert index_origin("https://host.test/simple/").kind == "indice"


# --- uv isolado numa função -------------------------------------------------------


def test_uv_version_parse_and_minimum() -> None:
    assert lockfile.parse_uv_version("uv 0.13.14 (abc 2026-01-01)\n") == (0, 13, 14)
    with pytest.raises(LockError):
        lockfile.parse_uv_version("sem versão")
    new = FakeRunner(default=UvResult(0, "uv 0.9.0 (x)\n"))
    assert lockfile.require_uv(fake_uv(new)) == "0.9.0"
    old = FakeRunner(default=UvResult(0, "uv 0.8.22 (x)\n"))
    with pytest.raises(UvTooOld, match="0.9.0") as info:
        lockfile.require_uv(fake_uv(old))
    assert info.value.exit_code == 1


def test_uv_success_depends_only_on_exit_code() -> None:
    noisy = FakeRunner(default=UvResult(0, "ok", "error: warning: experimental"))
    assert fake_uv(noisy).run(["pip", "check"]).stdout == "ok"
    failing = FakeRunner(default=UvResult(2, "", "tudo certo"))
    with pytest.raises(UvFailed, match="código 2") as info:
        fake_uv(failing).run(["pip", "check"])
    assert info.value.returncode == 2


def test_uv_environment_keeps_downloads_and_drops_conflicting_preference() -> None:
    env = lockfile.uv_environment(
        {"UV_PYTHON_PREFERENCE": "system", "UV_PYTHON_DOWNLOADS": "automatic"}
    )
    assert env["UV_MANAGED_PYTHON"] == "1"
    assert "UV_PYTHON_PREFERENCE" not in env
    assert env["UV_PYTHON_DOWNLOADS"] == "automatic"
    assert "UV_MANAGED_PYTHON" not in lockfile.uv_environment({}, only_managed=False)


def test_generate_lock_calls_uv_with_indexes_in_the_environment(tmp_path: Path) -> None:
    runner = FakeRunner()
    work = tmp_path / "projeto"
    # o ``uv export`` de mentira não escreve nada: o módulo lê o arquivo depois
    (work).mkdir()
    (work / "pylock.toml").write_text(LOCK_OK)
    text = generate_lock(
        fake_uv(runner),
        python="3.13.18",
        requirements=lock_requirements(["rtn-fetcher", "quantilica-cli"]),
        index_base="file:///base/simple/",
        index_quantilica="file:///qt/simple/",
        workdir=work,
    )
    assert text == LOCK_OK
    (lock_call, export_call) = runner.calls
    argv, env, cwd = lock_call
    assert argv[:2] == ["uv", "lock"] and cwd == work
    assert argv[argv.index("--python") + 1] == "3.13.18"
    assert "--managed-python" in argv
    assert "--default-index" not in argv and "--index" not in argv
    assert env["UV_DEFAULT_INDEX"] == "file:///base/simple/"
    assert env["UV_INDEX"] == "file:///qt/simple/"
    assert env["UV_INDEX_STRATEGY"] == "first-index"
    assert env["UV_NO_CONFIG"] == "1"
    assert export_call[0][:2] == ["uv", "export"]
    assert "--frozen" in export_call[0] and "--no-emit-project" in export_call[0]
    project = (work / "pyproject.toml").read_text()
    assert 'requires-python = "==3.13.18"' in project
    assert '"quantilica-runner[lake]"' in project and '"rtn-fetcher"' in project
    assert project.count('"quantilica-cli"') == 1


def test_generate_lock_keeps_index_credentials_out_of_the_command_line(
    tmp_path: Path,
) -> None:
    runner = FakeRunner()
    work = tmp_path / "projeto"
    work.mkdir()
    (work / "pylock.toml").write_text(LOCK_OK)
    generate_lock(
        fake_uv(runner),
        python="3.13.18",
        requirements=["x"],
        index_base="https://usuario:segredo-base@b.example/simple/",
        index_quantilica="https://usuario:segredo-qt@q.example/simple/",
        workdir=work,
    )
    for argv, _env, _ in runner.calls:
        assert not any("segredo" in part for part in argv)
    lock_env = runner.calls[0][1]
    assert "segredo-base" in lock_env["UV_DEFAULT_INDEX"]
    assert "segredo-qt" in lock_env["UV_INDEX"]


def test_generate_lock_refuses_inexact_python(tmp_path: Path) -> None:
    runner = FakeRunner()
    with pytest.raises(LockNotExact):
        generate_lock(
            fake_uv(runner),
            python="3.13",
            requirements=["x"],
            index_base="file:///b/",
            index_quantilica="file:///q/",
            workdir=tmp_path,
        )
    assert runner.calls == []


def test_no_config_only_for_lock_generation() -> None:
    runner = FakeRunner()
    uv = fake_uv(runner)
    lockfile.create_venv(uv, "3.13.18", Path("/g/venv"))
    lockfile.install_lock(uv, Path("/g/venv"), Path("/g/pylock.toml"))
    for _, env, _ in runner.calls:
        assert "UV_NO_CONFIG" not in env


def test_create_and_install_commands() -> None:
    runner = FakeRunner()
    uv = fake_uv(runner)
    lockfile.build_environment(uv, "3.13.18", Path("/g/venv"), Path("/g/pylock.toml"))
    create, install = (call[0] for call in runner.calls)
    assert create == [
        "uv",
        "venv",
        "--managed-python",
        "--python",
        "3.13.18",
        "/g/venv",
    ]
    assert install[:4] == ["uv", "pip", "install", "--no-build"]
    assert install[install.index("--python") + 1] == "/g/venv/bin/python"
    assert install[-2:] == ["-r", "/g/pylock.toml"]


# --- escolha do Python ------------------------------------------------------------


def test_resolve_python_prefers_the_one_in_use() -> None:
    runner = FakeRunner(default=python_list("3.14.10", "3.13.18", "3.13.17"))
    uv = fake_uv(runner)
    assert resolve_python(uv, in_use="3.13.17", requested="3.13") == "3.13.17"
    assert resolve_python(uv, in_use="3.13.17") == "3.13.17"
    # o pedido explícito de outra versão vence a em uso
    assert resolve_python(uv, in_use="3.13.17", requested="3.14") == "3.14.10"
    assert resolve_python(uv, requested="3.13") == "3.13.18"
    assert resolve_python(uv, requested="3.13.17") == "3.13.17"
    assert resolve_python(uv) == "3.14.10"
    # em uso sumiu: cai no pedido
    assert resolve_python(uv, in_use="3.12.1", requested="3.14") == "3.14.10"


def test_resolve_python_does_not_confuse_prefixes() -> None:
    uv = fake_uv(FakeRunner(default=python_list("3.13.18", "3.1.5")))
    assert resolve_python(uv, requested="3.1") == "3.1.5"


def test_resolve_python_missing_gives_install_command() -> None:
    runner = FakeRunner(default=python_list("3.13.18"))
    with pytest.raises(PythonMissing, match="uv python install 3.12.16") as info:
        resolve_python(fake_uv(runner), requested="3.12.16")
    assert info.value.exit_code == 1
    assert all(call[0][1:3] != ["python", "install"] for call in runner.calls)


def test_resolve_python_downloads_only_when_allowed() -> None:
    class Script(FakeRunner):
        installed = False

        def __call__(self, argv, env, cwd, timeout):  # type: ignore[no-untyped-def]
            self.calls.append((list(argv), dict(env), cwd))
            if argv[1:3] == ["python", "install"]:
                self.installed = True
                return UvResult(0)
            return python_list("3.13.18", *(["3.12.16"] if self.installed else []))

    script = Script()
    got = resolve_python(fake_uv(script), requested="3.12", allow_download=True)
    assert got == "3.12.16"
    assert ["uv", "python", "install", "3.12"] in [c[0] for c in script.calls]


def test_managed_pythons_dedupes_and_orders() -> None:
    runner = FakeRunner(
        default=python_list("3.13.18", "3.14.10", "3.13.18", "3.13.4", "sem-versão")
    )
    assert lockfile.managed_pythons(fake_uv(runner)) == ["3.14.10", "3.13.18", "3.13.4"]
    argv = runner.calls[0][0]
    assert "--managed-python" in argv and "--only-installed" in argv


# --- o mundo de testes ------------------------------------------------------------


def test_build_wheel_has_record_hashes_entry_points_and_contracts(
    tmp_path: Path,
) -> None:
    wheel = build_wheel(
        tmp_path,
        "Fk-Demo",
        "2.1.0",
        requires=["fk-base>=1"],
        entry_points={"quantilica.fetchers": {"demo": "fk_demo:app"}},
        contracts={"ds1": '[dataset]\nid = "ds1"\n'},
    )
    assert wheel.name == "fk_demo-2.1.0-py3-none-any.whl"
    with zipfile.ZipFile(wheel) as archive:
        names = set(archive.namelist())
        assert "fk_demo/contratos/ds1.columns.toml" in names
        info = "fk_demo-2.1.0.dist-info/"
        assert {
            info + n for n in ("METADATA", "WHEEL", "RECORD", "entry_points.txt")
        } <= (names)
        metadata = archive.read(info + "METADATA").decode()
        assert "Requires-Dist: fk-base>=1" in metadata
        record = archive.read(info + "RECORD").decode().splitlines()
        hashed = {r.split(",")[0]: r.split(",") for r in record}
        assert hashed[info + "RECORD"][1:] == ["", ""]
        for name in names - {info + "RECORD"}:
            assert hashed[name][1].startswith("sha256=")
            assert int(hashed[name][2]) == len(archive.read(name))
        assert "demo = fk_demo:app" in archive.read(info + "entry_points.txt").decode()


def test_index_pages_are_pep_503_with_sha(tmp_path: Path) -> None:
    world = World(tmp_path)
    world.quantilica.publish("Fk_Um", "1.0.0")
    world.quantilica.publish("fk-um", "1.1.0")
    assert world.quantilica.url.startswith(
        "file:///"
    ) and world.quantilica.url.endswith("/")
    page = tmp_path / "indice-quantilica" / "simple" / normalize("Fk_Um") / "index.html"
    text = page.read_text()
    assert text.count("#sha256=") == 2
    assert "fk_um-1.1.0-py3-none-any.whl" in text
    assert (
        "fk-um"
        in (tmp_path / "indice-quantilica" / "simple" / "index.html").read_text()
    )


def test_host_env_is_per_host_and_isolated(tmp_path: Path) -> None:
    world = World(tmp_path)
    one, two = world.host_env("a"), world.host_env("b")
    for key in ("HOME", "UV_CACHE_DIR", "XDG_CONFIG_HOME", "XDG_DATA_HOME"):
        assert one[key] != two[key]
        assert Path(one[key]).is_relative_to(tmp_path)
        assert Path(one[key]).is_dir()
    assert one["UV_NO_CONFIG"] == "1" and one["UV_PYTHON_DOWNLOADS"] == "never"
    assert one["UV_MANAGED_PYTHON"] == "1" and "UV_PYTHON_PREFERENCE" not in one
    assert one["HTTPS_PROXY"].startswith("http://127.0.0.1:")
    assert world.host_env("a") == one
    assert Path.home().resolve() != Path(one["HOME"]).resolve()
    assert not any(
        str(Path.home() / ".cache") in value
        for key, value in one.items()
        if key != "PATH"
    )


def test_default_world_declares_packages(tmp_path: Path) -> None:
    world = default_world(tmp_path)
    assert {"fk-cli", "fk-runner", "fk-fetcher"} <= set(world.quantilica.projects)
    assert {"fk-base", "fk-lake"} <= set(world.base.projects)


# --- com o uv de verdade, sem rede, em Python gerenciado ---------------------------

BASE = ("fk-cli", "fk-runner[lake]")


@pytest.fixture(scope="session")
def shared(tmp_path_factory: pytest.TempPathFactory) -> World:
    world = default_world(tmp_path_factory.mktemp("mundo"))
    world.quantilica.publish_sdist("fk-src", "1.0.0")
    return world


@pytest.fixture(scope="session")
def python(shared: World) -> str:
    return PYTHONS[-1]


@pytest.fixture(scope="session")
def lock_text(shared: World, python: str) -> str:
    return generate_lock(
        shared.uv(),
        python=python,
        requirements=lock_requirements(["fk-fetcher"], BASE),
        index_base=shared.base.url,
        index_quantilica=shared.quantilica.url,
    )


@pytest.fixture(scope="session")
def lock_file(tmp_path_factory: pytest.TempPathFactory, lock_text: str) -> Path:
    path = tmp_path_factory.mktemp("lock") / "pylock.toml"
    path.write_text(lock_text)
    return path


@pytest.fixture(scope="session")
def installed_env(shared: World, python: str, lock_file: Path) -> Path:
    venv = lock_file.parent / "venv"
    lockfile.build_environment(shared.uv(), python, venv, lock_file)
    return venv


def freeze(uv: Uv, venv: Path) -> list[str]:
    out = uv.run(["pip", "freeze", "--python", str(lockfile.venv_python(venv))]).stdout
    return sorted(
        line for line in out.splitlines() if line and not line.startswith("#")
    )


@needs_managed
def test_uv_is_new_enough(shared: World) -> None:
    assert lockfile.require_uv(shared.uv())


@needs_managed
def test_generated_lock_is_exact_and_all_wheels(lock_text: str, python: str) -> None:
    info = validate_lock(lock_text)
    assert info.python == python
    assert info.package_versions == {
        "fk-base": "1.0.0",
        "fk-cli": "1.0.0",
        "fk-fetcher": "1.0.0",
        "fk-lake": "1.0.0",
        "fk-runner": "1.0.0",
    }


@needs_managed
def test_same_input_gives_identical_lock(
    shared: World, python: str, lock_text: str
) -> None:
    again = generate_lock(
        shared.uv("outro-host"),
        python=python,
        requirements=lock_requirements(["fk-fetcher"], BASE),
        index_base=shared.base.url,
        index_quantilica=shared.quantilica.url,
    )
    assert again == lock_text
    assert validate_lock(again).sha256 == validate_lock(lock_text).sha256


@needs_managed
def test_environment_installs_lock_without_network(
    shared: World, installed_env: Path, python: str
) -> None:
    assert freeze(shared.uv(), installed_env) == [
        "fk-base==1.0.0",
        "fk-cli==1.0.0",
        "fk-fetcher==1.0.0",
        "fk-lake==1.0.0",
        "fk-runner==1.0.0",
    ]
    cfg = (installed_env / "pyvenv.cfg").read_text()
    assert f"version_info = {python}" in cfg
    real = (installed_env / "bin" / "python").resolve()
    assert real.is_relative_to(shared.python_install_dir.resolve())
    found = list(
        installed_env.glob("lib/python*/site-packages/fk_fetcher/contratos/*.toml")
    )
    assert [p.name for p in found] == ["ds1.columns.toml"]


@needs_managed
def test_python_is_always_managed_never_system(
    installed_env: Path, shared: World
) -> None:
    resolved = (installed_env / "bin" / "python").resolve()
    assert not str(resolved).startswith("/usr/")
    assert resolved.is_relative_to(shared.python_install_dir.resolve())


@needs_managed
def test_resolve_python_with_real_uv(shared: World) -> None:
    newest = PYTHONS[0]
    minor = ".".join(newest.split(".")[:2])
    assert resolve_python(shared.uv(), requested=minor) == newest
    assert resolve_python(shared.uv(), in_use=PYTHONS[-1]) == PYTHONS[-1]
    with pytest.raises(PythonMissing, match="uv python install 3.12.0"):
        resolve_python(shared.uv(), requested="3.12.0")


@needs_managed
def test_lock_with_source_only_package_is_refused_and_not_installed(
    shared: World, python: str, tmp_path: Path
) -> None:
    text = generate_lock(
        shared.uv(),
        python=python,
        requirements=["fk-src"],
        index_base=shared.base.url,
        index_quantilica=shared.quantilica.url,
    )
    with pytest.raises(SdistOnly, match="fk-src") as info:
        validate_lock(text)
    assert info.value.exit_code == 1
    # mesmo que a validação fosse pulada, --no-build não compila nada
    lock = tmp_path / "pylock.toml"
    lock.write_text(text)
    venv = tmp_path / "venv"
    lockfile.create_venv(shared.uv(), python, venv)
    with pytest.raises(UvFailed):
        lockfile.install_lock(shared.uv(), venv, lock)
    assert freeze(shared.uv(), venv) == []


@needs_managed
def test_tampered_hash_installs_nothing(
    shared: World, python: str, lock_text: str, tmp_path: Path
) -> None:
    start = lock_text.index('sha256 = "') + len('sha256 = "')
    digit = "0" if lock_text[start] != "0" else "1"
    lock = tmp_path / "pylock.toml"
    lock.write_text(lock_text[:start] + digit + lock_text[start + 1 :])
    venv = tmp_path / "venv"
    lockfile.create_venv(shared.uv(), python, venv)
    with pytest.raises(UvFailed):
        lockfile.install_lock(shared.uv(), venv, lock)
    assert freeze(shared.uv(), venv) == []


@needs_managed
@pytest.mark.skipif(len(PYTHONS) < 2, reason="só um Python gerenciado instalado")
def test_other_python_is_refused_by_uv(
    shared: World, python: str, lock_file: Path, tmp_path: Path
) -> None:
    other = next(v for v in PYTHONS if v != python)
    venv = tmp_path / "venv"
    lockfile.create_venv(shared.uv(), other, venv)
    with pytest.raises(UvFailed, match="incompatible|Python"):
        lockfile.install_lock(shared.uv(), venv, lock_file)
    assert freeze(shared.uv(), venv) == []


@needs_managed
def test_two_hosts_same_lock_are_identical_with_own_homes(
    shared: World, python: str, lock_file: Path, installed_env: Path, tmp_path: Path
) -> None:
    second = tmp_path / "venv2"
    uv_b = shared.uv("host-b")
    lockfile.build_environment(uv_b, python, second, lock_file)
    assert freeze(uv_b, second) == freeze(shared.uv(), installed_env)
    assert Path(shared.host_env("host-b")["UV_CACHE_DIR"]).is_dir()
    assert any(Path(shared.host_env("host-b")["UV_CACHE_DIR"]).iterdir())
    assert (
        shared.host_env("host-b")["UV_CACHE_DIR"] != shared.host_env()["UV_CACHE_DIR"]
    )


@needs_managed
def test_first_index_wins_over_base_index(tmp_path: Path, python: str) -> None:
    world = World(tmp_path)
    world.base.publish("fk-dup", "9.0.0")
    world.quantilica.publish("fk-dup", "1.0.0")
    text = generate_lock(
        world.uv(),
        python=python,
        requirements=["fk-dup"],
        index_base=world.base.url,
        index_quantilica=world.quantilica.url,
    )
    assert validate_lock(text).package_versions == {"fk-dup": "1.0.0"}


@needs_managed
def test_dead_network_fails_fast_for_name_missing_from_local_indexes(
    tmp_path: Path, python: str
) -> None:
    world = World(tmp_path)
    world.base.publish("fk-base", "1.0.0")
    world.quantilica.publish("fk-cli", "1.0.0")
    with pytest.raises(UvFailed):
        generate_lock(
            world.uv(),
            python=python,
            requirements=["pacote-que-so-existe-no-indice-publico"],
            index_base=world.base.url,
            index_quantilica=world.quantilica.url,
        )


@needs_managed
def test_world_does_not_touch_the_real_uv_state(
    shared: World, installed_env: Path
) -> None:
    caches = Path(shared.host_env()["UV_CACHE_DIR"])
    assert caches.is_relative_to(shared.root)
    assert any(caches.iterdir())
    assert Path(shared.host_env()["HOME"]).is_relative_to(shared.root)
    assert os.environ.get("UV_CACHE_DIR") != str(caches)
