"""Mundo de testes da atualização, sem rede.

Monta wheels de mentira só com a biblioteca padrão, páginas PEP 503 num diretório
``file://`` e um ambiente isolado do ``uv`` (``HOME``, ``XDG_*`` e cache próprios, por
host). A rede é morta por um proxy que não existe. Os Pythons gerenciados já
instalados são usados só para leitura; nada é baixado.
"""

from __future__ import annotations

import base64
import hashlib
import html
import io
import os
import re
import tarfile
import zipfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from quantilica.runner.generations import lockfile
from quantilica.runner.generations.lockfile import Uv

DEAD_PROXY = "http://127.0.0.1:9"
DEFAULT_REQUIRES_PYTHON = ">=3.12"


def normalize(name: str) -> str:
    """Nome normalizado de projeto (PEP 503)."""
    return re.sub(r"[-_.]+", "-", name).lower()


def module_name(name: str) -> str:
    return normalize(name).replace("-", "_")


def _record_hash(data: bytes) -> str:
    digest = hashlib.sha256(data).digest()
    return "sha256=" + base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def build_wheel(
    directory: Path,
    name: str,
    version: str,
    *,
    requires: Sequence[str] = (),
    requires_python: str | None = DEFAULT_REQUIRES_PYTHON,
    entry_points: Mapping[str, Mapping[str, str]] | None = None,
    contracts: Mapping[str, str] | None = None,
    files: Mapping[str, str] | None = None,
) -> Path:
    """Grava um wheel ``py3-none-any`` de mentira em ``directory`` e devolve o caminho.

    ``contracts`` mapeia o id do dataset ao texto de ``<modulo>/contratos/<id>.columns.toml``;
    ``files`` são arquivos extras (caminho dentro do wheel -> texto);
    ``entry_points`` é ``{grupo: {nome: "modulo:atributo"}}``.
    """
    directory.mkdir(parents=True, exist_ok=True)
    module = module_name(name)
    dist = f"{module}-{version}"
    content: dict[str, bytes] = {f"{module}/__init__.py": b""}
    for dataset, text in (contracts or {}).items():
        content[f"{module}/contratos/{dataset}.columns.toml"] = text.encode("utf-8")
    for path, text in (files or {}).items():
        content[path] = text.encode("utf-8")
    meta = ["Metadata-Version: 2.1", f"Name: {name}", f"Version: {version}"]
    if requires_python:
        meta.append(f"Requires-Python: {requires_python}")
    extras = sorted(
        {m for item in requires for m in re.findall(r'extra == "([^"]+)"', item)}
    )
    meta.extend(f"Provides-Extra: {extra}" for extra in extras)
    meta.extend(f"Requires-Dist: {item}" for item in requires)
    content[f"{dist}.dist-info/METADATA"] = ("\n".join(meta) + "\n").encode()
    content[f"{dist}.dist-info/WHEEL"] = (
        b"Wheel-Version: 1.0\nGenerator: mundo-de-teste\n"
        b"Root-Is-Purelib: true\nTag: py3-none-any\n"
    )
    if entry_points:
        lines: list[str] = []
        for group, items in entry_points.items():
            lines.append(f"[{group}]")
            lines.extend(f"{key} = {value}" for key, value in items.items())
            lines.append("")
        content[f"{dist}.dist-info/entry_points.txt"] = "\n".join(lines).encode()
    record_path = f"{dist}.dist-info/RECORD"
    rows = [
        f"{path},{_record_hash(data)},{len(data)}" for path, data in content.items()
    ]
    rows.append(f"{record_path},,")
    content[record_path] = ("\n".join(rows) + "\n").encode()
    target = directory / f"{module}-{version}-py3-none-any.whl"
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as archive:
        for path, data in content.items():
            archive.writestr(zipfile.ZipInfo(path, (2026, 1, 1, 0, 0, 0)), data)
    return target


def build_sdist(directory: Path, name: str, version: str) -> Path:
    """Grava um ``.tar.gz`` de mentira (só código-fonte) com metadados estáticos."""
    directory.mkdir(parents=True, exist_ok=True)
    module = module_name(name)
    root = f"{module}-{version}"
    pyproject = (
        "[build-system]\nrequires = []\nbuild-backend = 'nao_existe'\n"
        f"[project]\nname = '{name}'\nversion = '{version}'\n"
        "requires-python = '>=3.12'\n"
    )
    pkg_info = f"Metadata-Version: 2.2\nName: {name}\nVersion: {version}\n"
    target = directory / f"{root}.tar.gz"
    with tarfile.open(target, "w:gz") as archive:
        for path, text in (("pyproject.toml", pyproject), ("PKG-INFO", pkg_info)):
            data = text.encode()
            info = tarfile.TarInfo(f"{root}/{path}")
            info.size = len(data)
            info.mtime = 1767225600
            archive.addfile(info, io.BytesIO(data))
    return target


@dataclass
class Index:
    """Um índice PEP 503 num diretório, servido por ``file://``."""

    root: Path
    #: projeto normalizado -> arquivos publicados (wheels e sdists).
    projects: dict[str, list[Path]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)

    @property
    def files(self) -> Path:
        return self.root / "files"

    @property
    def url(self) -> str:
        """URL ``file://`` do índice simples (termina com barra)."""
        return (self.root / "simple").resolve().as_uri() + "/"

    def publish(self, name: str, version: str, **kwargs: object) -> Path:
        """Publica um wheel de mentira e reescreve as páginas."""
        wheel = build_wheel(self.files, name, version, **kwargs)  # type: ignore[arg-type]
        return self._add(name, wheel)

    def publish_sdist(self, name: str, version: str) -> Path:
        """Publica um pacote só com código-fonte."""
        return self._add(name, build_sdist(self.files, name, version))

    def _add(self, name: str, artifact: Path) -> Path:
        entries = self.projects.setdefault(normalize(name), [])
        if artifact not in entries:
            entries.append(artifact)
        self.write_pages()
        return artifact

    def write_pages(self) -> None:
        simple = self.root / "simple"
        simple.mkdir(parents=True, exist_ok=True)
        names = sorted(self.projects)
        links = "".join(f'<a href="{n}/">{n}</a>\n' for n in names)
        (simple / "index.html").write_text(
            f"<!DOCTYPE html><html><body>\n{links}</body></html>\n", encoding="utf-8"
        )
        for project, artifacts in self.projects.items():
            folder = simple / project
            folder.mkdir(exist_ok=True)
            rows = []
            for artifact in sorted(artifacts):
                digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
                requires = ""
                if artifact.suffix == ".whl":
                    requires = f' data-requires-python="{html.escape(">=3.12")}"'
                href = f"../../files/{artifact.name}#sha256={digest}"
                rows.append(f'<a href="{href}"{requires}>{artifact.name}</a><br/>')
            (folder / "index.html").write_text(
                "<!DOCTYPE html><html><body>\n"
                + "\n".join(rows)
                + "\n</body></html>\n",
                encoding="utf-8",
            )


def real_python_install_dir() -> Path:
    """Pasta dos Pythons gerenciados já instalados (só leitura)."""
    explicit = os.environ.get("UV_PYTHON_INSTALL_DIR")
    if explicit:
        return Path(explicit)
    data = os.environ.get("XDG_DATA_HOME") or str(Path.home() / ".local" / "share")
    return Path(data) / "uv" / "python"


@dataclass
class World:
    """Raiz de testes: índices, um ambiente de ``uv`` por host e a rede morta."""

    root: Path
    quantilica: Index = field(init=False)
    base: Index = field(init=False)
    python_install_dir: Path = field(default_factory=real_python_install_dir)

    def __post_init__(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        self.quantilica = Index(self.root / "indice-quantilica")
        self.base = Index(self.root / "indice-base")

    def host_env(self, name: str = "principal") -> dict[str, str]:
        """Ambiente completo de um host: ``HOME``, ``XDG_*`` e cache do ``uv`` próprios."""
        home = self.root / "hosts" / name
        env: dict[str, str] = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "LANG": "C.UTF-8",
            "HOME": str(home / "home"),
            "XDG_CONFIG_HOME": str(home / "config"),
            "XDG_DATA_HOME": str(home / "data"),
            "XDG_STATE_HOME": str(home / "state"),
            "XDG_CACHE_HOME": str(home / "xdg-cache"),
            "UV_CACHE_DIR": str(home / "uv-cache"),
            "UV_NO_CONFIG": "1",
            "UV_PYTHON_DOWNLOADS": "never",
            "UV_MANAGED_PYTHON": "1",
            "UV_PYTHON_INSTALL_DIR": str(self.python_install_dir),
            "UV_NO_PROGRESS": "1",
            "NO_COLOR": "1",
            "HTTP_PROXY": DEAD_PROXY,
            "HTTPS_PROXY": DEAD_PROXY,
            "ALL_PROXY": DEAD_PROXY,
            "http_proxy": DEAD_PROXY,
            "https_proxy": DEAD_PROXY,
            "all_proxy": DEAD_PROXY,
            "NO_PROXY": "",
            "no_proxy": "",
        }
        for key in ("home", "config", "data", "state", "xdg-cache", "uv-cache"):
            (home / key).mkdir(parents=True, exist_ok=True)
        return env

    def uv(self, name: str = "principal") -> Uv:
        """O ``uv`` isolado de um host."""
        return Uv(env=self.host_env(name))


def installed_managed_pythons(world: World) -> list[str]:
    """Versões exatas de Python gerenciado instaladas (vazio se o ``uv`` falta)."""
    try:
        return lockfile.managed_pythons(world.uv("sondagem"))
    except (OSError, lockfile.LockError):
        return []


def default_world(root: Path, *, runner_extras: Sequence[str] = ("fk-lake",)) -> World:
    """Mundo padrão: CLI, runner (com extra ``lake``) e um fetcher, todos de mentira."""
    world = World(root)
    world.base.publish("fk-lake", "1.0.0")
    world.base.publish("fk-base", "1.0.0")
    world.quantilica.publish("fk-cli", "1.0.0", requires=["fk-base"])
    world.quantilica.publish(
        "fk-runner",
        "1.0.0",
        requires=["fk-cli", *[f'{x}; extra == "lake"' for x in runner_extras]],
    )
    world.quantilica.publish(
        "fk-fetcher",
        "1.0.0",
        requires=["fk-base"],
        entry_points={"quantilica.fetchers": {"fk": "fk_fetcher:__doc__"}},
        contracts={"ds1": '[dataset]\nid = "ds1"\n'},
    )
    return world
