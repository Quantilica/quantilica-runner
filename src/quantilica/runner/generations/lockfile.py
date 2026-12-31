"""O lock da geração: gerar, receber, validar e instalar um ``pylock.toml``.

O lock é o ``pylock.toml`` de ``uv export``, fixo no patch do Python. Este módulo:

* gera o lock por índice (projeto temporário, ``uv lock`` e ``uv export``) ou recebe
  um pronto, de arquivo ou de URL (``https`` ou ``file://``), com limite de tamanho e
  sem nunca executar o conteúdo;
* valida o que chegou antes de montar qualquer coisa: Python exato, só wheels e o
  mesmo lock da geração em uso;
* cria o ambiente e instala o lock, sempre com Python gerenciado pelo ``uv`` e sem
  compilar nada no host (``--no-build``).

Toda chamada ao ``uv`` passa por uma única função (:func:`run_uv`), trocável por quem
testa. O sucesso de um comando vem só do código de saída: o ``stderr`` do ``uv``
(avisos de recurso experimental) nunca é interpretado.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
import tempfile
import tomllib
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any, Literal

from packaging.markers import InvalidMarker, Marker, UndefinedEnvironmentName

EXIT_FAILED = 1

LOCK_NAME = "pylock.toml"
#: Tamanho máximo de um lock recebido de fora.
MAX_LOCK_BYTES = 5 * 1024 * 1024
#: ``uv`` mais velho que isto não é aceito.
MIN_UV = (0, 9, 0)
BASE_REQUIREMENTS = ("quantilica-cli", "quantilica-runner[lake]")

_EXACT_PYTHON = re.compile(r"^==([0-9]+\.[0-9]+\.[0-9]+)$")
_EXACT_VERSION = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+$")
_UV_VERSION = re.compile(r"\buv\s+([0-9]+)\.([0-9]+)\.([0-9]+)")
_REQUEST_TIMEOUT = 30.0
_STDERR_TAIL = 600

LockKind = Literal["indice", "arquivo", "url"]


class LockError(Exception):
    """Falha ao gerar, receber, validar ou instalar o lock."""

    exit_code = EXIT_FAILED


class UvFailed(LockError):
    """Um comando do ``uv`` terminou com código diferente de zero."""

    def __init__(self, argv: Sequence[str], returncode: int, stderr: str) -> None:
        self.argv = tuple(argv)
        self.returncode = returncode
        tail = stderr.strip()[-_STDERR_TAIL:]
        command = " ".join(self.argv[:3])
        super().__init__(f"uv falhou ({command}, código {returncode}): {tail}")


class UvTooOld(LockError):
    """O ``uv`` é mais velho que o mínimo aceito."""


class LockTooLarge(LockError):
    """O lock recebido passa do limite de tamanho."""


class LockNotExact(LockError):
    """O lock não fixa o Python no patch."""


class SdistOnly(LockError):
    """Um pacote do lock só tem código-fonte e seria compilado no host."""

    def __init__(self, names: Sequence[str]) -> None:
        self.names = tuple(names)
        super().__init__(
            "lock com pacote só de código-fonte (sem wheel), que seria compilado "
            f"neste host: {', '.join(self.names)}"
        )


class PythonMissing(LockError):
    """Não há Python gerenciado que sirva e não é possível baixar um."""

    def __init__(self, wanted: str) -> None:
        self.wanted = wanted
        super().__init__(
            f"Python gerenciado {wanted} não está instalado; "
            f"rode: uv python install {wanted}"
        )


@dataclass(frozen=True)
class UvResult:
    """Saída de um comando do ``uv``."""

    returncode: int
    stdout: str = ""
    stderr: str = ""


def run_uv(
    argv: Sequence[str],
    env: Mapping[str, str],
    cwd: Path | None = None,
    timeout: float | None = None,
) -> UvResult:
    """Única chamada de processo do módulo: roda ``argv`` com ``env`` exato."""
    done = subprocess.run(
        list(argv),
        env=dict(env),
        cwd=cwd,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    return UvResult(done.returncode, done.stdout, done.stderr)


UvRunner = Callable[
    [Sequence[str], Mapping[str, str], Path | None, float | None], UvResult
]


@dataclass(frozen=True)
class Uv:
    """O executável do ``uv``, o ambiente com que ele roda e quem o executa."""

    env: Mapping[str, str]
    executable: str = "uv"
    runner: UvRunner = run_uv
    timeout: float | None = None

    def run(
        self,
        args: Sequence[str],
        *,
        cwd: Path | None = None,
        extra_env: Mapping[str, str] | None = None,
    ) -> UvResult:
        """Roda ``uv <args>``; código diferente de zero levanta :class:`UvFailed`."""
        env = dict(self.env)
        if extra_env:
            env.update(extra_env)
        argv = [self.executable, *args]
        result = self.runner(argv, env, cwd, self.timeout)
        if result.returncode != 0:
            raise UvFailed(argv, result.returncode, result.stderr)
        return result


def uv_environment(
    base: Mapping[str, str], *, only_managed: bool = True
) -> dict[str, str]:
    """Ambiente do ``uv``: Python só gerenciado; downloads como o chamador definiu.

    O ``uv`` não aceita ``UV_PYTHON_PREFERENCE`` junto com a opção ``--managed-python``
    (erro de uso), então a exigência vai por ``UV_MANAGED_PYTHON`` e o outro é retirado.
    """
    env = dict(base)
    env.pop("UV_PYTHON_PREFERENCE", None)
    if only_managed:
        env["UV_MANAGED_PYTHON"] = "1"
    return env


# --- versão do uv e Python gerenciado ---------------------------------------------


def parse_uv_version(text: str) -> tuple[int, int, int]:
    """Lê ``uv 0.13.14 (...)``; texto sem versão é erro."""
    match = _UV_VERSION.search(text)
    if match is None:
        raise LockError(f"não entendi a versão do uv: {text.strip()[:80]!r}")
    major, minor, patch = (int(group) for group in match.groups())
    return (major, minor, patch)


def require_uv(uv: Uv) -> str:
    """Confere a versão mínima do ``uv`` e devolve a versão em texto (``0.13.14``)."""
    version = parse_uv_version(uv.run(["--version"]).stdout)
    text = ".".join(str(part) for part in version)
    if version < MIN_UV:
        minimum = ".".join(str(part) for part in MIN_UV)
        raise UvTooOld(f"uv {text} é mais velho que o mínimo {minimum}")
    return text


def managed_pythons(uv: Uv) -> list[str]:
    """Versões exatas dos Pythons gerenciados instalados, da mais nova à mais velha."""
    result = uv.run(
        [
            "python",
            "list",
            "--only-installed",
            "--managed-python",
            "--output-format",
            "json",
        ]
    )
    try:
        entries = json.loads(result.stdout or "[]")
    except json.JSONDecodeError as exc:
        raise LockError(f"lista de Pythons do uv ilegível: {exc}") from exc
    found: set[tuple[int, ...]] = set()
    for entry in entries if isinstance(entries, list) else []:
        version = entry.get("version") if isinstance(entry, dict) else None
        if isinstance(version, str) and _EXACT_VERSION.match(version):
            found.add(tuple(int(part) for part in version.split(".")))
    return [".".join(map(str, key)) for key in sorted(found, reverse=True)]


def _matches(version: str, wanted: str) -> bool:
    return version == wanted or version.startswith(wanted + ".")


def resolve_python(
    uv: Uv,
    *,
    in_use: str | None = None,
    requested: str | None = None,
    allow_download: bool = False,
) -> str:
    """Patch exato do Python gerenciado da próxima geração.

    Vale o da geração em uso, se ainda estiver instalado e casar com o pedido (sem
    pedido, sempre); senão o pedido (``3.13`` ou ``3.13.18``), o mais novo que casar;
    sem pedido, o mais novo instalado. Faltando,
    baixa com ``uv python install`` só se ``allow_download``; senão levanta
    :class:`PythonMissing` com o comando a rodar.
    """
    installed = managed_pythons(uv)
    if (
        in_use is not None
        and in_use in installed
        and (requested is None or _matches(in_use, requested))
    ):
        return in_use
    wanted = requested or in_use
    candidates = [v for v in installed if wanted is None or _matches(v, wanted)]
    if candidates:
        return candidates[0]
    if wanted is None:
        raise PythonMissing("3.12")
    if not allow_download:
        raise PythonMissing(wanted)
    uv.run(["python", "install", wanted])
    candidates = [v for v in managed_pythons(uv) if _matches(v, wanted)]
    if not candidates:
        raise PythonMissing(wanted)
    return candidates[0]


# --- geração do lock --------------------------------------------------------------


def lock_requirements(
    source_packages: Iterable[str] = (), base: Sequence[str] = BASE_REQUIREMENTS
) -> list[str]:
    """Dependências do projeto temporário: a base e a distribuição de cada fonte."""
    seen: dict[str, None] = {}
    for item in (*base, *source_packages):
        seen.setdefault(item, None)
    return list(seen)


def _project_text(python: str, requirements: Sequence[str]) -> str:
    deps = ", ".join(json.dumps(item) for item in requirements)
    return (
        "[project]\n"
        'name = "geracao"\n'
        'version = "0"\n'
        f'requires-python = "=={python}"\n'
        f"dependencies = [{deps}]\n"
    )


def index_env(index_base: str, index_quantilica: str) -> dict[str, str]:
    """Índices pelo ambiente do ``uv``: o da Quantilica vence, o base completa.

    Vão por variável, e não pela linha de comando, para que uma credencial na URL do
    índice não apareça no ``argv`` do processo nem na mensagem de falha do ``uv``.
    """
    return {
        "UV_DEFAULT_INDEX": index_base,
        "UV_INDEX": index_quantilica,
        "UV_INDEX_STRATEGY": "first-index",
    }


def generate_lock(
    uv: Uv,
    *,
    python: str,
    requirements: Sequence[str],
    index_base: str,
    index_quantilica: str,
    workdir: Path | None = None,
) -> str:
    """Resolve ``requirements`` contra os índices e devolve o texto do ``pylock.toml``.

    O ``UV_NO_CONFIG=1`` ignora também o ``pyproject.toml`` do projeto temporário
    (inclusive tabelas de índice), por isso os índices vão sempre no ambiente do ``uv``.
    """
    if not _EXACT_VERSION.match(python):
        raise LockNotExact(f"Python sem patch exato: {python!r}")
    if workdir is None:
        with tempfile.TemporaryDirectory(prefix="quantilica-lock-") as tmp:
            return generate_lock(
                uv,
                python=python,
                requirements=requirements,
                index_base=index_base,
                index_quantilica=index_quantilica,
                workdir=Path(tmp),
            )
    workdir.mkdir(parents=True, exist_ok=True)
    (workdir / "pyproject.toml").write_text(
        _project_text(python, requirements), encoding="utf-8"
    )
    extra = {"UV_NO_CONFIG": "1"}
    uv.run(
        ["lock", "--python", python, "--managed-python"],
        cwd=workdir,
        extra_env={**extra, **index_env(index_base, index_quantilica)},
    )
    out = workdir / LOCK_NAME
    uv.run(
        [
            "export",
            "--format",
            "pylock.toml",
            "--no-emit-project",
            "--frozen",
            "-o",
            LOCK_NAME,
        ],
        cwd=workdir,
        extra_env=extra,
    )
    return out.read_text(encoding="utf-8")


# --- lock recebido de fora --------------------------------------------------------


@dataclass(frozen=True)
class LockOrigin:
    """De onde veio o lock, como entra no ``geracao.json``."""

    kind: LockKind
    detail: str


def sanitize_url(url: str) -> str:
    """URL sem credenciais, sem parâmetros e sem fragmento."""
    parts = urllib.parse.urlsplit(url)
    host = parts.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    if parts.port is not None:
        host = f"{host}:{parts.port}"
    return urllib.parse.urlunsplit((parts.scheme, host, parts.path, "", ""))


def index_origin(index_quantilica: str) -> LockOrigin:
    """Origem de um lock gerado: o índice da Quantilica, sem credenciais."""
    return LockOrigin("indice", sanitize_url(index_quantilica))


class _SameSchemeRedirect(urllib.request.HTTPRedirectHandler):
    """Segue redirecionamentos só dentro de ``https``."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request | None:
        if urllib.parse.urlsplit(newurl).scheme != "https":
            raise LockError(
                "o servidor do lock redirecionou para outro esquema: "
                f"{urllib.parse.urlsplit(newurl).scheme or 'relativo'}"
            )
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _open_https(url: str) -> IO[bytes]:
    opener = urllib.request.build_opener(_SameSchemeRedirect)
    return opener.open(url, timeout=_REQUEST_TIMEOUT)  # type: ignore[no-any-return]


def _read_limited(stream: IO[bytes], label: str) -> bytes:
    data = stream.read(MAX_LOCK_BYTES + 1)
    if len(data) > MAX_LOCK_BYTES:
        raise LockTooLarge(f"{label} passa de {MAX_LOCK_BYTES // (1024 * 1024)} MiB")
    return data


def _file_url_path(url: str) -> Path:
    parts = urllib.parse.urlsplit(url)
    if parts.netloc not in ("", "localhost"):
        raise LockError("URL file:// com servidor não é aceita")
    return Path(urllib.parse.unquote(parts.path))


def fetch_lock(
    spec: str,
    dest: Path,
    *,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> LockOrigin:
    """Copia o lock de ``spec`` (arquivo, ``file://`` ou ``https://``) para ``dest``.

    O conteúdo só é lido como bytes e gravado: nunca é executado nem interpretado aqui.
    Passou de 5 MiB, é erro. ``http://`` e outros esquemas são recusados.
    """
    parsed = urllib.parse.urlsplit(spec)
    scheme = parsed.scheme.lower()
    if len(scheme) == 1 or scheme == "":  # caminho comum (inclui letra de unidade)
        path = Path(spec)
        kind: LockKind = "arquivo"
        detail = path.name
        data = _read_path(path)
    elif scheme == "file":
        path = _file_url_path(spec)
        kind, detail = "url", sanitize_url(spec)
        data = _read_path(path)
    elif scheme == "https":
        kind, detail = "url", sanitize_url(spec)
        try:
            with (opener or _open_https)(spec) as stream:
                data = _read_limited(stream, "o lock")
        except urllib.error.URLError as exc:
            raise LockError(f"não consegui baixar o lock: {exc.reason}") from exc
        except OSError as exc:
            raise LockError(f"não consegui baixar o lock: {exc}") from exc
    else:
        raise LockError(f"esquema {scheme!r} não aceito para o lock; use https ou file")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(data)
    return LockOrigin(kind, detail)


def _read_path(path: Path) -> bytes:
    try:
        with path.open("rb") as stream:
            return _read_limited(stream, "o lock")
    except OSError as exc:
        raise LockError(f"não consegui ler o lock {path.name}: {exc.strerror}") from exc


# --- validação --------------------------------------------------------------------


@dataclass(frozen=True)
class LockInfo:
    """O que a validação leu do lock."""

    python: str
    sha256: str
    packages: tuple[tuple[str, str], ...] = field(default=())
    #: Os pacotes que o lock instala nesta plataforma (``None``: todos). O lock traz
    #: também os de outras plataformas, com marcador; esses não entram aqui.
    applicable: tuple[tuple[str, str], ...] | None = None

    @property
    def package_versions(self) -> dict[str, str]:
        """Pacotes e versões que o lock instala nesta plataforma."""
        return dict(self.packages if self.applicable is None else self.applicable)


def lock_sha256(data: bytes | str) -> str:
    """Sha256 em hexadecimal do conteúdo do lock."""
    raw = data.encode("utf-8") if isinstance(data, str) else data
    return hashlib.sha256(raw).hexdigest()


def _applies_here(marker: object, python: str) -> bool:
    """Se o marcador do pacote vale neste sistema, com o Python do lock.

    Marcador ausente, ilegível ou que depende de algo que não conheço conta como
    "vale": melhor listar de mais do que esconder um pacote instalado.
    """
    if not isinstance(marker, str) or not marker.strip():
        return True
    try:
        env = {
            "python_full_version": python,
            "python_version": ".".join(python.split(".")[:2]),
        }
        return bool(Marker(marker).evaluate(env))
    except (InvalidMarker, UndefinedEnvironmentName, ValueError):
        return True


def validate_lock(data: bytes | str) -> LockInfo:
    """Confere o lock antes de montar: TOML válido, Python exato e só wheels."""
    raw = data.encode("utf-8") if isinstance(data, str) else data
    if len(raw) > MAX_LOCK_BYTES:
        raise LockTooLarge(f"o lock passa de {MAX_LOCK_BYTES // (1024 * 1024)} MiB")
    try:
        doc = tomllib.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise LockError(f"lock ilegível: {exc}") from exc
    requires = doc.get("requires-python")
    match = _EXACT_PYTHON.match(requires) if isinstance(requires, str) else None
    if match is None:
        shown = requires if isinstance(requires, str) else "ausente"
        raise LockNotExact(f"lock sem Python exato (requires-python: {shown})")
    packages = doc.get("packages", [])
    if not isinstance(packages, list):
        raise LockError("lock sem lista de pacotes")
    only_source: list[str] = []
    listed: list[tuple[str, str]] = []
    here: list[tuple[str, str]] = []
    for entry in packages:
        if not isinstance(entry, dict):
            raise LockError("lock com entrada de pacote malformada")
        name = str(entry.get("name", "?"))
        item = (name, str(entry.get("version", "")))
        listed.append(item)
        if _applies_here(entry.get("marker"), match.group(1)):
            here.append(item)
        if entry.get("sdist") and not entry.get("wheels"):
            only_source.append(name)
    if only_source:
        raise SdistOnly(only_source)
    return LockInfo(match.group(1), lock_sha256(raw), tuple(listed), tuple(here))


def is_current_lock(
    info: LockInfo, current: Mapping[str, Any] | None, *, force: bool = False
) -> bool:
    """Verdadeiro quando o lock é o da geração em uso e não se pediu ``--forcar``."""
    if force or current is None:
        return False
    return current.get("lock_sha256") == info.sha256


# --- montagem ---------------------------------------------------------------------


def venv_python(venv: Path) -> Path:
    """Interpretador do ambiente (nunca a pasta, que o ``uv`` leria como versão)."""
    return venv / "bin" / "python"


def create_venv(uv: Uv, python: str, venv: Path) -> None:
    """Cria o ambiente com Python gerenciado exato."""
    uv.run(["venv", "--managed-python", "--python", python, str(venv)])


def install_lock(uv: Uv, venv: Path, lock: Path) -> None:
    """Instala o lock no ambiente, sem compilar nada (``--no-build``)."""
    uv.run(
        [
            "pip",
            "install",
            "--no-build",
            "--python",
            str(venv_python(venv)),
            "-r",
            str(lock),
        ]
    )


def build_environment(uv: Uv, python: str, venv: Path, lock: Path) -> None:
    """Cria o ambiente e instala o lock nele."""
    create_venv(uv, python, venv)
    install_lock(uv, venv, lock)
