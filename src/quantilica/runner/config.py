"""Configuração do runner: leitura, validação e gravação do ``runner.toml``.

O arquivo é TOML lido com ``tomllib``. Chave desconhecida em qualquer tabela é erro,
com sugestão da mais parecida: um ``timout`` digitado errado custaria horas. Todo erro
de configuração sai como :class:`ConfigError` (código de saída 78).
"""

from __future__ import annotations

import difflib
import os
import re
import shutil
import subprocess
import tomllib
import zoneinfo
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from quantilica.runner.durations import (
    format_duration,
    format_size,
    parse_duration,
    parse_on_calendar,
    parse_size,
    parse_systemd_timespan,
)

#: Código de saída de configuração inválida.
EXIT_CONFIG = 78

#: Variável que troca o caminho do arquivo (a opção ``--config`` vence).
CONFIG_ENV = "QUANTILICA_RUNNER_CONFIG"
#: Caminho padrão do arquivo de configuração.
DEFAULT_CONFIG_PATH = "~/.config/quantilica/runner.toml"
#: ``host.id`` usado quando o arquivo não traz um.
UNSET_HOST_ID = "00000000"

POOLS = ("heavy-io", "cpu-analysis", "network-light")
RESOURCE_MODES = ("reflink", "copia", "recusar")
PLAN_MODES = ("auto", "desligado")
ROLES = ("coletar", "converter")
FAILURE_CATEGORIES = (
    "TIMEOUT",
    "OOM_KILLED",
    "SIGNALED",
    "PARTIAL_SYNC",
    "LOCAL_INFRA",
    "CONFIG_ERROR",
    "SCRIPT_ERROR",
    "UPSTREAM_UNAVAILABLE",
    "UPSTREAM_CONNECT",
    "UPSTREAM_SSL",
    "DATA_PARSE_ERROR",
    "GENERIC_FAILURE",
)

_DEFAULT_SLOTS = {"heavy-io": 1, "cpu-analysis": 1, "network-light": 2}
_DEFAULT_WAIT = {"heavy-io": 21600.0, "cpu-analysis": 21600.0, "network-light": 7200.0}
_DEFAULT_MEMORY: dict[str, int | str] = {
    "heavy-io": "auto",
    "cpu-analysis": "auto",
    "network-light": 1_200_000_000,
}
_MIN_MEMORY = parse_size("256M")

_HOST_ID_RE = re.compile(r"^[0-9a-f]{4,32}$")
_SOURCE_ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$")
_ENV_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")
_SECRET_MARKERS = (
    "URI",
    "URL",
    "PASSWORD",
    "PASSWD",
    "TOKEN",
    "SECRET",
    "SENHA",
    "KEY",
)
_PACKAGE_RE = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?$")
_PYTHON_RE = re.compile(r"^3\.([0-9]+)(\.[0-9]+)?$")
_REMOTE_RE = re.compile(r"^[A-Za-z0-9_.-]+:.*$")
_LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}


class ConfigError(Exception):
    """Configuração inválida; o comando termina com o código 78."""

    exit_code = EXIT_CONFIG


# --- Estrutura -----------------------------------------------------------------


@dataclass(frozen=True)
class HostConfig:
    id: str = UNSET_HOST_ID
    #: ``False`` quando o arquivo não traz ``host.id`` (vale ``UNSET_HOST_ID``).
    id_explicit: bool = False
    fuso: str | None = None


@dataclass(frozen=True)
class DadosConfig:
    pasta: Path
    bruto: Path
    trabalho: Path
    lake: Path
    recurso_deposito: str = "reflink"


@dataclass(frozen=True)
class IndiceConfig:
    quantilica: str = "https://index.quantilica.com/simple/"
    base: str = "https://pypi.org/simple/"
    python: str | None = None


@dataclass(frozen=True)
class LedgerConfig:
    modo: str = "embutido"


@dataclass(frozen=True)
class LimitesConfig:
    #: Segundos; ``None`` é sem limite.
    timeout: float | None = 21600.0
    timeout_build: float | None = None
    disco_aviso: int = 12_000_000_000
    disco_pausa: int = 6_000_000_000
    disco_retomada: int = 18_000_000_000
    disco_intervalo: float = 15.0
    disco_pausa_max: float = 3600.0
    apaga_local: bool = False
    slots: dict[str, int] = field(default_factory=lambda: dict(_DEFAULT_SLOTS))
    #: Espera máxima por slot, em segundos.
    espera: dict[str, float] = field(default_factory=lambda: dict(_DEFAULT_WAIT))
    #: Piso do ``MemoryMax`` por pool: bytes ou ``"auto"``.
    memoria: dict[str, int | str] = field(default_factory=lambda: dict(_DEFAULT_MEMORY))


@dataclass(frozen=True)
class RepeticaoConfig:
    ativa: bool = False
    apos: str = "3h"
    max: int = 2
    categorias: tuple[str, ...] = (
        "UPSTREAM_CONNECT",
        "UPSTREAM_UNAVAILABLE",
        "TIMEOUT",
    )


@dataclass(frozen=True)
class ReplicaConfig:
    destino: str | None = None


@dataclass(frozen=True)
class BuildConfig:
    workers: int | None = None
    #: Memória por worker, em bytes.
    memoria: int | None = None
    threads: int | None = None
    perfil: str | None = None
    manter_acordado: bool = False


@dataclass(frozen=True)
class SourceConfig:
    id: str
    papel: tuple[str, ...]
    ligada: bool = True
    horario: str | None = None
    #: ``False`` quando a fonte herda ``limites.timeout``.
    timeout_definido: bool = False
    timeout: float | None = None
    plano: str = "auto"
    ambiente: dict[str, str] = field(default_factory=dict)
    pool: str | None = None
    pacote: str | None = None
    aceite_restricao: bool = False
    ca_bundle: Path | None = None
    build: BuildConfig = field(default_factory=BuildConfig)


@dataclass(frozen=True)
class RunnerConfig:
    dados: DadosConfig
    versao: int = 1
    host: HostConfig = field(default_factory=HostConfig)
    indice: IndiceConfig = field(default_factory=IndiceConfig)
    ledger: LedgerConfig = field(default_factory=LedgerConfig)
    limites: LimitesConfig = field(default_factory=LimitesConfig)
    repeticao: RepeticaoConfig = field(default_factory=RepeticaoConfig)
    replica: ReplicaConfig = field(default_factory=ReplicaConfig)
    fontes: dict[str, SourceConfig] = field(default_factory=dict)
    #: Avisos da leitura (campo corrigido, ``host.id`` ausente); quem chama os mostra.
    warnings: tuple[str, ...] = ()

    def source_timeout(self, source_id: str) -> float | None:
        """Tempo limite efetivo da fonte, em segundos (``None`` é sem limite)."""
        source = self.fontes[source_id]
        return source.timeout if source.timeout_definido else self.limites.timeout


def key_scope(cfg: RunnerConfig) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Escopo da chave local do ledger: ``(collect, convert)``, ordenados.

    Sai de **todas** as fontes declaradas, ligadas ou não, para que toda abertura do
    ledger neste host use listas iguais e nenhuma apague o escopo da outra.

    Fontes que gravam no mesmo caminho com o mesmo conteúdo precisam estar na lista de
    coleta da mesma chave; na prática, coletadas pelo mesmo host (o servidor recusa
    com 403 o envio de uma versão de fonte fora da lista da chave).
    """
    collect = sorted(i for i, s in cfg.fontes.items() if "coletar" in s.papel)
    convert = sorted(i for i, s in cfg.fontes.items() if "converter" in s.papel)
    return tuple(collect), tuple(convert)


def default_config_path(env: Mapping[str, str] | None = None) -> Path:
    """Caminho do ``runner.toml`` quando a opção ``--config`` não foi dada."""
    env = os.environ if env is None else env
    return Path(os.path.expanduser(env.get(CONFIG_ENV) or DEFAULT_CONFIG_PATH))


# --- Leitura -------------------------------------------------------------------


def _fail(where: str, message: str) -> ConfigError:
    return ConfigError(f"{where}: {message}")


def _table(value: Any, where: str, allowed: Collection[str]) -> dict[str, Any]:
    """Confere que ``value`` é tabela e que não traz chave desconhecida."""
    if not isinstance(value, dict):
        raise _fail(where, f"deve ser uma tabela, veio {value!r}")
    for key in value:
        if key not in allowed:
            close = difflib.get_close_matches(key, list(allowed), n=1)
            hint = f"; você quis dizer {close[0]!r}?" if close else ""
            raise _fail(where, f"chave desconhecida {key!r}{hint}")
    return value


def _bool(value: Any, where: str) -> bool:
    if not isinstance(value, bool):
        raise _fail(where, f"deve ser verdadeiro ou falso, veio {value!r}")
    return value


def _int(value: Any, where: str, minimum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise _fail(where, f"deve ser inteiro >= {minimum}, veio {value!r}")
    return value


def _text(value: Any, where: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise _fail(where, f"deve ser texto não vazio, veio {value!r}")
    return value


def _enum(value: Any, where: str, options: tuple[str, ...]) -> str:
    if value not in options:
        raise _fail(where, f"deve ser um de {', '.join(options)}; veio {value!r}")
    return value


def _duration(value: Any, where: str, *, minimum: float | None = None) -> float | None:
    """Duração em segundos; ``None`` é sem limite (só quando ``minimum`` é ``None``)."""
    try:
        seconds = parse_duration(value)
    except (ValueError, TypeError) as error:
        raise _fail(where, str(error)) from None
    if minimum is not None and (seconds is None or seconds < minimum):
        raise _fail(where, f"deve ser >= {format_duration(minimum)}, veio {value!r}")
    return seconds


def _size(value: Any, where: str) -> int:
    try:
        return parse_size(value)
    except (ValueError, TypeError) as error:
        raise _fail(where, str(error)) from None


def _expand_path(value: Any, where: str) -> Path:
    text = os.path.expandvars(os.path.expanduser(_text(value, where)))
    if "$" in text:
        raise _fail(where, f"variável de ambiente não definida em {value!r}")
    path = Path(text)
    if not path.is_absolute():
        raise _fail(where, f"deve ser um caminho absoluto, veio {value!r}")
    if path.is_symlink() and not path.exists():
        raise _fail(where, f"{str(path)!r} é um link quebrado")
    return path


def _check_folder(path: Path, where: str) -> None:
    if path.exists():
        if not path.is_dir():
            raise _fail(where, f"{str(path)!r} existe e não é uma pasta")
        if not os.access(path, os.W_OK | os.X_OK):
            raise _fail(where, f"{str(path)!r} não é gravável")


def _url(value: Any, where: str) -> str:
    text = _text(value, where)
    parts = urlsplit(text)
    if parts.scheme == "https" or parts.scheme == "file":
        return text
    if parts.scheme == "http" and parts.hostname in _LOCAL_HOSTS:
        return text
    raise _fail(where, f"deve começar com https:// ou file://, veio {text!r}")


def _host(raw: Any) -> HostConfig:
    data = _table(raw, "[host]", {"id", "fuso"})
    explicit = "id" in data
    host_id = UNSET_HOST_ID
    if explicit:
        host_id = _text(data["id"], "host.id")
        if not _HOST_ID_RE.match(host_id):
            raise _fail(
                "host.id", f"deve ter de 4 a 32 hex minúsculos, veio {host_id!r}"
            )
    fuso = None
    if "fuso" in data:
        fuso = _text(data["fuso"], "host.fuso")
        try:
            zoneinfo.ZoneInfo(fuso)
        except (zoneinfo.ZoneInfoNotFoundError, ValueError, OSError):
            raise _fail("host.fuso", f"fuso desconhecido {fuso!r}") from None
    return HostConfig(id=host_id, id_explicit=explicit, fuso=fuso)


def _dados(raw: Any) -> DadosConfig:
    data = _table(
        raw, "[dados]", {"pasta", "bruto", "trabalho", "lake", "recurso_deposito"}
    )
    base = _expand_path(data.get("pasta", "~/.local/share/quantilica"), "dados.pasta")
    _check_folder(base, "dados.pasta")
    folders = {}
    for name in ("bruto", "trabalho", "lake"):
        if name in data:
            folders[name] = _expand_path(data[name], f"dados.{name}")
            _check_folder(folders[name], f"dados.{name}")
        else:
            folders[name] = base / name
    recurso = _enum(
        data.get("recurso_deposito", "reflink"),
        "dados.recurso_deposito",
        RESOURCE_MODES,
    )
    return DadosConfig(pasta=base, recurso_deposito=recurso, **folders)


def _indice(raw: Any) -> IndiceConfig:
    data = _table(raw, "[indice]", {"quantilica", "base", "python"})
    defaults = IndiceConfig()
    python = None
    if "python" in data:
        python = _text(data["python"], "indice.python")
        match = _PYTHON_RE.match(python)
        if match is None or int(match.group(1)) < 12:
            raise _fail(
                "indice.python",
                f"deve ser 3.12 ou maior (como 3.12, 3.13.1); veio {python!r}",
            )
    return IndiceConfig(
        quantilica=_url(
            data.get("quantilica", defaults.quantilica), "indice.quantilica"
        ),
        base=_url(data.get("base", defaults.base), "indice.base"),
        python=python,
    )


def _ledger(raw: Any) -> LedgerConfig:
    data = _table(raw, "[ledger]", {"modo"})
    modo = data.get("modo", "embutido")
    if modo == "servidor":
        raise _fail("ledger.modo", "modo servidor ainda não disponível nesta versão")
    return LedgerConfig(modo=_enum(modo, "ledger.modo", ("embutido",)))


def _per_pool(
    raw: Any, where: str, convert: Callable[[Any, str], Any]
) -> dict[str, Any]:
    data = _table(raw, where, POOLS)
    return {
        pool: convert(value, f"{where[1:-1]}.{pool}") for pool, value in data.items()
    }


def _memory(value: Any, where: str) -> int | str:
    if value == "auto":
        return "auto"
    size = _size(value, where)
    if size < _MIN_MEMORY:
        raise _fail(where, f'deve ser >= 256M ou "auto", veio {value!r}')
    return size


_LIMITES_KEYS = {
    "timeout", "timeout_build", "disco_aviso", "disco_pausa", "disco_retomada",
    "disco_intervalo", "disco_pausa_max", "apaga_local", "slots", "espera", "memoria",
}  # fmt: skip


def _limites(raw: Any, warnings: list[str]) -> LimitesConfig:
    data = _table(raw, "[limites]", _LIMITES_KEYS)
    base = LimitesConfig()
    values: dict[str, Any] = {}
    if "timeout" in data:
        values["timeout"] = _duration(data["timeout"], "limites.timeout")
    if "timeout_build" in data:
        values["timeout_build"] = _duration(
            data["timeout_build"], "limites.timeout_build"
        )
    for key in ("disco_aviso", "disco_pausa", "disco_retomada"):
        if key in data:
            values[key] = _size(data[key], f"limites.{key}")
    if "disco_intervalo" in data:
        values["disco_intervalo"] = _duration(
            data["disco_intervalo"], "limites.disco_intervalo", minimum=1
        )
    if "disco_pausa_max" in data:
        values["disco_pausa_max"] = _duration(
            data["disco_pausa_max"], "limites.disco_pausa_max", minimum=60
        )
    if "apaga_local" in data:
        values["apaga_local"] = _bool(data["apaga_local"], "limites.apaga_local")
    aviso = values.get("disco_aviso", base.disco_aviso)
    pausa = values.get("disco_pausa", base.disco_pausa)
    retomada = values.get("disco_retomada", base.disco_retomada)
    if pausa > aviso:
        raise _fail(
            "limites.disco_pausa",
            f"deve ser <= disco_aviso ({format_size(pausa)} > {format_size(aviso)})",
        )
    if retomada < aviso:
        warnings.append(
            f"[Aviso] limites.disco_retomada ({format_size(retomada)}) é menor que "
            f"disco_aviso ({format_size(aviso)}); corrigida para {format_size(aviso)}"
        )
        values["disco_retomada"] = aviso
    if "slots" in data:
        values["slots"] = {
            **base.slots,
            **_per_pool(data["slots"], "[limites.slots]", lambda v, w: _int(v, w, 1)),
        }
    if "espera" in data:
        waits = _per_pool(
            data["espera"], "[limites.espera]", lambda v, w: _duration(v, w, minimum=60)
        )
        values["espera"] = {**base.espera, **waits}
    if "memoria" in data:
        values["memoria"] = {
            **base.memoria,
            **_per_pool(data["memoria"], "[limites.memoria]", _memory),
        }
    return LimitesConfig(**{**base.__dict__, **values})


def _repeticao(raw: Any) -> RepeticaoConfig:
    data = _table(raw, "[repeticao]", {"ativa", "apos", "max", "categorias"})
    base = RepeticaoConfig()
    apos = base.apos
    if "apos" in data:
        try:
            apos = parse_systemd_timespan(_text(data["apos"], "repeticao.apos"))
        except ValueError as error:
            raise _fail("repeticao.apos", str(error)) from None
    categorias = base.categorias
    if "categorias" in data:
        value = data["categorias"]
        if not isinstance(value, list) or not all(isinstance(c, str) for c in value):
            raise _fail(
                "repeticao.categorias", f"deve ser lista de textos, veio {value!r}"
            )
        for name in value:
            if name not in FAILURE_CATEGORIES:
                close = difflib.get_close_matches(name, FAILURE_CATEGORIES, n=1)
                hint = f"; você quis dizer {close[0]!r}?" if close else ""
                raise _fail(
                    "repeticao.categorias", f"categoria desconhecida {name!r}{hint}"
                )
        categorias = tuple(value)
    return RepeticaoConfig(
        ativa=_bool(data["ativa"], "repeticao.ativa")
        if "ativa" in data
        else base.ativa,
        apos=apos,
        max=_int(data["max"], "repeticao.max", 0) if "max" in data else base.max,
        categorias=categorias,
    )


def _replica(raw: Any) -> ReplicaConfig:
    data = _table(raw, "[replica]", {"destino"})
    if "destino" not in data:
        return ReplicaConfig()
    destino = _text(data["destino"], "replica.destino")
    if not _REMOTE_RE.match(destino):
        raise _fail(
            "replica.destino", f"deve ter a forma remoto:caminho, veio {destino!r}"
        )
    return ReplicaConfig(destino=destino)


def _build(raw: Any, where: str) -> BuildConfig:
    data = _table(
        raw,
        f"[{where}]",
        {"workers", "memoria", "threads", "perfil", "manter_acordado"},
    )
    return BuildConfig(
        workers=_int(data["workers"], f"{where}.workers", 1)
        if "workers" in data
        else None,
        memoria=_size(data["memoria"], f"{where}.memoria")
        if "memoria" in data
        else None,
        threads=_int(data["threads"], f"{where}.threads", 1)
        if "threads" in data
        else None,
        perfil=_text(data["perfil"], f"{where}.perfil") if "perfil" in data else None,
        manter_acordado=(
            _bool(data["manter_acordado"], f"{where}.manter_acordado")
            if "manter_acordado" in data
            else False
        ),
    )


def _ambiente(raw: Any, where: str) -> dict[str, str]:
    if not isinstance(raw, dict):
        raise _fail(where, f"deve ser uma tabela, veio {raw!r}")
    for name, value in raw.items():
        if not _ENV_NAME_RE.match(name):
            raise _fail(
                where, f"nome de variável inválido {name!r} (use MAIÚSCULAS e _)"
            )
        if any(marker in name for marker in _SECRET_MARKERS):
            raise _fail(
                where, f"{name!r} parece segredo; segredo não mora no runner.toml"
            )
        if not isinstance(value, str):
            raise _fail(f"{where}.{name}", f"deve ser texto, veio {value!r}")
    return dict(raw)


_SOURCE_KEYS = {
    "papel", "ligada", "horario", "timeout", "plano", "ambiente", "pool", "pacote",
    "aceite_restricao", "ca_bundle", "build",
}  # fmt: skip


def _source(
    source_id: str,
    raw: Any,
    known: Collection[str] | None,
    restricted: Collection[str],
    calendar_check: Callable[[str], str | None] | None,
) -> SourceConfig:
    where = f"fontes.{source_id}"
    if not _SOURCE_ID_RE.match(source_id):
        raise _fail(f"[{where}]", "o id deve casar com ^[a-z0-9][a-z0-9-]*$")
    data = _table(raw, f"[{where}]", _SOURCE_KEYS)
    pacote = None
    if "pacote" in data:
        pacote = _text(data["pacote"], f"{where}.pacote")
        if not _PACKAGE_RE.match(pacote):
            raise _fail(f"{where}.pacote", f"nome de distribuição inválido {pacote!r}")
    ligada = _bool(data["ligada"], f"{where}.ligada") if "ligada" in data else True
    if ligada and known is not None and source_id not in known and pacote is None:
        close = difflib.get_close_matches(source_id, list(known), n=1)
        hint = f"; você quis dizer {close[0]!r}?" if close else ""
        raise _fail(f"[{where}]", f"fonte desconhecida e sem 'pacote'{hint}")
    papel = data.get("papel")
    if (
        not isinstance(papel, list)
        or not papel
        or not all(isinstance(p, str) for p in papel)
    ):
        raise _fail(
            f"{where}.papel",
            f"deve ser lista não vazia de coletar/converter, veio {papel!r}",
        )
    for role in papel:
        _enum(role, f"{where}.papel", ROLES)
    if len(set(papel)) != len(papel):
        raise _fail(f"{where}.papel", f"papel repetido em {papel!r}")
    horario = None
    if "horario" in data:
        try:
            horario = parse_on_calendar(_text(data["horario"], f"{where}.horario"))
        except ValueError as error:
            raise _fail(f"{where}.horario", str(error)) from None
        problem = calendar_check(horario) if calendar_check else None
        if problem:
            raise _fail(f"{where}.horario", problem)
    pool = None
    if "pool" in data:
        pool = _enum(data["pool"], f"{where}.pool", POOLS)
    ca_bundle = None
    if "ca_bundle" in data:
        ca_bundle = _expand_path(data["ca_bundle"], f"{where}.ca_bundle")
        if not ca_bundle.is_file() or not os.access(ca_bundle, os.R_OK):
            raise _fail(
                f"{where}.ca_bundle", f"{str(ca_bundle)!r} não é um arquivo legível"
            )
    aceite = (
        _bool(data["aceite_restricao"], f"{where}.aceite_restricao")
        if "aceite_restricao" in data
        else False
    )
    if ligada and source_id in restricted and not aceite:
        raise _fail(
            f"{where}.aceite_restricao",
            "a fonte tem redistribuição restrita; declare aceite_restricao = true",
        )
    return SourceConfig(
        id=source_id,
        papel=tuple(papel),
        ligada=ligada,
        horario=horario,
        timeout_definido="timeout" in data,
        timeout=_duration(data["timeout"], f"{where}.timeout")
        if "timeout" in data
        else None,
        plano=_enum(data.get("plano", "auto"), f"{where}.plano", PLAN_MODES),
        ambiente=_ambiente(data["ambiente"], f"{where}.ambiente")
        if "ambiente" in data
        else {},
        pool=pool,
        pacote=pacote,
        aceite_restricao=aceite,
        ca_bundle=ca_bundle,
        build=_build(data["build"], f"{where}.build")
        if "build" in data
        else BuildConfig(),
    )


def systemd_calendar_check(text: str) -> str | None:
    """Pergunta ao ``systemd-analyze calendar`` (só leitura); ``None`` se vale."""
    exe = shutil.which("systemd-analyze")
    if exe is None:
        return None
    try:
        done = subprocess.run(
            [exe, "calendar", text],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if done.returncode != 0:
        detail = (done.stderr or done.stdout).strip().splitlines()
        reason = detail[0] if detail else "sem detalhe"
        return f"o systemd recusou o horário {text!r}: {reason}"
    return None


_TOP_KEYS = {
    "versao",
    "host",
    "dados",
    "indice",
    "ledger",
    "limites",
    "repeticao",
    "replica",
    "fontes",
}


def parse_config(
    data: Mapping[str, Any],
    *,
    known_sources: Collection[str] | None = None,
    restricted_sources: Collection[str] = (),
    calendar_check: Callable[[str], str | None] | None = None,
) -> RunnerConfig:
    """Valida um dicionário (o conteúdo do TOML) e devolve a configuração.

    ``known_sources`` são os ids da tabela de fontes (fonte fora dela exige
    ``pacote``); ``restricted_sources`` são as de redistribuição restrita, que exigem
    ``aceite_restricao``. ``calendar_check`` confere o ``horario`` fora do subconjunto
    próprio (em geral, :func:`systemd_calendar_check`).
    """
    top = _table(dict(data), "runner.toml", _TOP_KEYS)
    if "versao" not in top:
        raise _fail("versao", "é obrigatória (use versao = 1)")
    versao = top["versao"]
    if isinstance(versao, bool) or not isinstance(versao, int) or versao < 1:
        raise _fail("versao", f"deve ser o inteiro 1, veio {versao!r}")
    if versao > 1:
        raise _fail(
            "versao", "arquivo escrito por versão mais nova do runner; atualize"
        )
    warnings: list[str] = []
    host = _host(top.get("host", {}))
    if not host.id_explicit:
        warnings.append(
            f"[Aviso] host.id ausente; usando {UNSET_HOST_ID} (rode o setup)"
        )
    sources_raw = top.get("fontes", {})
    if not isinstance(sources_raw, dict):
        raise _fail("[fontes]", f"deve ser uma tabela, veio {sources_raw!r}")
    return RunnerConfig(
        versao=versao,
        host=host,
        dados=_dados(top.get("dados", {})),
        indice=_indice(top.get("indice", {})),
        ledger=_ledger(top.get("ledger", {})),
        limites=_limites(top.get("limites", {}), warnings),
        repeticao=_repeticao(top.get("repeticao", {})),
        replica=_replica(top.get("replica", {})),
        fontes={
            sid: _source(sid, raw, known_sources, restricted_sources, calendar_check)
            for sid, raw in sources_raw.items()
        },
        warnings=tuple(warnings),
    )


def load_config(
    path: str | os.PathLike[str] | None = None,
    *,
    known_sources: Collection[str] | None = None,
    restricted_sources: Collection[str] = (),
    systemd_check: bool = True,
) -> RunnerConfig:
    """Lê e valida o ``runner.toml``.

    Sem ``path``, vale ``QUANTILICA_RUNNER_CONFIG`` ou o caminho padrão.
    """
    target = Path(path) if path is not None else default_config_path()
    try:
        with open(target, "rb") as handle:
            data = tomllib.load(handle)
    except FileNotFoundError:
        raise ConfigError(f"{target}: arquivo de configuração não encontrado") from None
    except tomllib.TOMLDecodeError as error:
        raise ConfigError(f"{target}: TOML inválido: {error}") from None
    except OSError as error:
        raise ConfigError(f"{target}: não foi possível ler: {error}") from None
    return parse_config(
        data,
        known_sources=known_sources,
        restricted_sources=restricted_sources,
        calendar_check=systemd_calendar_check if systemd_check else None,
    )


# --- Gravação ------------------------------------------------------------------


def _toml_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_toml_value(v) for v in value) + "]"
    if isinstance(value, dict):
        return (
            "{ "
            + ", ".join(f"{_toml_key(k)} = {_toml_value(v)}" for k, v in value.items())
            + " }"
            if value
            else "{ }"
        )
    return f'"{_escape_toml(str(value))}"'


_TOML_ESCAPES = {
    "\\": "\\\\", '"': '\\"', "\n": "\\n", "\r": "\\r", "\t": "\\t",
    "\b": "\\b", "\f": "\\f",
}  # fmt: skip


def _escape_toml(text: str) -> str:
    """Escapa o que um texto básico do TOML não aceita cru (controles inclusive)."""
    out: list[str] = []
    for char in text:
        if char in _TOML_ESCAPES:
            out.append(_TOML_ESCAPES[char])
        elif ord(char) < 0x20 or ord(char) == 0x7F:
            out.append(f"\\u{ord(char):04x}")
        else:
            out.append(char)
    return "".join(out)


def _toml_key(key: str) -> str:
    return key if re.fullmatch(r"[A-Za-z0-9_-]+", key) else _toml_value(key)


def _duration_text(seconds: float | None) -> str:
    return "0" if seconds is None else format_duration(seconds)


def dump_config(cfg: RunnerConfig) -> str:
    """Texto TOML da configuração, com todos os valores explícitos."""
    lim = cfg.limites
    lines: list[str] = [f"versao = {cfg.versao}", "", "[host]"]
    if cfg.host.id_explicit:
        lines.append(f"id = {_toml_value(cfg.host.id)}")
    if cfg.host.fuso:
        lines.append(f"fuso = {_toml_value(cfg.host.fuso)}")
    lines += [
        "",
        "[dados]",
        f"pasta = {_toml_value(str(cfg.dados.pasta))}",
        f"bruto = {_toml_value(str(cfg.dados.bruto))}",
        f"trabalho = {_toml_value(str(cfg.dados.trabalho))}",
        f"lake = {_toml_value(str(cfg.dados.lake))}",
        f"recurso_deposito = {_toml_value(cfg.dados.recurso_deposito)}",
        "",
        "[indice]",
        f"quantilica = {_toml_value(cfg.indice.quantilica)}",
        f"base = {_toml_value(cfg.indice.base)}",
    ]
    if cfg.indice.python:
        lines.append(f"python = {_toml_value(cfg.indice.python)}")
    lines += [
        "",
        "[ledger]",
        f"modo = {_toml_value(cfg.ledger.modo)}",
        "",
        "[limites]",
        f"timeout = {_toml_value(_duration_text(lim.timeout))}",
        f"timeout_build = {_toml_value(_duration_text(lim.timeout_build))}",
        f"disco_aviso = {_toml_value(format_size(lim.disco_aviso))}",
        f"disco_pausa = {_toml_value(format_size(lim.disco_pausa))}",
        f"disco_retomada = {_toml_value(format_size(lim.disco_retomada))}",
        f"disco_intervalo = {_toml_value(_duration_text(lim.disco_intervalo))}",
        f"disco_pausa_max = {_toml_value(_duration_text(lim.disco_pausa_max))}",
        f"apaga_local = {_toml_value(lim.apaga_local)}",
        "",
        "[limites.slots]",
        *(f"{pool} = {lim.slots[pool]}" for pool in POOLS),
        "",
        "[limites.espera]",
        *(
            f"{pool} = {_toml_value(_duration_text(lim.espera[pool]))}"
            for pool in POOLS
        ),
        "",
        "[limites.memoria]",
        *(
            f"{pool} = {_toml_value(m if isinstance(m, str) else format_size(m))}"
            for pool in POOLS
            for m in [lim.memoria[pool]]
        ),
        "",
        "[repeticao]",
        f"ativa = {_toml_value(cfg.repeticao.ativa)}",
        f"apos = {_toml_value(cfg.repeticao.apos)}",
        f"max = {cfg.repeticao.max}",
        f"categorias = {_toml_value(cfg.repeticao.categorias)}",
    ]
    if cfg.replica.destino:
        lines += ["", "[replica]", f"destino = {_toml_value(cfg.replica.destino)}"]
    for sid, src in sorted(cfg.fontes.items()):
        lines += [
            "",
            f"[fontes.{sid}]",
            f"papel = {_toml_value(src.papel)}",
            f"ligada = {_toml_value(src.ligada)}",
        ]
        if src.horario:
            lines.append(f"horario = {_toml_value(src.horario)}")
        if src.timeout_definido:
            lines.append(f"timeout = {_toml_value(_duration_text(src.timeout))}")
        lines.append(f"plano = {_toml_value(src.plano)}")
        lines.append(f"ambiente = {_toml_value(src.ambiente)}")
        if src.pool:
            lines.append(f"pool = {_toml_value(src.pool)}")
        if src.pacote:
            lines.append(f"pacote = {_toml_value(src.pacote)}")
        if src.aceite_restricao:
            lines.append("aceite_restricao = true")
        if src.ca_bundle:
            lines.append(f"ca_bundle = {_toml_value(str(src.ca_bundle))}")
        build = src.build
        if build != BuildConfig():
            lines += ["", f"[fontes.{sid}.build]"]
            if build.workers is not None:
                lines.append(f"workers = {build.workers}")
            if build.memoria is not None:
                lines.append(f"memoria = {_toml_value(format_size(build.memoria))}")
            if build.threads is not None:
                lines.append(f"threads = {build.threads}")
            if build.perfil is not None:
                lines.append(f"perfil = {_toml_value(build.perfil)}")
            lines.append(f"manter_acordado = {_toml_value(build.manter_acordado)}")
    return "\n".join(lines) + "\n"
