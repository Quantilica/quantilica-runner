"""Geração dos arquivos de unidade do systemd do usuário.

O módulo só escreve arquivos numa pasta dada, de forma idempotente, e calcula os
limites de cada fonte (:func:`unit_properties`). Nada aqui habilita, inicia, para ou
altera unidade: o ``LEIAME-unidades.txt`` gerado traz os comandos para o usuário.
"""

from __future__ import annotations

import hashlib
import math
import os
import re
import tempfile
from collections.abc import Callable, Mapping
from pathlib import Path

from quantilica.runner.config import (
    _ENV_NAME_RE,
    _SECRET_MARKERS,
    ConfigError,
    RunnerConfig,
    SourceConfig,
    default_config_path,
)
from quantilica.runner.durations import parse_size
from quantilica.runner.run.exitcodes import SUCCESS_EXIT_STATUS
from quantilica.runner.sources import load_sources, restricted_sources

#: Primeira linha de todo arquivo gerado; só arquivo com ela é removido ou refeito.
HEADER = "# gerado por quantilica runner"
#: Nome da unidade modelo e prefixo dos arquivos por fonte.
TEMPLATE = "quantilica-runner@.service"
README = "LEIAME-unidades.txt"
LIMITS_FILE = "limites.conf"

#: Prazo para esvaziar o stream do ingest depois do sync, em segundos.
STREAM_DRAIN_SECONDS = 600
#: Margem para o fim da rodada (resumo, histórico, soltar travas), em segundos.
END_MARGIN_SECONDS = 1800
#: Prazo entre ``SIGTERM`` e ``SIGKILL`` ao parar a unidade, em segundos.
STOP_TIMEOUT_SECONDS = 600

#: Margem somada a ``workers x memória`` na conversão.
BUILD_MEMORY_MARGIN = 2 * 2**30
#: Fração da memória da máquina que o ``MemoryMax`` não pode passar.
MEMORY_CEILING = 0.9
#: Fração da memória da máquina repartida entre os pools pesados no modo ``auto``.
AUTO_MEMORY_SHARE = 0.75
#: Piso do ``MemoryMax`` calculado no modo ``auto``.
AUTO_MEMORY_FLOOR = 2**30
_MIB = 2**20

#: Perfis do ``lake_build``: workers e memória por worker, em bytes.
BUILD_PROFILES: Mapping[str, tuple[int, int]] = {
    "batch": (6, parse_size("14GB")),
    "monolithic": (1, parse_size("64GB")),
}
#: Nomes antigos de perfil, aceitos pelo ``lake_build``.
BUILD_PROFILE_ALIASES: Mapping[str, str] = {
    "96gb-batch": "batch",
    "96gb-monolithic": "monolithic",
}

#: Propriedades que não dependem da fonte.
FIXED_PROPERTIES: Mapping[str, str] = {
    "TimeoutStopSec": str(STOP_TIMEOUT_SECONDS),
    "KillMode": "control-group",
    "KillSignal": "SIGTERM",
    "OOMPolicy": "continue",
    "SuccessExitStatus": " ".join(str(int(code)) for code in SUCCESS_EXIT_STATUS),
}

_DEFAULT_POOL = "network-light"
_CALENDAR_DAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")


def read_meminfo(path: str | os.PathLike[str] = "/proc/meminfo") -> int:
    """``MemTotal`` da máquina, em bytes."""
    with open(path, encoding="ascii") as handle:
        for line in handle:
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) * 1024
    raise ConfigError(f"MemTotal ausente em {os.fspath(path)}")


# --- Horário padrão ------------------------------------------------------------


def default_schedule(host_id: str, source_id: str, cadence: str | None) -> str:
    """``OnCalendar`` derivado da cadência e do ``host.id``.

    Hora entre 02 e 05 e minuto tirados de ``sha256(host.id + fonte)``: estável entre
    execuções e distinto entre instalações. Cadência desconhecida vale diária.
    """
    digest = hashlib.sha256((host_id + source_id).encode("utf-8")).hexdigest()
    number = int(digest[:8], 16)
    hour = 2 + number % 4
    minute = (number // 4) % 60
    spread = number // 240
    clock = f"{hour:02d}:{minute:02d}:00"
    if cadence == "weekly":
        return f"{_CALENDAR_DAYS[spread % 7]} *-*-* {clock}"
    if cadence == "weekdays":
        return f"Mon..Fri *-*-* {clock}"
    if cadence in ("monthly", "quarterly", "yearly"):
        return f"*-*-{spread % 28 + 1:02d} {clock}"
    return f"*-*-* {clock}"


def on_calendar(cfg: RunnerConfig, source_id: str) -> str:
    """Valor de ``OnCalendar`` da fonte, com o sufixo de fuso se houver."""
    source = cfg.fontes[source_id]
    base = source.horario
    if base is None:
        fact = load_sources().get(source_id)
        base = default_schedule(
            cfg.host.id, source_id, fact.cadencia if fact is not None else None
        )
    return f"{base} {cfg.host.fuso}" if cfg.host.fuso else base


# --- Memória e tempo -----------------------------------------------------------


def _pool_of(source: SourceConfig) -> str:
    if source.pool is not None:
        return source.pool
    fact = load_sources().get(source.id)
    return fact.pool if fact is not None else _DEFAULT_POOL


def _pool_memory(cfg: RunnerConfig, pool: str, total: int) -> int:
    value = cfg.limites.memoria.get(pool, "auto")
    if value != "auto":
        return int(value)
    slots = cfg.limites.slots["heavy-io"] + cfg.limites.slots["cpu-analysis"]
    share = int(total * AUTO_MEMORY_SHARE / slots) // _MIB * _MIB
    return max(share, AUTO_MEMORY_FLOOR)


def _build_memory(
    source: SourceConfig, cpus: Callable[[], int | None]
) -> tuple[int, int] | None:
    """``(workers, memória por worker)`` da conversão, ou ``None`` se não se sabe."""
    build = source.build
    profile = None
    if build.perfil is not None:
        name = BUILD_PROFILE_ALIASES.get(build.perfil, build.perfil)
        profile = BUILD_PROFILES.get(name)
    memory = build.memoria if build.memoria is not None else None
    if memory is None and profile is not None:
        memory = profile[1]
    if memory is None:
        return None
    workers = build.workers
    if workers is None and profile is not None:
        workers = profile[0]
    if workers is None:
        workers = max(1, min(4, (cpus() or 2) // 2))
    return workers, memory


def default_build_limits(
    cfg: RunnerConfig,
    source: SourceConfig,
    total: int,
    cpus: Callable[[], int | None],
) -> tuple[int, int] | None:
    """``(workers, memória por tarefa)`` quando a fonte converte sem memória nem perfil.

    Sem teto por tarefa, cada worker da conversão usaria quase toda a memória visível
    e a soma passaria do ``MemoryMax`` da unidade. Aqui a memória do pool, já sem a
    margem, é dividida entre os workers.
    """
    build = source.build
    if "converter" not in source.papel or build.memoria is not None:
        return None
    if build.perfil is not None:
        return None
    workers = build.workers or max(1, min(4, (cpus() or 2) // 2))
    ceiling = int(total * MEMORY_CEILING)
    budget = min(_pool_memory(cfg, _pool_of(source), total), ceiling)
    usable = max(budget - BUILD_MEMORY_MARGIN, budget // 2)
    per_worker = max(usable // workers, _MIB)
    return workers, per_worker // _MIB * _MIB


def _memory_max(
    cfg: RunnerConfig,
    source: SourceConfig,
    total: int,
    cpus: Callable[[], int | None],
) -> int:
    value = _pool_memory(cfg, _pool_of(source), total)
    build = _build_memory(source, cpus) if "converter" in source.papel else None
    if build is not None:
        workers, per_worker = build
        value = max(value, workers * per_worker + BUILD_MEMORY_MARGIN)
    ceiling = int(total * MEMORY_CEILING)
    if value > ceiling:
        raise ConfigError(
            f"fontes.{source.id}: MemoryMax de {value} bytes passa de "
            f"{int(MEMORY_CEILING * 100)}% da memória da máquina ({total} bytes); "
            f"baixe fontes.{source.id}.build.workers ou build.memoria, ou os "
            "limites de memória do pool"
        )
    return value


def timeout_start_seconds(cfg: RunnerConfig, source: SourceConfig) -> int | None:
    """``TimeoutStartSec`` em segundos, ou ``None`` para ``infinity``.

    Soma tudo o que a rodada pode esperar: fila do slot de coleta, o ``timeout`` da
    fonte, o dobro de ``disco_pausa_max`` (a espera por disco na largada e a cota de
    pausas do vigia durante a coleta), a drenagem do stream e a margem do fim; para a
    fonte que converte, também a fila do slot de conversão e o ``timeout_build``.
    Qualquer parcela sem limite torna a soma infinita.
    """
    total = float(END_MARGIN_SECONDS)
    if "coletar" in source.papel:
        timeout = cfg.source_timeout(source.id)
        if timeout is None:
            return None
        total += (
            cfg.limites.espera[_pool_of(source)]
            + 2 * cfg.limites.disco_pausa_max
            + timeout
            + STREAM_DRAIN_SECONDS
        )
    if "converter" in source.papel:
        if cfg.limites.timeout_build is None:
            return None
        total += cfg.limites.espera["cpu-analysis"] + cfg.limites.timeout_build
    return math.ceil(total)


def _source(cfg: RunnerConfig, source_id: str) -> SourceConfig:
    try:
        return cfg.fontes[source_id]
    except KeyError:
        raise ConfigError(f"fonte {source_id!r} não está no runner.toml") from None


def unit_properties(
    cfg: RunnerConfig,
    source_id: str,
    *,
    meminfo: Callable[[], int] = read_meminfo,
    cpus: Callable[[], int | None] = os.cpu_count,
) -> dict[str, str]:
    """Propriedades de unidade da fonte: as do ``limites.conf`` e as fixas.

    É a mesma função que escreve o arquivo e que alimenta a unidade transitória da
    repetição, para que ela nunca rode sem o limite de memória. ``ConfigError`` se o
    ``MemoryMax`` passa do teto da máquina.
    """
    source = _source(cfg, source_id)
    seconds = timeout_start_seconds(cfg, source)
    properties = {
        "MemoryMax": str(_memory_max(cfg, source, meminfo(), cpus)),
        "TimeoutStartSec": "infinity" if seconds is None else str(seconds),
    }
    properties.update(FIXED_PROPERTIES)
    return properties


# --- Texto dos arquivos --------------------------------------------------------


def _escape(text: str) -> str:
    """Escapa ``%`` (especificadores) e ``$`` (variáveis) para o systemd."""
    return text.replace("%", "%%").replace("$", "$$")


def _quote(text: str) -> str:
    """Um argumento de ``ExecStart``: entre aspas se tem espaço, aspa ou barra."""
    text = _escape(text)
    if not text or re.search(r'[\s"\'\\]', text):
        return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return text


def _quote_assignment(text: str) -> str:
    """``Environment=`` aceita a atribuição inteira entre aspas."""
    if re.search(r'[\s"\'\\]', text):
        return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return text


def _check_text(value: str, where: str) -> None:
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ConfigError(f"{where}: caracter de controle não cabe numa unidade")


def template_text(executable: Path, config_path: Path) -> str:
    """Unidade modelo, uma por instalação."""
    _check_text(os.fspath(executable), "executável")
    _check_text(os.fspath(config_path), "arquivo de configuração")
    fixed = FIXED_PROPERTIES
    lines = [
        HEADER,
        "[Unit]",
        "Description=Quantilica runner: %i",
        "",
        "[Service]",
        "Type=oneshot",
        f"ExecStart={_quote(os.fspath(executable))} runner run %i",
        "Environment="
        + _quote_assignment(
            f"QUANTILICA_RUNNER_CONFIG={_escape(os.fspath(config_path))}"
        ),
        "Environment=LANG=C.UTF-8",
        f"TimeoutStopSec={fixed['TimeoutStopSec']}",
        f"KillMode={fixed['KillMode']}",
        f"KillSignal={fixed['KillSignal']}",
        "SendSIGKILL=yes",
        f"OOMPolicy={fixed['OOMPolicy']}",
        f"SuccessExitStatus={fixed['SuccessExitStatus']}",
        "SyslogIdentifier=quantilica-runner",
        "",
    ]
    return "\n".join(lines)


def timer_text(cfg: RunnerConfig, source_id: str) -> str:
    """Timer da fonte; o espalhamento já está no ``horario``."""
    calendar = on_calendar(cfg, source_id)
    _check_text(calendar, f"fontes.{source_id}.horario")
    return "\n".join(
        [
            HEADER,
            "[Unit]",
            f"Description=Quantilica runner, horário de {source_id}",
            "",
            "[Timer]",
            f"OnCalendar={calendar}",
            "Persistent=true",
            "AccuracySec=1min",
            "RandomizedDelaySec=0",
            f"Unit=quantilica-runner@{source_id}.service",
            "",
            "[Install]",
            "WantedBy=timers.target",
            "",
        ]
    )


def _check_environment(source: SourceConfig) -> None:
    for name, value in source.ambiente.items():
        where = f"fontes.{source.id}.ambiente.{name}"
        if not _ENV_NAME_RE.match(name):
            raise ConfigError(f"{where}: nome de variável inválido")
        if any(marker in name for marker in _SECRET_MARKERS):
            raise ConfigError(
                f"{where}: segredo não entra em unidade; use o ambiente do usuário"
            )
        _check_text(value, where)


def limits_text(
    cfg: RunnerConfig,
    source_id: str,
    *,
    meminfo: Callable[[], int] = read_meminfo,
    cpus: Callable[[], int | None] = os.cpu_count,
) -> str:
    """``limites.conf`` da fonte: ``MemoryMax``, ``TimeoutStartSec`` e ambiente."""
    source = _source(cfg, source_id)
    _check_environment(source)
    properties = unit_properties(cfg, source_id, meminfo=meminfo, cpus=cpus)
    lines = [
        HEADER,
        "[Service]",
        f"MemoryMax={properties['MemoryMax']}",
        f"TimeoutStartSec={properties['TimeoutStartSec']}",
    ]
    for name in sorted(source.ambiente):
        lines.append(
            "Environment="
            + _quote_assignment(f"{name}={_escape(source.ambiente[name])}")
        )
    lines.append("")
    return "\n".join(lines)


def readme_text(sources: list[str]) -> str:
    """Comandos de ativação, para o usuário rodar; o pacote não os executa."""
    timers = " ".join(f"quantilica-runner@{s}.timer" for s in sources)
    lines = [
        HEADER,
        "Unidades do runner para o systemd do usuário.",
        "",
        "1. Copie ou ligue os arquivos desta pasta em ~/.config/systemd/user/",
        "   (o modelo, os timers e as pastas *.service.d).",
        "",
        "2. Recarregue e habilite os timers:",
        "",
        "   systemctl --user daemon-reload",
    ]
    if timers:
        lines.append(f"   systemctl --user enable --now {timers}")
    lines += [
        "",
        "3. Para o timer rodar sem sessão aberta (uma vez):",
        "",
        "   loginctl enable-linger",
        "",
        "Nada disso é executado pelo runner.",
        "",
    ]
    return "\n".join(lines)


# --- Escrita -------------------------------------------------------------------


def _write_atomic(path: Path, text: str) -> None:
    """Grava por substituição atômica; não toca o arquivo se o texto é o mesmo."""
    try:
        if path.read_text(encoding="utf-8") == text:
            return
    except FileNotFoundError:
        pass
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.chmod(name, 0o644)
        os.replace(name, path)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise


def _generated(path: Path) -> bool:
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.readline().rstrip("\n") == HEADER
    except (OSError, UnicodeDecodeError):
        return False


_STALE_TIMER = re.compile(r"^quantilica-runner@(?P<id>[a-z0-9][a-z0-9-]*)\.timer$")
_STALE_DIR = re.compile(r"^quantilica-runner@(?P<id>[a-z0-9][a-z0-9-]*)\.service\.d$")


def _remove_stale(dest: Path, keep: set[str]) -> None:
    """Tira timers e limites de fonte que saiu da configuração, se gerados aqui."""
    for entry in sorted(dest.iterdir()):
        timer = _STALE_TIMER.match(entry.name)
        if timer and timer["id"] not in keep:
            if entry.is_file() and _generated(entry):
                entry.unlink()
            continue
        folder = _STALE_DIR.match(entry.name)
        if folder and folder["id"] not in keep and entry.is_dir():
            limits = entry / LIMITS_FILE
            if limits.is_file() and _generated(limits):
                limits.unlink()
                try:
                    entry.rmdir()
                except OSError:
                    pass  # há outros arquivos que não são nossos


def enabled_sources(cfg: RunnerConfig) -> list[str]:
    """Fontes ligadas, em ordem."""
    return sorted(i for i, s in cfg.fontes.items() if s.ligada)


def generate_units(
    cfg: RunnerConfig,
    dest: Path,
    *,
    executable: Path,
    config_path: Path | None = None,
    meminfo: Callable[[], int] = read_meminfo,
    cpus: Callable[[], int | None] = os.cpu_count,
) -> list[Path]:
    """Escreve as unidades em ``dest`` e devolve os arquivos que valem agora.

    Idempotente (substituição atômica, sem reescrever o que não mudou). Remove só o
    que tem o cabeçalho de gerado e deixou de valer. Nunca chama o ``systemctl``.
    ``config_path`` é o arquivo que a unidade passa ao ``run``; o padrão é o do
    usuário.
    """
    sources = enabled_sources(cfg)
    restricted = restricted_sources()
    for sid in sources:
        if sid in restricted and not cfg.fontes[sid].aceite_restricao:
            raise ConfigError(
                f"fontes.{sid}.aceite_restricao: a fonte tem redistribuição "
                "restrita; declare aceite_restricao = true"
            )
    # Tudo é calculado antes de escrever: erro de configuração não deixa meia pasta.
    config_file = config_path if config_path is not None else default_config_path()
    texts: dict[Path, str] = {dest / TEMPLATE: template_text(executable, config_file)}
    for sid in sources:
        texts[dest / f"quantilica-runner@{sid}.timer"] = timer_text(cfg, sid)
        texts[dest / f"quantilica-runner@{sid}.service.d" / LIMITS_FILE] = limits_text(
            cfg, sid, meminfo=meminfo, cpus=cpus
        )
    texts[dest / README] = readme_text(sources)
    dest.mkdir(parents=True, exist_ok=True)
    for path, text in texts.items():
        if path.exists() and not _generated(path):
            raise ConfigError(
                f"{os.fspath(path)} existe e não foi gerado pelo runner; "
                "não vou sobrescrever"
            )
        _write_atomic(path, text)
    _remove_stale(dest, set(sources))
    return list(texts)
