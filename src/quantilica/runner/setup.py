"""``quantilica runner setup``: pré-requisitos, perguntas, configuração e geração.

O ``setup`` é a primeira coisa que se roda numa máquina. Com tudo dado por opção ele
não pergunta nada; com terminal, pergunta só o que falta; sem terminal e com resposta
faltando, sai com 20 listando o que falta. Nunca regrava um ``runner.toml`` existente
sem ``sobrescrever``.

Duas garantias que os testes conferem:

- **não abre o ledger.** O banco nasce na primeira rodada da geração; este módulo só
  cria a pasta dele;
- **não habilita nada no systemd.** As unidades são escritas numa pasta e os comandos
  que o usuário roda para ativá-las são apenas impressos. A única chamada ao
  ``systemctl`` é a conferência de leitura ``--user show-environment``.

Tudo o que toca o mundo (``which``, comandos de leitura, espaço livre, terminal, a
primeira geração) entra por :class:`SetupServices`, para os testes trocarem.
"""

from __future__ import annotations

import os
import re
import secrets
import shutil
import subprocess
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from quantilica.runner.config import (
    ConfigError,
    RunnerConfig,
    default_config_path,
    dump_config,
    load_config,
    parse_config,
)
from quantilica.runner.costs import Cost, cost_of
from quantilica.runner.disk import free_bytes
from quantilica.runner.durations import format_duration, format_size
from quantilica.runner.paths import (
    Folders,
    ensure_folders,
    probe_hardlink,
    probe_source_links,
)
from quantilica.runner.sources import (
    known_sources,
    personal_data_sources,
    resolve_source,
    restricted_sources,
)

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2
EXIT_NEEDS_ANSWER = 20

SEVEN_ZIP = ("7z", "7zz", "7za")
READONLY_SECONDS = 15.0
MIN_UV = (0, 9, 0)
DEFAULT_DATA_FOLDER = "~/.local/share/quantilica"
ALL_ROLES = ("coletar", "converter")
_UV_VERSION = re.compile(r"(\d+)\.(\d+)\.(\d+)")

#: Resultado de um comando de leitura: código de saída e saída padrão.
Readonly = Callable[[Sequence[str]], tuple[int, str]]


def run_readonly(command: Sequence[str]) -> tuple[int, str]:
    """Roda um comando que só lê; falha ao executar vira código 127."""
    try:
        done = subprocess.run(
            list(command),
            capture_output=True,
            text=True,
            timeout=READONLY_SECONDS,
            check=False,
            stdin=subprocess.DEVNULL,
        )
    except (OSError, subprocess.SubprocessError):
        return 127, ""
    return done.returncode, done.stdout


def read_meminfo_total() -> int:
    """Memória total da máquina em bytes; 0 se não foi possível ler."""
    try:
        with open("/proc/meminfo", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return 0


@dataclass
class SetupOptions:
    """O que a linha de comando deu."""

    pasta: str | None = None
    fontes: list[str] = field(default_factory=list)
    #: ``fonte=papel1,papel2``.
    papeis: list[str] = field(default_factory=list)
    aceitas: list[str] = field(default_factory=list)
    indice_quantilica: str | None = None
    indice_base: str | None = None
    python: str | None = None
    sem_geracao: bool = False
    sem_unidades: bool = False
    unidades_dir: Path | None = None
    sobrescrever: bool = False
    sim: bool = False
    config_path: Path | None = None


@dataclass
class SetupServices:
    """Tudo o que toca o mundo e pode ser trocado por quem testa."""

    which: Callable[[str], str | None] = shutil.which
    run_readonly: Readonly = run_readonly
    free_bytes: Callable[[Path], int | None] = free_bytes
    cpu_count: Callable[[], int | None] = os.cpu_count
    memory_total: Callable[[], int] = read_meminfo_total
    environ: Mapping[str, str] = field(default_factory=lambda: dict(os.environ))
    out: Callable[[str], None] = print
    #: ``None`` quando não há terminal. Recebe a pergunta e o padrão.
    ask: Callable[[str, str], str] | None = None
    new_host_id: Callable[[], str] = lambda: secrets.token_hex(4)
    #: Monta a primeira geração: recebe a configuração e devolve ``(código, mensagem)``.
    update: Callable[[RunnerConfig], tuple[int, str]] | None = None


@dataclass(frozen=True)
class SetupOutcome:
    exit_code: int
    message: str = ""


@dataclass(frozen=True)
class Prerequisite:
    name: str
    ok: bool
    detail: str
    #: Falha que impede o setup; senão é só aviso.
    required: bool = True


@dataclass
class _Answers:
    pasta: str | None
    fontes: list[str]
    papeis: dict[str, tuple[str, ...]]
    aceitas: set[str]
    asked: bool = False


class _Stop(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


# --- pré-requisitos ---------------------------------------------------------------


def parse_uv_version(text: str) -> tuple[int, int, int] | None:
    found = _UV_VERSION.search(text)
    if found is None:
        return None
    return int(found.group(1)), int(found.group(2)), int(found.group(3))


def check_prerequisites(
    services: SetupServices, *, units: bool, replica: bool
) -> list[Prerequisite]:
    """Confere o que o setup precisa; cada item diz se passou e por quê."""
    found: list[Prerequisite] = []
    uv = services.which("uv")
    if uv is None:
        found.append(Prerequisite("uv", False, "não encontrado no PATH"))
    else:
        code, text = services.run_readonly([uv, "--version"])
        version = parse_uv_version(text) if code == 0 else None
        minimum = ".".join(str(n) for n in MIN_UV)
        if version is None:
            found.append(Prerequisite("uv", False, "não respondeu a --version"))
        elif version < MIN_UV:
            found.append(
                Prerequisite(
                    "uv", False, f"versão {text.strip()} é menor que a mínima {minimum}"
                )
            )
        else:
            found.append(Prerequisite("uv", True, text.strip()))
    packer = next((n for n in SEVEN_ZIP if services.which(n)), None)
    if packer is None:
        found.append(
            Prerequisite("7z", False, f"nenhum de {', '.join(SEVEN_ZIP)} no PATH")
        )
    else:
        found.append(Prerequisite("7z", True, packer))
    if replica:
        found.append(
            Prerequisite(
                "rclone",
                services.which("rclone") is not None,
                "usado pela réplica",
            )
        )
    if units:
        code, text = services.run_readonly(["loginctl", "show-user", "-p", "Linger"])
        linger = code == 0 and text.strip() == "Linger=yes"
        found.append(
            Prerequisite(
                "linger",
                linger,
                "ativo"
                if linger
                else "desligado: sem ele as rotinas param quando você sai da sessão "
                "(loginctl enable-linger)",
                required=False,
            )
        )
        code, _ = services.run_readonly(["systemctl", "--user", "show-environment"])
        found.append(
            Prerequisite(
                "systemd de usuário",
                code == 0,
                "responde" if code == 0 else "não responde a show-environment",
            )
        )
    return found


# --- respostas --------------------------------------------------------------------


def _split(text: str) -> list[str]:
    return [part.strip() for part in re.split(r"[,\s]+", text) if part.strip()]


def _resolve_id(name: str) -> str:
    try:
        return resolve_source(name).id
    except ConfigError as error:
        raise _Stop(EXIT_USAGE, str(error)) from None


def _parse_roles(entries: Sequence[str]) -> dict[str, tuple[str, ...]]:
    found: dict[str, tuple[str, ...]] = {}
    for entry in entries:
        name, sep, roles = entry.partition("=")
        parts = _split(roles) if sep else []
        if not name.strip() or not parts:
            raise _Stop(EXIT_USAGE, f"--papel {entry!r}: use fonte=coletar,converter")
        bad = [p for p in parts if p not in ALL_ROLES]
        if bad or len(set(parts)) != len(parts):
            raise _Stop(
                EXIT_USAGE,
                f"--papel {entry!r}: papéis válidos são {', '.join(ALL_ROLES)}, "
                "sem repetição",
            )
        found[_resolve_id(name.strip())] = tuple(parts)
    return found


def collect_answers(opts: SetupOptions, services: SetupServices) -> _Answers:
    """Junta as opções com as perguntas; sem terminal, o que falta vira exit 20."""
    ask = services.ask
    roles = _parse_roles(opts.papeis)
    sources: list[str] = []
    for name in [*opts.fontes, *roles]:
        sid = _resolve_id(name) if name not in roles else name
        if sid not in sources:
            sources.append(sid)
    pasta = opts.pasta
    answers = _Answers(pasta, sources, roles, {_resolve_id(n) for n in opts.aceitas})
    missing: list[str] = []
    if pasta is None and ask is not None:
        answers.pasta = ask("Pasta de dados", DEFAULT_DATA_FOLDER) or None
        answers.asked = True
    if not answers.fontes:
        if ask is None:
            missing.append("fontes: use --fonte <id> (repetível)")
        else:
            answers.asked = True
            known = ", ".join(sorted(known_sources()))
            typed = ask(f"Fontes a ligar, separadas por vírgula ({known})", "")
            for name in _split(typed):
                sid = _resolve_id(name)
                if sid not in answers.fontes:
                    answers.fontes.append(sid)
            if not answers.fontes:
                missing.append("fontes: nenhuma fonte escolhida")
    for sid in answers.fontes:
        if sid not in answers.papeis:
            if ask is None:
                missing.append(f"papel de {sid}: use --papel {sid}=coletar,converter")
            else:
                answers.asked = True
                typed = ask(
                    f"Papéis de {sid} (coletar, converter)", "coletar,converter"
                )
                parts = _split(typed) or list(ALL_ROLES)
                answers.papeis[sid] = tuple(parts)
    restricted = restricted_sources()
    for sid in answers.fontes:
        if sid in restricted and sid not in answers.aceitas:
            if ask is None:
                missing.append(
                    f"aceite de {sid} (redistribuição restrita): "
                    f"use --aceito-restricao {sid}"
                )
                continue
            answers.asked = True
            reply = ask(
                f"A fonte {sid} tem redistribuição restrita. Você aceita as "
                "condições? [s/N]",
                "n",
            )
            if reply.strip().lower() not in {"s", "sim", "y", "yes"}:
                raise _Stop(
                    EXIT_FAILED,
                    f"fonte {sid} sem aceite da restrição de redistribuição",
                )
            answers.aceitas.add(sid)
    if missing:
        raise _Stop(
            EXIT_NEEDS_ANSWER,
            "faltam respostas e não há terminal:\n  " + "\n  ".join(missing),
        )
    return answers


# --- configuração -----------------------------------------------------------------


def build_raw_config(
    opts: SetupOptions, answers: _Answers, services: SetupServices
) -> dict[str, Any]:
    """O dicionário do ``runner.toml`` com os valores explícitos da máquina."""
    cpus = services.cpu_count() or 1
    memory = services.memory_total()
    raw: dict[str, Any] = {
        "versao": 1,
        "host": {"id": services.new_host_id()},
        "dados": {"pasta": answers.pasta or DEFAULT_DATA_FOLDER},
        "indice": {},
        "limites": {
            "timeout": "6h",
            "slots": {
                "heavy-io": 1,
                "cpu-analysis": 2 if cpus >= 8 and memory >= 16 * 10**9 else 1,
                "network-light": 3 if cpus >= 8 else 2,
            },
        },
        "fontes": {
            sid: {
                "papel": list(answers.papeis[sid]),
                "ligada": True,
                **({"aceite_restricao": True} if sid in answers.aceitas else {}),
            }
            for sid in answers.fontes
        },
    }
    for key, value in (
        ("quantilica", opts.indice_quantilica),
        ("base", opts.indice_base),
        ("python", opts.python),
    ):
        if value:
            raw["indice"][key] = value
    return raw


def parse_raw(raw: Mapping[str, Any]) -> RunnerConfig:
    try:
        return parse_config(
            raw, known_sources=known_sources(), restricted_sources=restricted_sources()
        )
    except ConfigError as error:
        raise _Stop(EXIT_USAGE, f"[Erro] {error}") from None


def write_config_file(path: Path, text: str) -> None:
    """Grava o ``runner.toml`` por substituição atômica, sem deixar rascunho."""
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, tmp = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            stream.write(text)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


# --- relatórios -------------------------------------------------------------------


def format_prerequisites(items: Sequence[Prerequisite]) -> list[str]:
    lines = ["Pré-requisitos:"]
    for item in items:
        mark = "ok" if item.ok else ("FALTA" if item.required else "aviso")
        lines.append(f"  {mark:<6} {item.name}: {item.detail}")
    return lines


def _cost_line(sid: str, cost: Cost) -> str:
    if not cost.measured:
        return f"  {sid:<18} não medido"
    parts: list[str] = []
    if cost.tempo_reconstrucao is not None:
        minutes = round(cost.tempo_reconstrucao / 60)
        parts.append(f"{minutes // 60}h{minutes % 60:02d}")
    if cost.memoria_pico_gb is not None:
        parts.append(f"pico {cost.memoria_pico_gb:g} GB".replace(".", ","))
    return f"  {sid:<18} {', '.join(parts) or 'sem números'} ({cost.parametros})"


def format_costs(cfg: RunnerConfig) -> list[str]:
    """Tabela de custo das fontes escolhidas e o aviso da primeira carga."""
    lines = ["Custo de reconstruir cada fonte:"]
    unmeasured: list[str] = []
    for sid in sorted(cfg.fontes):
        cost = cost_of(sid)
        lines.append(_cost_line(sid, cost))
        if not cost.measured:
            unmeasured.append(sid)
    if unmeasured:
        limit = format_duration(cfg.limites.timeout)
        lines += [
            "",
            "Aviso da primeira carga: o limite de tempo padrão por fonte é "
            f"{limit} e as fontes {', '.join(unmeasured)} não têm custo medido. "
            "A primeira carga de uma fonte grande pode passar disso e estourar o "
            "limite; se acontecer, suba fontes.<id>.timeout no runner.toml.",
        ]
    return lines


def format_personal_data_notice(cfg: RunnerConfig) -> list[str]:
    """Aviso das fontes escolhidas com dados pessoais; vazio se não há nenhuma.

    É só um aviso: não bloqueia, não pede resposta e não muda o código de saída.
    """
    marked = personal_data_sources()
    chosen = sorted(i for i, s in cfg.fontes.items() if s.ligada and i in marked)
    if not chosen:
        return []
    return [
        "Aviso sobre dados pessoais: as fontes " + ", ".join(chosen) + " trazem "
        "dados que identificam pessoas (nomes, CPF mesmo mascarado ou "
        "identificadores equivalentes).",
        "Os dados são públicos na origem, mas quem opera esta instalação responde "
        "pelo tratamento (LGPD), por quem acessa a pasta de dados e por qualquer "
        "redistribuição.",
    ]


def activation_commands(units_dir: Path, sources: Sequence[str]) -> list[str]:
    """Os comandos que o usuário roda para ativar as unidades (nada é executado)."""
    lines = [
        "Para ativar as unidades, rode você mesmo:",
        "  systemctl --user daemon-reload",
    ]
    lines += [
        f"  systemctl --user enable --now quantilica-runner@{sid}.timer"
        for sid in sources
    ]
    default = Path("~/.config/systemd/user").expanduser()
    if units_dir.resolve() != default.resolve():
        lines.append(
            f"As unidades estão em {units_dir}; copie-as para {default} antes."
        )
    return lines


# --- fluxo ------------------------------------------------------------------------


def _default_units_dir(environ: Mapping[str, str]) -> Path:
    base = environ.get("XDG_CONFIG_HOME")
    root = Path(base) if base else Path("~/.config").expanduser()
    return root / "systemd" / "user"


def _first_generation(cfg: RunnerConfig, services: SetupServices) -> tuple[int, str]:
    if services.update is not None:
        return services.update(cfg)
    from quantilica.runner.generations.lockfile import Uv, uv_environment
    from quantilica.runner.generations.update import (
        UpdateOptions,
        UpdateServices,
        run_update,
    )

    environ = dict(services.environ)
    outcome = run_update(
        cfg,
        UpdateOptions(yes=True),
        UpdateServices(
            uv=Uv(env=uv_environment(environ)),
            environ=environ,
            out=services.out,
            confirm=None,
        ),
    )
    return outcome.exit_code, outcome.message


def _probe_links(cfg: RunnerConfig, services: SetupServices) -> list[str]:
    """Confere os hardlinks reais; devolve os erros e escreve os avisos."""
    folders = Folders.from_config(cfg)
    problems: list[str] = []
    first = probe_hardlink(folders.bruto, folders.trabalho)
    if not first.ok:
        problems.append(f"bruto -> trabalho: {first.reason}")
    for sid, source in sorted(cfg.fontes.items()):
        if not source.ligada:
            continue
        result = probe_source_links(folders, sid, cfg.dados.recurso_deposito)
        problems += [
            f"{sid}: {text}" for text in result.errors(cfg.dados.recurso_deposito)
        ]
        for note in result.notes(cfg.dados.recurso_deposito):
            services.out(f"[Aviso] {sid}: {note}")
    return problems


def _check_space(cfg: RunnerConfig, services: SetupServices) -> list[str]:
    probe = cfg.dados.bruto
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    free = services.free_bytes(probe)
    if free is None:
        return []
    if free < cfg.limites.disco_pausa:
        raise _Stop(
            EXIT_FAILED,
            f"pouco espaço livre no bruto: {format_size(free)} "
            f"(abaixo do limite de pausa, {format_size(cfg.limites.disco_pausa)})",
        )
    if free < cfg.limites.disco_aviso:
        return [
            f"[Aviso] espaço livre no bruto: {format_size(free)}, abaixo do aviso "
            f"({format_size(cfg.limites.disco_aviso)})"
        ]
    return []


def run_setup(opts: SetupOptions, services: SetupServices) -> SetupOutcome:
    """Executa o ``setup`` e devolve o código de saída."""
    try:
        return _setup(opts, services)
    except _Stop as stop:
        return SetupOutcome(stop.code, stop.message)


def _setup(opts: SetupOptions, services: SetupServices) -> SetupOutcome:
    out = services.out
    path = (opts.config_path or default_config_path(services.environ)).absolute()
    keep_existing = path.exists() and not opts.sobrescrever
    if keep_existing:
        try:
            cfg = load_config(
                path,
                known_sources=known_sources(),
                restricted_sources=restricted_sources(),
            )
        except ConfigError as error:
            raise _Stop(
                EXIT_FAILED,
                f"[Erro] {error}\nO arquivo existente não foi alterado; "
                "use --sobrescrever para trocá-lo.",
            ) from None
        out(f"{path} já existe e foi mantido (use --sobrescrever para regravá-lo).")
        answers = None
    else:
        answers = collect_answers(opts, services)
        cfg = parse_raw(build_raw_config(opts, answers, services))
    for warning in cfg.warnings:
        out(warning)

    units = not opts.sem_unidades
    items = check_prerequisites(
        services, units=units, replica=cfg.replica.destino is not None
    )
    for line in format_prerequisites(items):
        out(line)
    blocking = [i for i in items if i.required and not i.ok]
    if blocking:
        raise _Stop(
            EXIT_FAILED,
            "pré-requisitos faltando: " + ", ".join(i.name for i in blocking),
        )

    folders = Folders.from_config(cfg)
    for line in _check_space(cfg, services):
        out(line)
    out("")
    for line in format_costs(cfg):
        out(line)
    out("")
    notice = format_personal_data_notice(cfg)
    for line in notice:
        out(line)
    if notice:
        out("")

    if answers is not None and answers.asked and not opts.sim:
        confirm = services.ask
        if confirm is not None:
            reply = confirm(f"Gravar {path} e montar a instalação? [s/N]", "n")
            if reply.strip().lower() not in {"s", "sim", "y", "yes"}:
                raise _Stop(EXIT_NEEDS_ANSWER, "setup cancelado; nada foi gravado")

    ensure_folders(folders, [i for i, s in cfg.fontes.items() if s.ligada])
    problems = _probe_links(cfg, services)
    if problems:
        raise _Stop(
            EXIT_FAILED,
            "ligações entre as pastas não funcionam:\n  " + "\n  ".join(problems),
        )
    if answers is not None:
        write_config_file(path, dump_config(cfg))
        out(f"runner.toml gravado em {path} (host {cfg.host.id}).")

    if opts.sem_geracao:
        out("Primeira geração pulada (--sem-geracao).")
    else:
        from quantilica.runner.generations.layout import current_id

        if current_id(folders.geracoes) is not None:
            out(
                "Já há uma geração em uso; o setup não a atualiza. "
                "Para atualizar, rode: quantilica runner update"
            )
            code, message = EXIT_OK, ""
        else:
            code, message = _first_generation(cfg, services)
        if code != EXIT_OK:
            raise _Stop(code, message or "a primeira geração não foi montada")
        if message or current_id(folders.geracoes) is None:
            out(message or "Primeira geração montada.")

    if units:
        dest = opts.unidades_dir or _default_units_dir(services.environ)
        from quantilica.runner.units import generate_units

        exe = folders.current_generation / "venv" / "bin" / "quantilica"
        try:
            written = generate_units(cfg, dest, executable=exe, config_path=path)
        except ConfigError as error:
            raise _Stop(EXIT_FAILED, f"[Erro] {error}") from None
        out(f"{len(written)} arquivos de unidade em {dest}.")
        enabled = sorted(i for i, s in cfg.fontes.items() if s.ligada)
        for line in activation_commands(dest, enabled):
            out(line)
    else:
        out("Unidades puladas (--sem-unidades).")
    return SetupOutcome(EXIT_OK)
