"""Pastas do cliente e as sondas de ligação entre elas.

``Folders`` resolve uma vez todas as pastas da instalação a partir da configuração.
As sondas conferem, por tentativa real, se os arquivos podem ser ligados entre as
pastas: ``st_dev`` não serve, porque subvolumes do mesmo sistema de arquivos têm
dispositivos diferentes e a recíproca também engana.
"""

from __future__ import annotations

import errno
import os
import secrets
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from quantilica.runner.config import RunnerConfig

#: ``ioctl`` que clona o conteúdo de um arquivo em outro (reflink).
FICLONE = 0x40049409
#: Prefixo dos arquivos de sonda, para varrer os que sobraram de um processo morto.
PROBE_PREFIX = ".sonda-"
#: Idade mínima de uma sonda para ser varrida.
STALE_PROBE_SECONDS = 3600.0

_LINK_REFUSED = {
    errno.EXDEV: "sistemas de arquivos diferentes",
    errno.EPERM: "operação não permitida (fs.protected_hardlinks ou sem suporte)",
    errno.EMLINK: "limite de ligações do arquivo atingido",
    errno.ENOTSUP: "sistema de arquivos sem suporte",
}
_REFLINK_REFUSED = {
    errno.EXDEV: "sistemas de arquivos diferentes",
    errno.EPERM: "operação não permitida",
    errno.ENOTSUP: "sistema de arquivos sem suporte a reflink",
    errno.EINVAL: "sistema de arquivos sem suporte a reflink",
    errno.ENOTTY: "sistema de arquivos sem suporte a reflink",
}


# --- Pastas --------------------------------------------------------------------


@dataclass(frozen=True)
class Folders:
    """Todas as pastas da instalação, já resolvidas."""

    pasta: Path
    bruto: Path
    trabalho: Path
    lake: Path
    ledger: Path
    travas: Path
    estado: Path
    geracoes: Path

    @classmethod
    def from_config(cls, cfg: RunnerConfig) -> Folders:
        base = cfg.dados.pasta
        return cls(
            pasta=base,
            bruto=cfg.dados.bruto,
            trabalho=cfg.dados.trabalho,
            lake=cfg.dados.lake,
            ledger=base / "ledger",
            travas=base / "travas",
            estado=base / "estado",
            geracoes=base / "geracoes",
        )

    # bruto e depósito
    def raw(self, source: str) -> Path:
        """Pasta do bruto da fonte (o primeiro segmento do caminho do ledger)."""
        return self.bruto / source

    @property
    def deposit_root(self) -> Path:
        return self.bruto / "_versoes"

    def deposit(self, source: str) -> Path:
        """Depósito por conteúdo da fonte."""
        return self.deposit_root / source

    # trabalho
    @property
    def view_root(self) -> Path:
        return self.trabalho / "visao"

    def view(self, source: str) -> Path:
        """Visão das versões vigentes; é o ``input_dir`` do build."""
        return self.view_root / source

    def scratch(self, source: str) -> Path:
        """Temporários do build (``TMPDIR`` do filho da conversão)."""
        return self.trabalho / "scratch" / source

    def lake_of(self, source: str) -> Path:
        return self.lake / source

    # ledger
    @property
    def ledger_db(self) -> Path:
        return self.ledger / "ledger.db"

    @property
    def ledger_key(self) -> Path:
        return self.ledger / "ledger.key"

    @property
    def ledger_copies(self) -> Path:
        return self.ledger / "copias"

    # travas
    @property
    def round_lock(self) -> Path:
        return self.travas / "rodada.lock"

    @property
    def updating_lock(self) -> Path:
        return self.travas / "atualizando.lock"

    def source_lock(self, source: str) -> Path:
        return self.travas / "fontes" / f"{source}.lock"

    def source_meta(self, source: str) -> Path:
        return self.travas / "fontes" / f"{source}.meta"

    def pool_slot(self, pool: str, number: int) -> Path:
        return self.travas / "pools" / pool / f"slot_{number}.lock"

    def retry_counter(self, source: str, day: str) -> Path:
        """Contador de repetições; o ``flock`` fica em ``<contador>.lock``."""
        return self.travas / "repeticoes" / f"{source}_{day}.n"

    # estado
    def rounds(self, source: str) -> Path:
        return self.estado / "rodadas" / source

    def active_round(self, source: str) -> Path:
        return self.rounds(source) / "ativa.json"

    def build_runs(self, source: str) -> Path:
        return self.rounds(source) / "build"

    def summaries(self, source: str) -> Path:
        return self.rounds(source) / "resumos"

    def last_end(self, source: str) -> Path:
        return self.rounds(source) / "ultimo_fim"

    @property
    def history(self) -> Path:
        return self.estado / "historico.jsonl"

    def build_state(self, source: str) -> Path:
        return self.estado / "build" / f"{source}.json"

    def rebuild_request(self, source: str) -> Path:
        return self.estado / "reconstrucao" / f"{source}.json"

    def logs(self, source: str) -> Path:
        return self.estado / "logs" / source

    @property
    def failure_logs(self) -> Path:
        return self.estado / "logs" / "falhas"

    # gerações
    @property
    def current_generation(self) -> Path:
        return self.geracoes / "atual"


def ensure_folders(folders: Folders, sources: Iterable[str] = ()) -> None:
    """Cria as pastas fixas e as da fonte; o que já existe fica como está."""
    fixed = (
        folders.bruto,
        folders.deposit_root,
        folders.trabalho,
        folders.view_root,
        folders.lake,
        folders.travas / "fontes",
        folders.travas / "pools",
        folders.travas / "repeticoes",
        folders.estado / "rodadas",
        folders.estado / "build",
        folders.estado / "reconstrucao",
        folders.estado / "logs",
        folders.failure_logs,
        folders.geracoes,
    )
    for path in fixed:
        path.mkdir(parents=True, exist_ok=True)
    # O ledger guarda a chave local: só o dono entra.
    folders.ledger.mkdir(parents=True, exist_ok=True, mode=0o700)
    for source in sources:
        for path in (
            folders.raw(source),
            folders.deposit(source),
            folders.view(source),
            folders.scratch(source),
            folders.lake_of(source),
            folders.rounds(source),
            folders.summaries(source),
            folders.logs(source),
        ):
            path.mkdir(parents=True, exist_ok=True)


# --- Sondas --------------------------------------------------------------------


@dataclass(frozen=True)
class LinkProbe:
    """Resultado de uma tentativa real de ligação."""

    ok: bool
    errno: int | None = None
    reason: str = ""


HardlinkProbe = LinkProbe


def _unescape_mountinfo(text: str) -> str:
    out: list[str] = []
    i = 0
    while i < len(text):
        if text[i] == "\\" and text[i + 1 : i + 4].isdigit():
            out.append(chr(int(text[i + 1 : i + 4], 8)))
            i += 4
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


def describe_mount(path: Path, mountinfo: str | None = None) -> str:
    """Tipo e ponto de montagem da pasta, só como ajuda na mensagem de recusa."""
    try:
        text = (
            mountinfo
            if mountinfo is not None
            else Path("/proc/self/mountinfo").read_text()
        )
    except OSError:
        return "montagem desconhecida"
    target = os.path.realpath(path)
    best: tuple[int, str, str] | None = None
    for line in text.splitlines():
        head, sep, tail = line.partition(" - ")
        fields = head.split()
        if not sep or len(fields) < 5:
            continue
        mount = _unescape_mountinfo(fields[4])
        within = (
            mount == "/"
            or target == mount
            or target.startswith(mount.rstrip("/") + "/")
        )
        if within and (best is None or len(mount) > best[0]):
            best = (len(mount), mount, tail.split()[0] if tail.split() else "?")
    if best is None:
        return "montagem desconhecida"
    return f"{best[2]} em {best[1]}"


def _probe_name() -> str:
    return f"{PROBE_PREFIX}{os.getpid()}-{secrets.token_hex(4)}"


def probe_hardlink(a: Path, b: Path) -> LinkProbe:
    """Tenta ligar um arquivo de sonda de ``a`` em ``b``; não deixa arquivo."""
    name = _probe_name()
    source, target = a / name, b / name
    try:
        source.write_bytes(b"")
        try:
            os.link(source, target)
        except OSError as error:
            if error.errno in _LINK_REFUSED:
                why = _LINK_REFUSED[error.errno]
                return LinkProbe(
                    False,
                    error.errno,
                    f"hardlink de {describe_mount(a)} para {describe_mount(b)} "
                    f"recusado: {why} ({errno.errorcode.get(error.errno)})",
                )
            raise
        return LinkProbe(True)
    finally:
        for leftover in (target, source):
            leftover.unlink(missing_ok=True)


def probe_reflink(a: Path, b: Path) -> LinkProbe:
    """Tenta clonar (``FICLONE``) uma sonda de ``a`` em ``b``; não deixa arquivo."""
    import fcntl

    name = _probe_name()
    source, target = a / name, b / name
    try:
        source.write_bytes(b"sonda")
        with open(source, "rb") as src, open(target, "wb") as dst:
            try:
                fcntl.ioctl(dst.fileno(), FICLONE, src.fileno())
            except OSError as error:
                if error.errno in _REFLINK_REFUSED:
                    return LinkProbe(
                        False,
                        error.errno,
                        f"reflink de {describe_mount(a)} para {describe_mount(b)} "
                        f"recusado: {_REFLINK_REFUSED[error.errno]}",
                    )
                raise
        return LinkProbe(True)
    finally:
        for leftover in (target, source):
            leftover.unlink(missing_ok=True)


@dataclass(frozen=True)
class SourceLinkProbe:
    """Resultado das duas ligações reais de uma fonte."""

    deposito: Literal["hardlink", "reflink", "recusado"]
    visao: Literal["ok", "recusado"]
    reasons: tuple[str, ...] = ()

    def errors(self, recurso: str) -> tuple[str, ...]:
        """Motivos que impedem a rodada (código 78); vazio quando está tudo certo."""
        found: list[str] = []
        if self.visao == "recusado":
            found.append("visão recusada: o hardlink depósito -> visão é obrigatório")
        if self.deposito == "recusado" and recurso != "copia":
            found.append(
                "depósito recusado: nem hardlink nem reflink entre o bruto e o depósito"
            )
        if found:
            found.extend(self.reasons)
        return tuple(found)

    def notes(self, recurso: str) -> tuple[str, ...]:
        """Avisos que não impedem a rodada (cópia aceita como último recuo)."""
        if self.deposito == "recusado" and recurso == "copia":
            return (
                "depósito sem hardlink nem reflink: o conteúdo será copiado "
                "(recurso_deposito = copia)",
            )
        return ()


def probe_source_links(folders: Folders, source: str, recurso: str) -> SourceLinkProbe:
    """Sonda as duas ligações reais da fonte: bruto -> depósito e depósito -> visão.

    Cria as pastas da fonte se faltam. Quando o hardlink do depósito falha e
    ``recurso`` não é ``"recusar"``, confere também o reflink. A visão só aceita
    hardlink.
    """
    raw, deposit, view = (
        folders.raw(source),
        folders.deposit(source),
        folders.view(source),
    )
    for path in (raw, deposit, view):
        path.mkdir(parents=True, exist_ok=True)
    reasons: list[str] = []
    first = probe_hardlink(raw, deposit)
    if first.ok:
        deposito: Literal["hardlink", "reflink", "recusado"] = "hardlink"
    else:
        reasons.append(f"depósito: {first.reason}")
        deposito = "recusado"
        if recurso != "recusar":
            clone = probe_reflink(raw, deposit)
            if clone.ok:
                deposito = "reflink"
            else:
                reasons.append(f"depósito: {clone.reason}")
    second = probe_hardlink(deposit, view)
    if not second.ok:
        reasons.append(f"visão: {second.reason}")
    return SourceLinkProbe(
        deposito=deposito,
        visao="ok" if second.ok else "recusado",
        reasons=tuple(reasons),
    )


def sweep_stale_probes(
    directories: Sequence[Path],
    *,
    max_age: float = STALE_PROBE_SECONDS,
    now: float | None = None,
) -> list[Path]:
    """Apaga sondas com mais de ``max_age`` segundos (sobras de um processo morto)."""
    moment = time.time() if now is None else now
    removed: list[Path] = []
    for directory in directories:
        try:
            entries = list(directory.glob(f"{PROBE_PREFIX}*"))
        except OSError:
            continue
        for entry in entries:
            try:
                if moment - entry.lstat().st_mtime >= max_age:
                    entry.unlink()
                    removed.append(entry)
            except OSError:
                continue
    return removed
