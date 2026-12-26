"""Estado gravado da rodada em curso e a regra de retomada.

``estado/rodadas/<fonte>/ativa.json`` é regravado (temporário, ``fsync`` e
``os.replace``) na entrada e na saída de cada etapa e de cada subetapa. Uma rodada
cujo dono morreu deixa o arquivo para trás; a rodada seguinte, já com a trava da fonte
na mão, decide por ele se retoma ou descarta.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import quantilica.runner
from quantilica.runner.config import RunnerConfig
from quantilica.runner.locks import process_starttime
from quantilica.runner.paths import Folders
from quantilica.runner.run import exitcodes
from quantilica.runner.run import summary as summaries

STATE_VERSION = 1
#: Uma rodada só é retomada enquanto tem menos de 24 horas.
MAX_RESUME_AGE = 24 * 3600.0
#: A terceira tentativa é a última: a quarta já começa do zero.
MAX_ATTEMPTS = 3
#: Etapas que a retomada pula quando já terminaram bem.
RESUMABLE = ("coleta", "registro", "conversao")

STATES_OK = "ok"
ROUND_RUNNING = "executando"
ROUND_QUEUED = "fila"
ROUND_INTERRUPTED = "interrompida"


def config_hash(cfg: RunnerConfig, source_id: str) -> str:
    """SHA-256 do que muda o resultado da fonte: papéis, tempos, plano e build.

    O horário e o ``ligada`` ficam de fora: mexer neles não invalida uma rodada
    interrompida.
    """
    source = dataclasses.asdict(cfg.fontes[source_id])
    for ignored in ("horario", "ligada"):
        source.pop(ignored, None)
    payload = {
        "fonte": source,
        "timeout_efetivo": cfg.source_timeout(source_id),
        "timeout_build": cfg.limites.timeout_build,
        "apaga_local": cfg.limites.apaga_local,
        "recurso_deposito": cfg.dados.recurso_deposito,
    }
    text = json.dumps(payload, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def utc_text(moment: float) -> str:
    return summaries.utc_text(moment)


def parse_utc(text: object) -> float | None:
    """Segundos desde a época de um ``AAAA-MM-DDTHH:MM:SSZ``, ou ``None``."""
    if not isinstance(text, str):
        return None
    try:
        return (
            datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ")
            .replace(tzinfo=UTC)
            .timestamp()
        )
    except ValueError:
        return None


@dataclass
class RoundState:
    """O conteúdo do ``ativa.json``."""

    run_uid: str
    fonte: str
    geracao: str | None
    config_hash: str
    papeis: list[str]
    iniciada_em: str
    tentativa: int = 1
    retomada_de: str | None = None
    pid: int = field(default_factory=os.getpid)
    starttime: int | None = None
    estado: str = ROUND_RUNNING
    etapas: dict[str, dict[str, Any]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "versao": STATE_VERSION,
            "run_uid": self.run_uid,
            "fonte": self.fonte,
            "geracao": self.geracao,
            "config_hash": self.config_hash,
            "papeis": list(self.papeis),
            "tentativa": self.tentativa,
            "retomada_de": self.retomada_de,
            "iniciada_em": self.iniciada_em,
            "pid": self.pid,
            "starttime": self.starttime,
            "estado": self.estado,
            "etapas": self.etapas,
        }

    def save(self, path: Path) -> None:
        summaries.write_json_atomic(path, self.to_dict())


def load_state(path: Path) -> dict[str, Any] | None:
    """O ``ativa.json`` como dicionário, ou ``None`` se não existe ou não se lê."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or data.get("versao") != STATE_VERSION:
        return None
    if not isinstance(data.get("run_uid"), str) or not isinstance(
        data.get("etapas"), dict
    ):
        return None
    return data


@dataclass(frozen=True)
class ResumeDecision:
    resume: bool
    reason: str


def decide_resume(
    previous: Mapping[str, Any] | None,
    *,
    geracao: str | None,
    config_hash: str,
    now: float,
    nao_retomar: bool = False,
) -> ResumeDecision:
    """A regra de retomada, aplicada com a trava da fonte já na mão.

    Retoma só se **todas** valem: mesma geração, mesmo ``config_hash``, início há menos
    de 24 h, menos de três tentativas e sem ``--nao-retomar``.
    """
    if previous is None:
        return ResumeDecision(False, "não há rodada anterior")
    if nao_retomar:
        return ResumeDecision(False, "--nao-retomar")
    if previous.get("geracao") != geracao:
        return ResumeDecision(False, "a geração mudou")
    if previous.get("config_hash") != config_hash:
        return ResumeDecision(False, "a configuração da fonte mudou")
    started = parse_utc(previous.get("iniciada_em"))
    if started is None or now - started >= MAX_RESUME_AGE:
        return ResumeDecision(False, "a rodada anterior tem mais de 24 horas")
    attempt = previous.get("tentativa")
    if not isinstance(attempt, int) or attempt >= MAX_ATTEMPTS:
        return ResumeDecision(False, f"já houve {MAX_ATTEMPTS} tentativas")
    return ResumeDecision(True, "retomada")


def discard(
    folders: Folders,
    previous: Mapping[str, Any],
    *,
    host_id: str,
    now: float,
) -> Path:
    """Guarda a rodada abandonada como resumo ``interrompida``."""
    source = str(previous.get("fonte", ""))
    stages = {
        name: {key: record[key] for key in ("estado", "exit") if key in record}
        for name, record in previous.get("etapas", {}).items()
        if isinstance(record, dict)
    }
    summary = summaries.Summary(
        run_uid=str(previous["run_uid"]),
        fonte=source,
        host_id=host_id,
        geracao=previous.get("geracao"),
        runner=quantilica.runner.__version__,
        papeis=list(previous.get("papeis", [])),
        resultado=str(exitcodes.Result.INTERRUPTED),
        exit_code=int(exitcodes.FAILED),
        iniciada_em=str(previous.get("iniciada_em", utc_text(now))),
        terminada_em=utc_text(now),
        tentativa=int(previous.get("tentativa", 1)),
        etapas=stages,
    )
    path = summaries.record(folders, summary, now=now)
    folders.active_round(source).unlink(missing_ok=True)
    return path


def new_state(
    cfg: RunnerConfig,
    source_id: str,
    *,
    run_uid: str,
    geracao: str | None,
    now: float,
) -> RoundState:
    return RoundState(
        run_uid=run_uid,
        fonte=source_id,
        geracao=geracao,
        config_hash=config_hash(cfg, source_id),
        papeis=list(cfg.fontes[source_id].papel),
        iniciada_em=utc_text(now),
        starttime=process_starttime(os.getpid()),
    )
