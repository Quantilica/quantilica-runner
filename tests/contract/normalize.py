"""Registro normalizado das trocas, para comparar o servidor embutido e o portal.

Cada pedido vira ``(método, alvo, status, cabeçalhos escolhidos, corpo)``. Só o que é
volátil é mascarado: datas gravadas pelo servidor (viram o formato, com um ``9`` no
lugar de cada dígito, de modo que a presença da fração e o sufixo ``Z`` continuam
comparados), identificadores numéricos de versão e de execução, assinaturas, o resumo das
exceções (que cobre ``criado_em``) e o ``ETag``. Os nomes de fonte, os UUIDs e os SHA-256 do teste são aleatórios por alvo e
viram marcadores numerados pela ordem em que aparecem. O resto é comparado por
igualdade exata, com as datas como texto.
"""

from __future__ import annotations

import json
import re
from typing import Any

from .api import Exchange

#: Cabeçalhos que entram na comparação.
#: ``WWW-Authenticate`` do 401 fica de fora: o portal não o envia e o servidor
#: embutido sim (RFC 9110, seção 11.6.1); ver ``test_validation.py``.
HEADERS = ("ETag", "Retry-After", "Content-Type", "Allow")

#: Datas que o servidor grava com o relógio dele.
VOLATILE_DATES = frozenset(
    {
        "generated_at",
        "received_at",
        "acquired_at",
        "renewed_at",
        "expires_at",
        "created_at",
        "criado_em",
        "last_seen_at",
    }
)
#: Identificadores numéricos atribuídos pelo servidor.
VOLATILE_IDS = frozenset({"id", "version_id"})
#: Assinaturas do plano (dependem do conteúdo, que é aleatório por alvo).
VOLATILE_SIGNATURES = frozenset({"signature", "next_signature", "drive_token"})

_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_SHA = re.compile(r"(?<![0-9a-f])[0-9a-f]{64}(?![0-9a-f])")
_DIGIT = re.compile(r"\d")
#: A posição do caractere inválido no erro de UUID muda entre versões do pydantic-core.
_UUID_AT = re.compile(r"(found `.` at )\d+")
#: Instante com deslocamento escrito no texto de um ``detail`` (o 409 da concessão):
#: o portal o escreve no fuso da sessão do Postgres (do ambiente), o servidor embutido
#: em UTC. O instante é o mesmo; o texto não, e a diferença é de ambiente.
_INSTANT_IN_TEXT = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?[+-]\d\d:\d\d")
#: Prefixo de assinatura (16 hexadecimais e reticências) no ``detail`` do 412.
_SIGNATURE_IN_TEXT = re.compile(r"(?<![0-9a-f])[0-9a-f]{16}(?=\.\.\.)")
_ETAG = re.compile(r'^(W/)?"[^"]*"$')


class Masker:
    """Troca valores aleatórios do teste por marcadores estáveis entre alvos."""

    def __init__(self, names: list[str]) -> None:
        self.names = names
        self.seen: dict[str, str] = {}

    def text(self, value: str) -> str:
        value = _UUID_AT.sub(r"\1<n>", value)
        value = _INSTANT_IN_TEXT.sub("<instante>", value)
        value = _SIGNATURE_IN_TEXT.sub("<assinatura>", value)
        for number, name in enumerate(self.names):
            value = value.replace(name, f"<fonte{number}>")
        value = _UUID.sub(lambda m: self._mark("uuid", m.group(0)), value)
        return _SHA.sub(lambda m: self._mark("sha", m.group(0)), value)

    def _mark(self, kind: str, found: str) -> str:
        if found not in self.seen:
            count = sum(1 for v in self.seen.values() if v.startswith(f"<{kind}"))
            self.seen[found] = f"<{kind}{count}>"
        return self.seen[found]


def _walk(value: Any, masker: Masker, key: str | None = None) -> Any:
    if isinstance(value, dict):
        walked = {masker.text(k): _walk(v, masker, k) for k, v in value.items()}
        if "active_count" in walked and "sha256" in walked:
            # Resumo das exceções: o hash cobre ``criado_em``, que é do servidor.
            walked["sha256"] = "<resumo>"
        return walked
    if isinstance(value, list):
        return [_walk(v, masker, key) for v in value]
    if isinstance(value, str):
        if key in VOLATILE_DATES:
            return _DIGIT.sub("9", value)
        if key in VOLATILE_SIGNATURES:
            return "<assinatura>"
        return masker.text(value)
    if isinstance(value, int) and not isinstance(value, bool) and key in VOLATILE_IDS:
        return "<id>"
    return value


def _etag(value: str) -> str:
    if _ETAG.match(value):
        return f'{value[: value.index(chr(34))]}"<assinatura>"'
    return value


def normalize(log: list[Exchange], names: list[str]) -> list[dict[str, Any]]:
    """Registro comparável de todas as trocas de um teste."""
    masker = Masker(names)
    records: list[dict[str, Any]] = []
    for exchange in log:
        resp = exchange.response
        headers = {
            name: _etag(resp.headers[name]) if name == "ETag" else resp.headers[name]
            for name in HEADERS
            if name in resp.headers
        }
        try:
            body: Any = _walk(json.loads(resp.raw), masker) if resp.raw else None
        except ValueError:
            body = masker.text(resp.raw.decode("utf-8", errors="replace"))
        records.append(
            {
                "request": f"{exchange.method} {masker.text(exchange.target)}",
                "status": resp.status,
                "headers": headers,
                "body": body,
            }
        )
    return records
