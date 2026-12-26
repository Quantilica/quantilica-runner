"""Leitura e formatação de durações e tamanhos escritos à mão no ``runner.toml``.

Duração: número (inteiro ou decimal) com sufixo opcional ``s``, ``m``, ``h`` ou
``d``; sem sufixo, segundos. Tamanho: número com unidade (``12 GB``, ``1200M``,
``4 GiB``); sem unidade, bytes. Unidade sem ``i`` usa base 1000, com ``i`` base 1024.
Entrada inválida nunca é ignorada: levanta ``ValueError`` com o texto recebido.
"""

from __future__ import annotations

import math
import re

_DURATION_RE = re.compile(r"^([0-9]+(\.[0-9]*)?|\.[0-9]+)([smhd]?)$")
_DURATION_UNITS = {"": 1.0, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}

_SIZE_RE = re.compile(
    r"^([0-9]+(?:\.[0-9]*)?|\.[0-9]+)\s*([KMGT]?)(i?)(B?)$", re.IGNORECASE
)
_SIZE_EXPONENT = {"": 0, "K": 1, "M": 2, "G": 3, "T": 4}


def parse_duration(text: str | int | float) -> float | None:
    """Devolve a duração em segundos; ``None`` quando é sem limite.

    ``""`` e ``"0"`` (com ou sem sufixo) significam sem limite. Número puro
    (``int``/``float``) é lido como segundos.
    """
    if isinstance(text, bool):
        raise ValueError(f"duração inválida: {text!r}")
    if isinstance(text, (int, float)):
        if text < 0 or not math.isfinite(text):
            raise ValueError(f"duração inválida: {text!r}")
        return None if text == 0 else float(text)
    raw = text.strip()
    if raw == "":
        return None
    match = _DURATION_RE.match(raw)
    if match is None:
        raise ValueError(
            f"duração inválida: {text!r} (use número com s, m, h ou d, como 90m)"
        )
    value = float(match.group(1)) * _DURATION_UNITS[match.group(3)]
    return None if value == 0 else value


def parse_size(text: str | int) -> int:
    """Devolve o tamanho em bytes. ``"12 GB"`` é 12e9; ``"4 GiB"`` é 4 * 2**30."""
    if isinstance(text, bool):
        raise ValueError(f"tamanho inválido: {text!r}")
    if isinstance(text, int):
        if text < 0:
            raise ValueError(f"tamanho inválido: {text!r}")
        return text
    match = _SIZE_RE.match(text.strip())
    if match is None:
        raise ValueError(
            f"tamanho inválido: {text!r} (use número com unidade, como 12 GB ou 1200M)"
        )
    number, letter, binary, byte = match.groups()
    if binary and not letter:
        raise ValueError(f"tamanho inválido: {text!r}")
    base = 1024 if binary else 1000
    exponent = _SIZE_EXPONENT[letter.upper()]
    if not letter and not byte and number.count("."):
        raise ValueError(f"tamanho inválido: {text!r} (bytes são inteiros)")
    return int(float(number) * base**exponent)


def format_duration(seconds: float | None) -> str:
    """Texto curto e estável (``6h``, ``90m``); ``None`` vira ``sem limite``."""
    if seconds is None:
        return "sem limite"
    if seconds != int(seconds):
        return f"{seconds:g}s"
    total = int(seconds)
    if total <= 0:
        return "0s"
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if total % size == 0:
            return f"{total // size}{unit}"
    return f"{total}s"


def format_size(size: int) -> str:
    """Tamanho exato em base 1000 (``12 GB``); se não divide, em bytes (``12345 B``)."""
    for unit, factor in (("TB", 10**12), ("GB", 10**9), ("MB", 10**6), ("KB", 10**3)):
        if size >= factor and size % factor == 0:
            return f"{size // factor} {unit}"
    return f"{size} B"


# --- OnCalendar do systemd (subconjunto) ---------------------------------------

_WEEKDAYS = {
    "mon": 0, "monday": 0, "tue": 1, "tuesday": 1, "wed": 2, "wednesday": 2,
    "thu": 3, "thursday": 3, "fri": 4, "friday": 4, "sat": 5, "saturday": 5,
    "sun": 6, "sunday": 6,
}  # fmt: skip


def _calendar_field(text: str, low: int, high: int, name: str) -> None:
    """Confere um campo: ``*``, número, ``a..b``, ``*/n``, ``a/n`` ou listas."""
    for part in text.split(","):
        body, _, step = part.partition("/")
        if step and (not step.isdigit() or int(step) < 1):
            raise ValueError(f"passo inválido em {name}: {part!r}")
        if body == "*":
            continue
        bounds = body.split("..")
        if len(bounds) > 2 or not all(b.isdigit() for b in bounds):
            raise ValueError(f"valor inválido em {name}: {part!r}")
        for bound in bounds:
            if not low <= int(bound) <= high:
                raise ValueError(f"{name} fora de {low}..{high}: {part!r}")


def _calendar_weekdays(text: str) -> None:
    for part in text.split(","):
        names = part.lower().split("..")
        if len(names) > 2 or any(n not in _WEEKDAYS for n in names):
            raise ValueError(f"dia da semana inválido: {part!r}")


def parse_on_calendar(text: str) -> str:
    """Valida o subconjunto aceito do ``OnCalendar`` e devolve o texto normalizado.

    Forma: ``[dias da semana] [AAAA-MM-DD] HH:MM[:SS]``. Dia da semana em inglês
    (``Mon``, ``Mon..Fri``, ``Sat,Sun``); data e hora aceitam ``*``, listas,
    intervalos ``a..b`` e passos ``*/n``. Sem data, vale todo dia. Palavras-chave
    como ``daily`` não fazem parte do subconjunto.
    """
    tokens = text.split()
    if not 1 <= len(tokens) <= 3:
        raise ValueError(f"horário inválido: {text!r}")
    time_token = tokens[-1]
    rest = tokens[:-1]
    time_parts = time_token.split(":")
    if len(time_parts) not in (2, 3):
        raise ValueError(f"hora inválida: {time_token!r} (use HH:MM[:SS])")
    _calendar_field(time_parts[0], 0, 23, "hora")
    _calendar_field(time_parts[1], 0, 59, "minuto")
    if len(time_parts) == 3:
        _calendar_field(time_parts[2], 0, 59, "segundo")
    date_token = None
    if rest and ("-" in rest[-1] or rest[-1][:1] in "*0123456789"):
        date_token = rest.pop()
    if rest:
        if len(rest) > 1:
            raise ValueError(f"horário inválido: {text!r}")
        _calendar_weekdays(rest[0])
    if date_token is not None:
        date_parts = date_token.split("-")
        if len(date_parts) != 3:
            raise ValueError(f"data inválida: {date_token!r} (use AAAA-MM-DD)")
        _calendar_field(date_parts[0], 1970, 9999, "ano")
        _calendar_field(date_parts[1], 1, 12, "mês")
        _calendar_field(date_parts[2], 1, 31, "dia")
    return " ".join(tokens)


_TIMESPAN_RE = re.compile(
    r"^\s*(?:[0-9]+(?:\.[0-9]+)?\s*"
    r"(?:us|usec|ms|msec|s|sec|seconds?|m|min|minutes?|h|hr|hours?|d|days?|w|weeks?)\s*)+$"
)


def parse_systemd_timespan(text: str) -> str:
    """Confere um intervalo no estilo do systemd (``3h``, ``1h 30min``)."""
    if not _TIMESPAN_RE.match(text):
        raise ValueError(f"intervalo inválido: {text!r} (use algo como 3h ou 90min)")
    return text.strip()
