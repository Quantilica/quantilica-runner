"""Esquema SQLite do ledger e a lista de migrações.

``MIGRATIONS[n]`` leva o arquivo da versão ``n`` à ``n + 1``; a versão 1 é o DDL
completo abaixo e parte de um arquivo vazio. O programa só migra para frente.
"""

from __future__ import annotations

import sqlite3

#: ``PRAGMA application_id`` gravado na criação ("QRLG").
APPLICATION_ID = 0x51524C47

_DDL_V1 = r"""
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
INSERT INTO meta VALUES ('reobserved_seq', '0');            -- contador no lugar da sequência de um servidor SQL

-- chaves de host
CREATE TABLE host_key (
  id          TEXT PRIMARY KEY CHECK (length(id) = 8 AND id NOT GLOB '*[^0-9a-f]*'),
  name        TEXT NOT NULL UNIQUE CHECK (name <> ''),
  secret_hash TEXT NOT NULL CHECK (length(secret_hash) = 64 AND secret_hash NOT GLOB '*[^0-9a-f]*'),
  policy      INTEGER NOT NULL DEFAULT 0 CHECK (policy IN (0, 1)),
  created_at  TEXT NOT NULL CHECK (length(created_at) = 27),
  revoked_at  TEXT CHECK (revoked_at IS NULL OR length(revoked_at) = 27)
);
CREATE TABLE host_key_source (
  key_id    TEXT NOT NULL REFERENCES host_key(id),
  source_id TEXT NOT NULL CHECK (source_id <> ''),
  role      TEXT NOT NULL CHECK (role IN ('collect', 'convert')),
  active    INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),   -- 0 quando a chave é revogada
  PRIMARY KEY (key_id, source_id, role)
) WITHOUT ROWID;
CREATE UNIQUE INDEX uq_host_key_convert_owner ON host_key_source (source_id)
  WHERE role = 'convert' AND active = 1;                     -- a mesma fonte em duas chaves ativas

-- execuções
CREATE TABLE fetch_run (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  run_uid     TEXT NOT NULL UNIQUE CHECK (length(run_uid) = 36),
  fetcher     TEXT NOT NULL,
  command     TEXT NOT NULL,
  slug        TEXT NOT NULL DEFAULT '',
  started_at  TEXT NOT NULL CHECK (length(started_at) = 27),
  finished_at TEXT CHECK (finished_at IS NULL OR length(finished_at) = 27),
  status      TEXT NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'success', 'failed')),
  exit_code   INTEGER, hostname TEXT, git_sha TEXT, log_path TEXT, duration_s INTEGER,
  details     TEXT CHECK (details IS NULL OR json_valid(details)),
  received_at TEXT NOT NULL CHECK (length(received_at) = 27),
  key_id      TEXT REFERENCES host_key(id)                    -- quem agiu (vem da chave)
);

-- artefato por conteúdo e versão por observação
CREATE TABLE artifact (
  sha256       TEXT PRIMARY KEY CHECK (length(sha256) = 64 AND sha256 NOT GLOB '*[^0-9a-f]*'),
  size_bytes   INTEGER NOT NULL,
  gdrive_path  TEXT,                                          -- nome mantido por compatibilidade
  ext          TEXT,
  fingerprint  TEXT CHECK (fingerprint IS NULL OR json_valid(fingerprint)),
  source_meta  TEXT CHECK (source_meta IS NULL OR json_valid(source_meta)),
  first_seen_at TEXT NOT NULL, last_seen_at TEXT NOT NULL,
  ref_count    INTEGER NOT NULL DEFAULT 1,
  gdrive_verified_at TEXT
) WITHOUT ROWID;

CREATE TABLE file_version (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id    TEXT NOT NULL UNIQUE CHECK (length(event_id) = 36),
  observed_at TEXT NOT NULL CHECK (length(observed_at) = 27),
  sha256      TEXT NOT NULL REFERENCES artifact(sha256),
  run_id      INTEGER REFERENCES fetch_run(id) ON DELETE SET NULL,
  source_id   TEXT NOT NULL DEFAULT '',
  dataset_id  TEXT NOT NULL DEFAULT '',
  original_path TEXT NOT NULL CHECK (original_path <> '' AND substr(original_path, 1, 1) <> '/'
                                     AND instr(original_path, char(92)) = 0),
  url TEXT NOT NULL DEFAULT '', etag TEXT, last_modified TEXT, size_bytes INTEGER,
  manifest    TEXT CHECK (manifest IS NULL OR json_valid(manifest)),
  verified    INTEGER NOT NULL DEFAULT 0 CHECK (verified IN (0, 1)),
  outcome     TEXT NOT NULL DEFAULT 'inserted' CHECK (outcome IN ('inserted', 'alias')),
  gdrive_path TEXT CHECK (gdrive_path IS NULL OR (verified = 1 AND gdrive_path <> ''
                          AND substr(gdrive_path, 1, 1) <> '/' AND instr(gdrive_path, char(92)) = 0)),
  reobserved_at TEXT, reobserved_seq INTEGER,
  created_at  TEXT NOT NULL CHECK (length(created_at) = 27),
  source_modified_at TEXT, modified_source TEXT, content_type TEXT, content_length INTEGER,
  requested_url TEXT, server_date TEXT,
  key_id      TEXT REFERENCES host_key(id)                    -- NULL nas versões carregadas de um retrato
);
CREATE INDEX ix_fv_path ON file_version (original_path);
CREATE UNIQUE INDEX uq_fv_path_sha_verified ON file_version (original_path, sha256) WHERE verified = 1;
CREATE INDEX ix_fv_sha ON file_version (sha256);
CREATE INDEX ix_fv_source ON file_version (source_id, dataset_id, id);
CREATE INDEX ix_fv_last_writer ON file_version (gdrive_path, id DESC, sha256)
  WHERE verified = 1 AND outcome = 'inserted';               -- sem INCLUDE: sha256 vira 3ª coluna
CREATE INDEX ix_fv_reobserved ON file_version (source_id, reobserved_seq) WHERE reobserved_seq IS NOT NULL;
CREATE INDEX ix_fv_run ON file_version (run_id);

-- política
CREATE TABLE file_exclusion (
  sha256 TEXT PRIMARY KEY CHECK (length(sha256) = 64 AND sha256 NOT GLOB '*[^0-9a-f]*'),
  reason TEXT NOT NULL, note TEXT,
  use_previous INTEGER NOT NULL DEFAULT 0 CHECK (use_previous IN (0, 1)),
  created_at TEXT NOT NULL CHECK (length(created_at) = 27)
) WITHOUT ROWID;
CREATE TABLE file_exclusion_path (
  original_path TEXT NOT NULL CHECK (substr(original_path, 1, 1) <> '/' AND instr(original_path, char(92)) = 0),
  sha256 TEXT NOT NULL CHECK (length(sha256) = 64 AND sha256 NOT GLOB '*[^0-9a-f]*'),
  reason TEXT NOT NULL, note TEXT,
  created_at TEXT NOT NULL CHECK (length(created_at) = 27),
  PRIMARY KEY (original_path, sha256)
) WITHOUT ROWID;
CREATE INDEX ix_fep_sha ON file_exclusion_path (sha256);
CREATE TABLE lake_exception (
  path TEXT PRIMARY KEY, source_id TEXT NOT NULL, motivo TEXT NOT NULL, criado_por TEXT,
  criado_em TEXT NOT NULL CHECK (length(criado_em) = 27), expira_em TEXT
) WITHOUT ROWID;
CREATE INDEX ix_le_source ON lake_exception (source_id);

-- concessões
CREATE TABLE lease (
  name TEXT PRIMARY KEY, holder TEXT NOT NULL,
  key_id TEXT NOT NULL REFERENCES host_key(id),              -- o dono é (key_id, holder)
  acquired_at TEXT NOT NULL CHECK (length(acquired_at) = 27),
  renewed_at TEXT NOT NULL CHECK (length(renewed_at) = 27),
  expires_at TEXT NOT NULL CHECK (length(expires_at) = 27),
  details TEXT CHECK (details IS NULL OR json_valid(details))
) WITHOUT ROWID;

-- auditoria mínima das escritas de política
CREATE TABLE audit (
  id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL,
  key_id TEXT REFERENCES host_key(id), actor TEXT NOT NULL, declared TEXT,
  action TEXT NOT NULL, target_type TEXT NOT NULL, target_id TEXT NOT NULL,
  details TEXT CHECK (details IS NULL OR json_valid(details))
);

-- cache persistente da vigente
CREATE TABLE plan_cache (
  scope TEXT PRIMARY KEY,                -- 'f:<fonte>', 's:<a>\n<b>' (fontes ordenadas) ou 'a:' (todas)
  token TEXT NOT NULL,                   -- resumo dos tokens por fonte + das exclusões
  signature TEXT NOT NULL,
  plans_json TEXT NOT NULL CHECK (json_valid(plans_json)),   -- {fonte: SourcePlan.to_dict()}
  built_at TEXT NOT NULL                 -- a LRU é por built_at; sem gravar no acerto
) WITHOUT ROWID;
CREATE TABLE plan_current (
  scope TEXT NOT NULL REFERENCES plan_cache(scope) ON DELETE CASCADE,
  excluded INTEGER NOT NULL CHECK (excluded IN (0, 1)),      -- 1 = view=excluded
  original_path TEXT NOT NULL,
  version_id INTEGER NOT NULL,
  PRIMARY KEY (scope, excluded, original_path)               -- BINARY: igual à ordem do Python
) WITHOUT ROWID;
"""


def split_statements(script: str) -> tuple[str, ...]:
    """Separa um script em comandos completos, sem ``executescript``.

    ``executescript`` faz ``COMMIT`` implícito; a migração precisa rodar dentro da
    transação ``BEGIN IMMEDIATE`` para ser atômica.
    """
    statements: list[str] = []
    buffer = ""
    for line in script.splitlines(keepends=True):
        buffer += line
        if sqlite3.complete_statement(buffer):
            statement = buffer.strip()
            if statement:
                statements.append(statement)
            buffer = ""
    if buffer.strip():
        raise ValueError("script de esquema termina no meio de um comando")
    return tuple(statements)


MIGRATIONS: tuple[tuple[str, ...], ...] = (split_statements(_DDL_V1),)

#: Versão do esquema que este programa conhece (``PRAGMA user_version``).
SCHEMA_VERSION = len(MIGRATIONS)
