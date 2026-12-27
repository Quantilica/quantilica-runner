# Changelog

Todas as mudanças notáveis deste projeto serão documentadas neste arquivo.

O formato segue [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/),
e este projeto adere ao [Semantic Versioning](https://semver.org/lang/pt-BR/).

## [Não lançado]

### Adicionado

- Esqueleto do repositório.
- Servidor de ledger embutido sobre SQLite, com chaves de host, lote, plano, vigentes,
  concessões, exclusões e exceções, e a suíte de contrato que o confere por URL.
- `quantilica runner run`: rodada por fonte com trava, pools, controle de disco, tempo
  limite, repetição, retomada, preparo, coleta, registro, conversão e resumo.
- `quantilica runner status`, `units`, `setup`, `lock` e `update` (com `--voltar`).
- Depósito por conteúdo com hardlink, visão da fonte e build com auditoria e decisão de
  reconstruir por mudança de contrato do conversor.
- Gerações do ambiente com lock exato, conferências antes da troca e ponteiro atômico.
- Configuração em `runner.toml` com validação campo a campo, tabelas de fontes e de
  custos e unidades do systemd geradas sem ativar nada.

### Pendente

- A coleta de produção: o pacote traz só a interface e o ponto de extensão.
