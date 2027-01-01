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
- Reconstrução interrompida retomada: uma rodada retomada cuja conversão era uma
  reconstrução continua o mesmo run do `lake_build` (pula o que já converteu, reconverte
  o resto com `force`), em vez de recomeçar do zero. Vale quando o `quantilica-analytics`
  da geração expõe `RESUMES_FORCED_RUN`; a capacidade é conferida no Python da geração
  e, sem ela, o run recomeça do zero como antes. O piso do analytics é a 0.29.0, a
  primeira com a capacidade, e o do `quantilica-core` é a 0.43.0.
- Gerações do ambiente com lock exato, conferências antes da troca e ponteiro atômico.
- Configuração em `runner.toml` com validação campo a campo, tabelas de fontes e de
  custos e unidades do systemd geradas sem ativar nada. <!-- hygiene-ok -->
- Campo `dados_pessoais` na tabela de fontes e aviso no `setup` quando alguma fonte
  escolhida identifica pessoas naturais (não bloqueia, não pede resposta e não muda o
  código de saída). A redistribuição restrita segue exigindo aceite.
- Documentação da regra das chaves: fontes que gravam no mesmo caminho com o mesmo
  conteúdo precisam estar na lista de coleta da mesma chave.

### Alterado

- A mensagem do 403 de lote por fonte fora da lista de coleta diz o que fazer; o
  código de status e o formato do corpo do erro não mudam.
- O `geracao.json` e a tela do `update` listam só os pacotes que o lock instala nesta
  plataforma: as entradas com marcador que não vale aqui (outro sistema ou outro
  Python) saem da lista e da contagem. O lock em si não muda, e o `lock` segue
  contando todas as entradas. Passa a depender de `packaging`.
- Os índices do `uv lock` vão pelas variáveis `UV_DEFAULT_INDEX`, `UV_INDEX` e
  `UV_INDEX_STRATEGY`, e não mais pela linha de comando: uma credencial na URL do
  índice deixa de aparecer no `argv` do processo e na mensagem de falha.
- Classificador do Python 3.14 no `pyproject.toml`.
- A regra de fronteira de `generations` ganhou uma exceção: o módulo pode importar
  `packaging`, só para os marcadores do lock. Nos demais módulos e para outros
  terceiros, a regra não muda (decidido em 31/12/2026; ver `tests/test_boundaries.py`).

### Pendente

- O `--help` dos subcomandos carrega `pydantic` com o `typer` 0.35 ou mais novo: é o
  próprio `typer` que o importa para converter os parâmetros (com o 0.20 não carrega).
  Nenhum módulo do runner o importa; só o `runner --help` segue leve.
- O `status` abre o ledger embutido com uma transação de escrita na chave local
  (`ensure_local_key`); ficar só leitura pede um modo somente leitura no servidor.

- A coleta de produção: o pacote traz só a interface e o ponto de extensão.
