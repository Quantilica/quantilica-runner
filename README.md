# quantilica-runner

Cliente de operação público da Quantilica: um servidor de ledger embutido
(SQLite, sem framework web) e a execução de rotinas de ingestão sobre ele.

**Estado:** em desenvolvimento. Ainda não há versão publicada.

## Instalação

Requer Python 3.12 ou mais novo e o [`uv`](https://docs.astral.sh/uv/).

Ainda não há versão do runner publicada no PyPI. Por enquanto, instale a partir de um
checkout, junto do comando `quantilica` (pacote `quantilica-cli`, que está no PyPI):

```
git clone https://github.com/Quantilica/quantilica-runner.git
uv tool install quantilica-cli --with ./quantilica-runner
quantilica runner --help
```

A conversão para o lake precisa do extra `lake`, que traz o `quantilica-analytics`.
Esse pacote não está no PyPI: passe o índice público da Quantilica na instalação:

```
uv tool install quantilica-cli --index https://index.quantilica.com/simple/ \
  --with "./quantilica-runner[lake]"
```

## O que existe

O pacote entra no `quantilica` como o grupo de comandos `quantilica runner`
(entry point `quantilica.commands`).

| Comando | O que faz |
|---|---|
| `quantilica runner run FONTE` | Uma rodada da fonte: preparo, coleta, registro, conversão e resumo. Trava por fonte, pools de recursos, controle de disco, tempo limite, repetição e retomada de rodada interrompida. |
| `quantilica runner status` | Estado de cada fonte, geração em uso e espaço livre (`--json`, `--auditar`). |
| `quantilica runner setup` | Confere os pré-requisitos, grava o `runner.toml` e monta a primeira geração. Não ativa nada no systemd: imprime os comandos. <!-- hygiene-ok --> |
| `quantilica runner units --destino PASTA` | Escreve as unidades do systemd. Não habilita nem inicia nenhuma. <!-- hygiene-ok --> |
| `quantilica runner lock --saida ARQ` | Resolve as dependências nos índices e grava o `pylock.toml`. |
| `quantilica runner update` | Monta uma geração a partir do lock, confere, troca de forma atômica e volta para a anterior com `--voltar` (`--dry-run`, `--forcar`, `--manter`, `--esperar`). |

Também fazem parte do pacote:

- o servidor de ledger embutido (`quantilica.runner.ledger`), sobre o `sqlite3` da
  biblioteca padrão, com chaves de host, lote, plano, versões vigentes, concessões,
  exclusões e exceções;
- o depósito por conteúdo (objetos somente leitura, ligados por hardlink) e a visão
  da fonte montada a partir dele;
- o build da fonte (conversão em processo filho, auditoria e relatórios) e a decisão
  de reconstruir quando o contrato do conversor muda (uma reconstrução interrompida
  retoma o mesmo run quando o analytics da geração sabe retomar run com `force`; sem
  isso, recomeça do zero);
- gerações do ambiente (uma pasta por lock, ponteiro `atual` trocado de forma
  atômica) com conferências antes da troca.

A suíte de contrato do ledger fica em `tests/contract` e roda contra o servidor
embutido ou, por URL, contra outro servidor compatível.

## Configuração

O arquivo é o `runner.toml`, procurado em `--config`, na variável
`QUANTILICA_RUNNER_CONFIG` ou em `~/.config/quantilica/runner.toml`. Tabelas:
`host`, `dados`, `indice`, `ledger`, `limites`, `repeticao`, `replica` e uma tabela
`fontes.<id>` por fonte (papéis `coletar` e `converter`, horário, tempo limite, pool,
ambiente e parâmetros do build). Chave desconhecida é erro, com sugestão da mais
parecida. A tabela de fontes e a de custos vêm no pacote (`data/`).

### Fontes com condições

A tabela de fontes marca duas condições, que são independentes:

- **Redistribuição restrita** (`restricao`): a fonte não pode ser redistribuída. O
  `setup` exige aceite explícito (`--aceito-restricao <fonte>`, ou a pergunta no modo
  interativo), e o `runner.toml` registra `aceite_restricao = true`. Sem o aceite, a
  configuração é recusada.
- **Dados pessoais** (`dados_pessoais`): algum conjunto de dados da fonte identifica
  pessoas naturais (nome, CPF, mesmo mascarado, ou identificador direto equivalente).
  O `setup` só avisa, listando as fontes escolhidas: não pede aceite, não bloqueia e
  não muda o código de saída. Os dados são públicos na origem, mas quem opera a
  instalação responde pelo tratamento (LGPD), por quem acessa a pasta de dados e por
  qualquer redistribuição.

Microdados individuais desidentificados (sem nome nem documento) não levam a marca de
dados pessoais, mas pedem o mesmo cuidado de quem os cruza com outras bases.

### Chaves de host e fontes que dividem caminho

Cada chave do ledger tem uma lista de coleta. O servidor recusa com 403, sem gravar
nada, o item de lote que repete o par (caminho, sha256) ou o `event_id` de uma versão
de fonte que está fora da lista de coleta da chave que envia. Portanto, **fontes que
gravam no mesmo caminho com o mesmo conteúdo precisam estar na lista de coleta da
mesma chave**, o que na prática significa ser coletadas pelo mesmo host. Compartilhar
só o caminho, com conteúdo diferente, não é recusado.

## Códigos de saída do `run`

| Código | Significado |
|---|---|
| 0 | rodada concluída |
| 1 | falhou |
| 2 | uso incorreto |
| 3 | concluída com parte das etapas degradada |
| 20 | reconstrução pendente de confirmação (`--confirmar-reconstrucao`) |
| 75 | não rodou (fonte ocupada, atualização em curso ou disco cheio: tenta depois) |
| 78 | configuração inválida |
| 124 | tempo limite |
| 129, 130, 143 | encerrada por sinal (HUP, INT, TERM) |

## O que ainda não existe

- **A coleta de produção.** O pacote define a interface de coleta e o ponto de
  extensão (`quantilica.runner.collection`), mas não traz implementação: sem ela, uma
  fonte que precisa coletar termina com erro de configuração (78). A conversão só vê
  versões registradas e verificadas no ledger; hoje isso exige a coleta (ou outro
  host que registre as versões). Sem versões registradas, a rodada termina sem
  converter nada.
- O servidor do ledger não tem comando próprio nem modo exposto na rede; é embutido.
- Não há versão publicada nem índice com o pacote.

## Desenvolvimento

```bash
uv sync
uv run pytest -q -m "not slow"   # a suíte rápida
uv run pytest -q                  # inclui os testes de volume
uv run ruff check . && uv run ruff format --check . && uv run pyright
```

Marcas de teste: `slow` (volume sintético), `contract`, `embedded_only`, `lake`
(precisa do analytics e do pyarrow), `systemd` (precisa do `systemd-analyze`), <!-- hygiene-ok -->
`real_fetcher` e `network` (reservas: nenhum teste as usa hoje e nunca rodam por padrão) e `fs_real` (precisa de
`QUANTILICA_TEST_FS_DIR` apontando para o sistema de arquivos a verificar).

## Gerações e o cache do `uv`

O `uv` instala por hardlink a partir do seu cache. Ao selar uma geração como somente
leitura, os arquivos que dividem o inode com o cache (e com qualquer outro ambiente do
mesmo usuário montado a partir dele, como o de um `uv tool` ou de um venv de
desenvolvimento) também perdem a permissão de escrita. Para evitar o efeito, use um
cache do `uv` exclusivo do runner ou monte com `UV_LINK_MODE=copy`.

## Licença

MIT. Veja [LICENSE](LICENSE).
