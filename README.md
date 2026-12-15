# Acesso na medida: a esteira de acessos da Nimbus

Esteira automatizada de admissão e desligamento construída com **Google ADK (`2.2.0`)**, **FastAPI** e **MCP**, seguindo a filosofia: **o modelo lê o pedido, a política decide o acesso e o código garante que ele aconteça uma vez só**.

---

## Arquitetura

A solução vive no pacote `esteira/` (sem importar nada de `nimbus/` e sem modificar `dados/`, `nimbus/` ou `testes/`), organizada em camadas claras:

- **Agente LLM (`esteira/agentes/leitor_pedido.py`)**: `leitor_pedido` (`google.adk.Agent`) conectado exclusivamente ao servidor MCP do diretório via `McpToolset` (`StreamableHTTPServerParams` em `http://localhost:8765/mcp`) e com `output_schema=PedidoExtraido`. Sua única responsabilidade é interpretar texto livre em português (inclusive respostas complementares do RH) e devolver campos estruturados sem inventar valores e sem escolher acessos.
- **Cliente MCP determinístico (`esteira/mcp_diretorio.py`)**: expõe o `McpToolset` para o agente e o `ClienteDiretorioMCP` (`streamable_http_client` + `ClientSession`) para o nó validador. Nenhuma parte do código lê `dados/diretorio.json` diretamente — toda consulta passa pelo servidor MCP e aparece em `var/diretorio-consultas.log`.
- **Motor de política (`esteira/politica.py`) e domínio (`esteira/dominio.py`)**: código Python puro que lê `dados/politica.json`, soma `todos + por_time + por_nivel`, separa acessos não sensíveis de sensíveis e gera o e-mail corporativo no formato `primeiro.ultimo@nimbus.dev` (normalizado sem acentos).
- **Cliente dos quatro sistemas (`esteira/sistemas_client.py`)**: cliente HTTP assíncrono (`httpx.AsyncClient`) que encapsula a idempotência específica de cada sistema (E-mail, GitHub, Chat e Nuvem), registra todas as tentativas na trilha e levanta `ErroTransitorioSistema` em falhas transitórias (`503`, `504`, rede/timeout) para acionar a `RetryConfig` nativa do ADK.
- **Plugins ADK (`esteira/plugins/`)**:
  - `ModelRetryPlugin` (`esteira/plugins/model_retry.py`): retenta respostas vazias ou `MALFORMED_RESPONSE` após chamadas de ferramenta.
  - `AuditoriaPlugin` (`esteira/plugins/auditoria.py`): captura consultas MCP (`after_tool_callback`) e a saída estruturada do `leitor_pedido` (`after_agent_callback`), contornando o comportamento do ADK em que a saída de um `Agent` não chega como saída de nó. Combinado com gravações explícitas nos nós determinísticos em SQLite, garante uma trilha completa e persistente.
- **Persistência (`esteira/storage.py` e `esteira/api/service.py`)**:
  - `var/adk_sessions.db` via `SqliteSessionService`: persiste o estado e as pausas `RequestInput` do workflow entre reinícios da API.
  - `var/esteira.db` (SQLite com `PRAGMA journal_mode=WAL` e lock assíncrono): persiste os pedidos (os 5 campos do contrato) e a trilha de auditoria em ordem cronológica.
- **API HTTP (`esteira/api/app.py`, `esteira/api/service.py`, `esteira/api/schemas.py`)**: `App` + `Runner` do ADK expostos em `http://localhost:8000` nas quatro rotas do contrato (`POST /pedidos`, `POST /pedidos/{pedido_id}/respostas`, `GET /pedidos/{pedido_id}`, `GET /pedidos/{pedido_id}/trilha`). As pausas `adk_request_input` são detectadas no histórico da sessão e retomadas via `FunctionResponse(id=interrupt_id, name="adk_request_input", response=...)`.

### Grafo do Workflow (`esteira/workflow/grafo.py`)

```mermaid
flowchart TD
    START([START]) --> PREP[preparar_contexto_node]
    PREP --> LEITOR[leitor_pedido: Agent + MCP + output_schema]
    LEITOR --> VAL[validar_pedido_node: validação determinística MCP]

    VAL -- pedir_dados --> ASK_RH[aguardar_dados_rh_node: RequestInput]
    ASK_RH --> INC_RH[incorporar_resposta_rh_node]
    INC_RH --> LEITOR

    VAL -- admissao --> POL[calcular_politica_node: dados/politica.json]
    POL --> P_EMAIL[prov_email_node]
    POL --> P_GH[prov_github_node]
    POL --> P_CHAT[prov_chat_node]
    POL --> P_NUVEM[prov_nuvem_node]
    P_EMAIL --> JOIN_NS[join_nao_sensiveis: JoinNode]
    P_GH --> JOIN_NS
    P_CHAT --> JOIN_NS
    P_NUVEM --> JOIN_NS

    JOIN_NS --> VER_SENS[verificar_sensiveis_node]
    VER_SENS -- sem_sensiveis --> FIM[finalizar_pedido_node]
    VER_SENS -- com_sensiveis --> ASK_GESTOR[aguardar_aprovacao_gestor_node: RequestInput]
    ASK_GESTOR --> DECISAO[processar_decisao_gestor_node]
    DECISAO -- recusado --> FIM
    DECISAO -- aprovado --> PS_EMAIL[prov_email_sensivel_node]
    DECISAO -- aprovado --> PS_GH[prov_github_sensivel_node]
    DECISAO -- aprovado --> PS_CHAT[prov_chat_sensivel_node]
    DECISAO -- aprovado --> PS_NUVEM[prov_nuvem_sensivel_node]
    PS_EMAIL --> JOIN_S[join_sensiveis: JoinNode]
    PS_GH --> JOIN_S
    PS_CHAT --> JOIN_S
    PS_NUVEM --> JOIN_S
    JOIN_S --> FIM

    VAL -- desligamento --> PREP_DESL[preparar_desligamento_node: universo politica.json]
    PREP_DESL --> R_EMAIL[rev_email_node]
    PREP_DESL --> R_GH[rev_github_node]
    PREP_DESL --> R_CHAT[rev_chat_node]
    PREP_DESL --> R_NUVEM[rev_nuvem_node]
    R_EMAIL --> JOIN_D[join_desligamento: JoinNode]
    R_GH --> JOIN_D
    R_CHAT --> JOIN_D
    R_NUVEM --> JOIN_D
    JOIN_D --> FIM
```

### Motivo das principais escolhas de arquitetura

- **Validação dupla (Agente com MCP + `validar_pedido_node` com cliente MCP)**: mesmo que o modelo tente aceitar um time inexistente ou omitir uma chamada de ferramenta, o nó determinístico confere time, cargo, nível e colaborador no servidor MCP, captura o gestor oficial de forma exata e barra o avanço enquanto faltar ou houver dado inválido.
- **Fan-out não-sensível antes de `aguardar_aprovacao_gestor_node`**: os 4 sistemas não-sensíveis executam em paralelo e sincronizam no `join_nao_sensiveis` antes da pausa `RequestInput`. Assim, quando a API responde `aguardando_resposta` para um perfil com sensíveis, 100% dos não-sensíveis já estão criados com segurança e o checkpoint salvo no SQLite sobrevive ao reinício da API sem race conditions.
- **Retry nativo do ADK (`RetryConfig`) + idempotência na camada HTTP**: cada nó de provisionamento e revogação usa `@node(retry_config=RETRY_SISTEMAS)` (`max_attempts=8`, backoff exponencial) sobre operações idempotentes, fazendo com que retentativas de nós inteiros após `503` ou `504` nunca gerem duplicatas.

---

## Garantias

### Garantia 1: quem decide acesso é a política

- **Onde está no código:**
  - `esteira/politica.py` — função `calcular_plano_admissao` (linhas 26–69)
  - `esteira/workflow/nodes.py` — nó `calcular_politica_node` (linhas 414–443)
- **Trecho (`esteira/politica.py`):**
  ```python
  def calcular_plano_admissao(
      time: str,
      nivel: str,
      caminho: Path = CAMINHO_POLITICA,
  ) -> tuple[PlanoAcessos, PlanoAcessos]:
      politica = carregar_politica(caminho)
      todos = politica.get("todos", {})
      do_time = politica.get("por_time", {}).get(time, {})
      do_nivel = politica.get("por_nivel", {}).get(nivel, {})
      camadas = (todos, do_time, do_nivel)
      ...
  ```
- **Por que não depende do modelo:** o agente `leitor_pedido` devolve apenas `tipo`, `pessoa`, `time`, `cargo` e `nivel`, que ainda são validados via MCP em `validar_pedido_node`. A lista final de contas, times do GitHub, canais do chat e papéis na nuvem (bem como a separação de sensíveis) é computada exclusivamente em código Python puro a partir de `dados/politica.json`, sem nenhuma consulta ao LLM e sem importar nada de `nimbus/`.

### Garantia 2: nada sensível sem o gestor

- **Onde está no código:**
  - `esteira/workflow/nodes.py` — nós `verificar_sensiveis_node` (linhas 503–508), `aguardar_aprovacao_gestor_node` (linhas 512–555) e `processar_decisao_gestor_node` (linhas 559–587)
  - `esteira/api/service.py` — `SqliteSessionService` (linha 79), `_encontrar_interrupt_pendente` (linhas 44–60) e `responder_pendencia` com `PendenciaConflitoError` / HTTP `409` (linhas 222–233)
- **Trecho (`esteira/workflow/nodes.py`):**
  ```python
  @node
  async def aguardar_aprovacao_gestor_node(ctx: Context):
      ...
      return RequestInput(
          message=mensagem,
          response_schema={
              "type": "object",
              "properties": {"aprovado": {"type": "boolean"}},
              "required": ["aprovado"],
          },
      )
  ```
- **Por que não depende do modelo:** o grafo bloqueia fisicamente o caminho dos nós `prov_*_sensivel_node` atrás de um `RequestInput` determinístico e de uma aresta condicional baseada no booleano `aprovado` enviado pela API. O gestor vem diretamente do retorno MCP de `consultar_time`. Como a sessão ADK é salva em `var/adk_sessions.db` (`SqliteSessionService`) e o pedido/pendência em `var/esteira.db`, a espera sobrevive ao reinício da API; após respondida, o `interrupt_id` recebe o `function_response` correspondente e qualquer reenvio devolve `409 Conflict` sem alterar estado.

### Garantia 3: cada acesso acontece uma vez só

- **Onde está no código:**
  - `esteira/workflow/nodes.py` — `RETRY_SISTEMAS = RetryConfig(...)` (linhas 42–49) aplicado aos nós `@node(retry_config=RETRY_SISTEMAS)`
  - `esteira/sistemas_client.py` — `provisionar_email`, `provisionar_github`, `provisionar_chat` (linhas 255–324, `Idempotency-Key` na linha 305) e `provisionar_nuvem` (linhas 327–399)
- **Trecho (`esteira/sistemas_client.py`):**
  ```python
  # Chat: chave de idempotência determinística + verificação prévia via GET
  chave_idempotencia = f"{pedido_id}:chat:{canal}:{email}"
  resp = await _requisitar(
      ...,
      metodo="POST",
      caminho=f"/chat/canais/{canal}/membros",
      json_body={"email": email},
      headers={"Idempotency-Key": chave_idempotencia},
  )

  # Nuvem: Read-Before-Write obrigatório antes de todo POST (inclusive retries)
  consulta = await _requisitar(
      ..., metodo="GET", caminho="/nuvem/papeis", params={"email": email}
  )
  existentes = {a.get("papel") for a in consulta.json().get("atribuicoes", [])}
  if papel in existentes:
      ...
      criados.append(f"nuvem:{papel}")
      continue
  ```
- **Por que não depende do modelo:** nenhuma escrita nos sistemas é feita por ferramenta de LLM. Todo provisionamento roda em código assíncrono determinístico: no E-mail aceita `201`/`409` com `GET` prévio; no GitHub usa `PUT` idempotente; no Chat envia `Idempotency-Key` determinística por pedido/canal/e-mail + `GET` prévio; na Nuvem executa `GET /nuvem/papeis?email=...` antes de toda chamada `POST`. Mesmo quando a nuvem grava e devolve `504 grava_e_falha`, na retentativa do `RetryConfig` o `GET` detecta o papel já existente e evita um segundo `POST`, garantindo zero chamadas com efeito `duplicado`.

### Garantia 4: os quatro sistemas em paralelo

- **Onde está no código:**
  - `esteira/workflow/grafo.py` — fan-out paralelo e `JoinNode` na admissão (`join_nao_sensiveis`, linhas 39 e 67–80; `join_sensiveis`, linhas 40 e 87–104) e no desligamento (`join_desligamento`, linhas 41 e 106–116)
  - `esteira/sistemas_client.py` — chamadas I/O 100% assíncronas com `httpx.AsyncClient`
- **Trecho (`esteira/workflow/grafo.py`):**
  ```python
  (
      calcular_politica_node,
      (
          prov_email_node,
          prov_github_node,
          prov_chat_node,
          prov_nuvem_node,
      ),
      join_nao_sensiveis,
      verificar_sensiveis_node,
      {
          "sem_sensiveis": finalizar_pedido_node,
          "com_sensiveis": aguardar_aprovacao_gestor_node,
      },
  )
  ```
- **Por que não depende do modelo:** a topologia de fan-out e sincronização (`JoinNode`) é definida estaticamente na construção do grafo `Workflow` do Google ADK, executando os quatro nós `async def` de forma concorrente no event loop e só avançando para o passo seguinte quando todos os quatro ramos concluem.

### Garantia 5: desligamento não deixa sobra

- **Onde está no código:**
  - `esteira/politica.py` — `listar_universo_politica` (linhas 72–92)
  - `esteira/workflow/nodes.py` — `preparar_desligamento_node` (linhas 642–664) e nós paralelos `rev_email_node`, `rev_github_node`, `rev_chat_node`, `rev_nuvem_node` com `retry_config=RETRY_SISTEMAS` (linhas 667–702)
  - `esteira/sistemas_client.py` — `revogar_email`, `revogar_github`, `revogar_chat` e `revogar_nuvem` (linhas 407–609)
- **Trecho (`esteira/sistemas_client.py`):**
  ```python
  async def revogar_nuvem(pedido_id: str, email: str, ...) -> list[str]:
      consulta = await _requisitar(
          ..., metodo="GET", caminho="/nuvem/papeis", params={"email": email}
      )
      for atr in consulta.json().get("atribuicoes", []):
          resp = await _requisitar(
              ..., metodo="DELETE", caminho=f"/nuvem/papeis/{atr['id']}"
          )
  ```
- **Por que não depende do modelo:** uma vez identificado e confirmado o colaborador via MCP (`consultar_colaborador`), o desligamento varre deterministicamente todos os times do GitHub e canais de chat declarados em `dados/politica.json`, remove a conta de e-mail e consulta `GET /nuvem/papeis?email=...` para revogar cada atribuição pelo seu `id` (incluindo papéis sensíveis como `deploy-producao`). Todas as chamadas filtram estritamente pelo e-mail do desligado (nunca tocando outros colaboradores) e usam `RetryConfig` para insistir quando um sistema está temporariamente fora do ar.

---

## Como rodar

### Pré-requisitos

- **Python 3.12+**
- **[uv](https://docs.astral.sh/uv/)**
- Chave da API do **Google AI Studio** (`GOOGLE_API_KEY`)

### 1. Instalar dependências

Na raiz do repositório:

```bash
uv sync
```

### 2. Configurar variáveis de ambiente

Copie o arquivo de exemplo e preencha sua chave do Google AI Studio:

```bash
cp .env.example .env
```

Variáveis do `.env`:

| Variável | Obrigatória | Padrão | Descrição |
|---|---|---|---|
| `GOOGLE_API_KEY` | Sim | — | Chave da API do Google AI Studio para o modelo Gemini |
| `GEMINI_MODEL` | Não | `gemini-3.5-flash-lite` | Modelo Gemini usado pelo agente `leitor_pedido` (pode trocar por `gemini-3.5-flash` ou outro modelo ativo) |
| `NIMBUS_SISTEMAS_URL` | Não | `http://localhost:8100` | Endereço dos sistemas simulados da Nimbus |
| `NIMBUS_DIRETORIO_MCP_URL` | Não | `http://localhost:8765/mcp` | Endereço do servidor MCP do diretório |
| `ESTEIRA_DATA_DIR` | Não | `var` | Diretório local dos bancos SQLite (`esteira.db` e `adk_sessions.db`) |

### 3. Subir os serviços da Nimbus e a API

Em **três terminais separados**, sempre a partir da raiz do projeto:

**Terminal 1 — Sistemas simulados (`http://localhost:8100`):**
```bash
uv run nimbus-sistemas
```

**Terminal 2 — Servidor MCP do diretório (`http://localhost:8765/mcp`):**
```bash
uv run nimbus-diretorio
```

**Terminal 3 — API da esteira de acessos (`http://localhost:8000`):**
```bash
uv run esteira-api
```

### 4. Exemplos de uso da API

Abrir um pedido:
```bash
curl -X POST http://localhost:8000/pedidos \
  -H "Content-Type: application/json" \
  -d '{"texto": "Admissão da Carla Mendes, engenheira de software plena no time de Risco, início em 10/03."}'
```

Responder uma pendência (`dado_faltante` ou `aprovacao`):
```bash
curl -X POST http://localhost:8000/pedidos/<pedido_id>/respostas \
  -H "Content-Type: application/json" \
  -d '{"pendencia_id": "<pendencia_id>", "resposta": {"aprovado": true}}'
```

Consultar um pedido e sua trilha de auditoria:
```bash
curl http://localhost:8000/pedidos/<pedido_id>
curl http://localhost:8000/pedidos/<pedido_id>/trilha
```
