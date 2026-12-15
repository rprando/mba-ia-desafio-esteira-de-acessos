"""Montagem do grafo do Workflow da esteira de acessos da Nimbus no Google ADK."""

from __future__ import annotations

from google.adk import Agent, Workflow
from google.adk.workflow import JoinNode, START

from esteira.agentes.leitor_pedido import leitor_pedido_agent
from esteira.workflow.nodes import (
    aguardar_aprovacao_gestor_node,
    aguardar_dados_rh_node,
    calcular_politica_node,
    finalizar_pedido_node,
    incorporar_resposta_rh_node,
    preparar_contexto_node,
    preparar_desligamento_node,
    processar_decisao_gestor_node,
    prov_chat_node,
    prov_chat_sensivel_node,
    prov_email_node,
    prov_email_sensivel_node,
    prov_github_node,
    prov_github_sensivel_node,
    prov_nuvem_node,
    prov_nuvem_sensivel_node,
    rev_chat_node,
    rev_email_node,
    rev_github_node,
    rev_nuvem_node,
    validar_pedido_node,
    verificar_sensiveis_node,
)


def criar_workflow_esteira(leitor_agent: Agent | None = None) -> Workflow:
    """Constrói o Workflow em grafo com fan-out paralelo, JoinNode e RequestInput."""
    agente = leitor_agent or leitor_pedido_agent

    join_nao_sensiveis = JoinNode(name="join_nao_sensiveis")
    join_sensiveis = JoinNode(name="join_sensiveis")
    join_desligamento = JoinNode(name="join_desligamento")

    return Workflow(
        name="esteira_acessos_nimbus",
        description=(
            "Esteira de admissão e desligamento da Nimbus com validação via MCP, "
            "política determinística, provisionamento paralelo, idempotência e "
            "aprovação humana para acessos sensíveis."
        ),
        edges=[
            # 1. Entrada -> Leitura LLM (MCP) -> Validação determinística (MCP)
            (
                START,
                preparar_contexto_node,
                agente,
                validar_pedido_node,
                {
                    "pedir_dados": aguardar_dados_rh_node,
                    "admissao": calcular_politica_node,
                    "desligamento": preparar_desligamento_node,
                },
            ),
            # 2. Loop de coleta de dados faltantes/inválidos com o RH
            (aguardar_dados_rh_node, incorporar_resposta_rh_node, agente),
            # 3. Admissão: 4 sistemas não-sensíveis em paralelo -> JoinNode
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
            ),
            # 4. Aprovação humana dos sensíveis -> fan-out paralelo -> JoinNode -> fim
            (
                aguardar_aprovacao_gestor_node,
                processar_decisao_gestor_node,
                {
                    "recusado": finalizar_pedido_node,
                    "aprovado": (
                        prov_email_sensivel_node,
                        prov_github_sensivel_node,
                        prov_chat_sensivel_node,
                        prov_nuvem_sensivel_node,
                    ),
                },
            ),
            (
                (
                    prov_email_sensivel_node,
                    prov_github_sensivel_node,
                    prov_chat_sensivel_node,
                    prov_nuvem_sensivel_node,
                ),
                join_sensiveis,
                finalizar_pedido_node,
            ),
            # 5. Desligamento: 4 sistemas em paralelo -> JoinNode -> fim
            (
                preparar_desligamento_node,
                (
                    rev_email_node,
                    rev_github_node,
                    rev_chat_node,
                    rev_nuvem_node,
                ),
                join_desligamento,
                finalizar_pedido_node,
            ),
        ],
    )


esteira_workflow = criar_workflow_esteira()
