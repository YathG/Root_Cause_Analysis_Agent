from langgraph.graph import StateGraph, END
from rca_agent.agent.state import PipelineState
from rca_agent.agent.nodes import (
    find_incident,
    investigate,
    move_upstream,
    propose_fix,
    verify,
    route,
    route_after_find_incident,
    route_after_move,
)

def build_graph() -> StateGraph:
    """
    Constructs and compiles the 3-agent LangGraph state machine workflow:
      1. Detective   (find_incident -> investigate <-> move_upstream)
      2. Remediation (propose_fix)
      3. Verifier    (verify)
    """
    builder = StateGraph(PipelineState)

    # 1. Add nodes
    builder.add_node("find_incident", find_incident)
    builder.add_node("investigate", investigate)
    builder.add_node("move_upstream", move_upstream)
    builder.add_node("propose_fix", propose_fix)
    builder.add_node("verify", verify)

    # 2. Setup entrypoint
    builder.set_entry_point("find_incident")

    # 3. Exit cleanly when no incident is found; otherwise enter Detective loop
    builder.add_conditional_edges(
        "find_incident",
        route_after_find_incident,
        {
            "investigate": "investigate",
            "__end__": END,
        }
    )
    
    # Conditional edge from investigate: continue upstream or hand off to Remediation
    builder.add_conditional_edges(
        "investigate",
        route,
        {
            "move_upstream": "move_upstream",
            "__end__": "propose_fix"
        }
    )
    
    # Conditional edge back to investigate only if an upstream stage was found;
    # otherwise hand off to Remediation
    builder.add_conditional_edges(
        "move_upstream",
        route_after_move,
        {
            "investigate": "investigate",
            "__end__": "propose_fix"
        }
    )

    # Agent 2 (Remediation) -> Agent 3 (Verifier) -> END
    builder.add_edge("propose_fix", "verify")
    builder.add_edge("verify", END)

    # Compile the graph
    return builder.compile()

# Compile single instance
graph = build_graph()
