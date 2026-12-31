import sys

# Ensure UTF-8 output encoding for Windows terminals
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")

from rca_agent.agent import graph
from rca_agent.config import settings

def main():
    print("====================================================")
    print("Starting DataOps 3-Agent RCA LangGraph Workflow")
    print(f"Adapter: {settings.environment.upper()} | LLM Mode: {'MOCK' if settings.llm_mock_mode else 'LIVE'}")
    print("====================================================")
    
    try:
        # Run 3-agent graph (Detective -> Remediation -> Verifier)
        result = graph.invoke({})

        mode = result.get("llm_mode", "live").upper()
        rc = result.get("root_cause_report") or {}
        origin = rc.get("origin") or {}
        fix = result.get("fix_proposal") or {}
        ver = result.get("verification") or {}
        grounding = ver.get("grounding") or {}
        blast = ver.get("blast_radius") or []

        print(f"\n[MODE: {mode}]")

        print("\n" + "=" * 20 + " 1. DETECTIVE (ROOT CAUSE) " + "=" * 20)
        print(f"Status     : {rc.get('status', 'unknown').upper()}")
        print(f"Summary    : {rc.get('summary') or result.get('diagnosis', 'No diagnosis returned.')}")
        print(f"Origin     : {origin.get('table') or 'N/A'} | {origin.get('pipeline') or 'N/A'} ({origin.get('stage') or 'N/A'})")
        if rc.get("root_cause"):
            print(f"Root Cause : {rc['root_cause']}")
        for bullet in rc.get("evidence") or []:
            print(f"  - {bullet}")

        print("\n" + "=" * 19 + " 2. REMEDIATION (PROPOSED FIX) " + "=" * 18)
        print(f"Summary    : {fix.get('summary', 'N/A')}")
        print(f"Action     : {fix.get('fix_action', 'N/A')}")
        print(f"Location   : {fix.get('file_path') or 'N/A'} ({fix.get('location') or 'N/A'})")
        if fix.get("before"):
            print(f"Before     : {fix['before']}")
        if fix.get("after"):
            print(f"After      : {fix['after']}")
        if fix.get("rerun_stages"):
            print(f"Re-run     : {' -> '.join(fix['rerun_stages'])}")
        if fix.get("explanation"):
            print(f"Notes      : {fix['explanation']}")

        print("\n" + "=" * 19 + " 3. VERIFIER (SAFETY & IMPACT) " + "=" * 18)
        print(f"Verdict    : {ver.get('verdict', 'unknown').upper()}")
        print(f"Confidence : {ver.get('confidence', 0)}%")
        print(f"Risk       : {ver.get('risk', 'unknown').upper()}")
        print(f"Decision   : {ver.get('decision', 'N/A')}")
        print(f"Grounding  : origin_table_exists={grounding.get('origin_table_exists')}, fix_snippet_matches_code={grounding.get('fix_snippet_matches_code')}")
        print(f"Blast      : {', '.join(blast) if blast else 'None detected'}")
        if ver.get("verification_sql"):
            print(f"Check SQL  : {ver['verification_sql']}")
        if ver.get("notes"):
            print(f"Notes      : {ver['notes']}")
        print("=" * 67)
        
    except Exception as e:
        print(f"\nError running agent: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    main()
