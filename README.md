JUVIX-PYTHON-LIBRARY — README.md (Plain Text)
​JUVIX-PYTHON-LIBRARY
​Autonomous AI Agent Governance and Deterministic Runtime Kernel Powered by SentixCore (v3.1)
Developed by: SYNTH.AI Research Center — M Taju (Founder & CEO, Synth AI)
​Overview
​JUVIX-PYTHON-LIBRARY (Juvix) is an enterprise-grade Python governance and execution framework powered at its core by SentixCore (sentix_core.py, v3.1) as its primary governance kernel. To guarantee safety, deterministic reliability, and strict resource control when orchestrating complex autonomous AI agents and asynchronous workflows, Juvix builds directly on the deterministic execution logic of SentixKernel.
​In short, Juvix serves as the user- and developer-facing Python library interface, while SentixCore (sentix_core.py) operates underneath as the core engine and governance kernel—managing every function invocation, state transition, token budget check, and circuit breaker policy.
​Key Capabilities & Architecture
​The underlying SentixCore (SentixKernel) governance kernel inside Juvix enforces layered runtime protection and deterministic governance:
​Upfront Token & Resource Budget (consume_token_budget / SentixBudgetError): Before any function executes, token consumption (cost_tokens) is verified atomically under an asyncio.Lock. Once the configured token_budget is exhausted, execution halts immediately with SentixBudgetError, preventing runaway compute costs and infinite agent loops.
​Thread-Safe Circuit Breaker (CircuitState: CLOSED, OPEN, HALF_OPEN): Tracks consecutive failures independently per function (qualname). When failures exceed circuit_break_threshold, the circuit transitions to OPEN and blocks further calls for circuit_break_reset_sec seconds (SentixCircuitOpenError). After the cooldown window, it enters HALF_OPEN and permits a bounded number of probe calls (half_open_max_calls) to verify recovery.
​Human-in-the-Loop (HITL) Interruption (hitl_checker / SentixHITLError): High-risk or sensitive operations can require explicit human sign-off via an asynchronous hitl_checker hook prior to execution. If rejected, SentixHITLError is raised and execution aborts safely without polluting the circuit breaker's failure counter.
​Isolated State Simulation & Atomic Commit (StateProtocol / _commit_state): Prior to every execution, input arguments and the Pydantic StateProtocol model are deep-copied (copy.deepcopy) into an isolated sandbox. Mutations are committed (_commit_state) back to the live state only after both pre-flight and post-flight validations succeed—preventing partial or corrupted state on failed attempts.
​Pre-Flight & Post-Flight Validation (SentixValidationError): Enforces input and output invariants through global, dynamic (add_pre_validator / add_post_validator), and decorator-scoped validators.
​Supervisor Decision Engine, Self-Healing & Fallback: _supervisor_decide classifies failure modes (FailureReason) to determine retry eligibility with exponential backoff and jitter. Before retrying, a healer function can automatically repair malformed inputs (Self-Healing) and re-validate them (revalidate_after_heal), while a fallback handler supplies a safe degraded result if all retries are exhausted.
​Observability, Audit Logging & State History: Provides built-in OpenTelemetry-compatible span tracing (SentixCore-v3.1), a bounded audit trail (audit_log) with audit_sanitizer redaction, supervisor alerting (supervisor_alert), and a complete history of state mutations (StateTransition / get_state_history).
​Setup & Installation
​1. Prerequisites
​Python 3.9 or higher
​pydantic (v2+) and typing_extensions
​2. Installation via pip
​Install directly from the GitHub repository using pip:
​git clone https://github.com/mtaju0231/JUVIX-PYTHON-LIBRARY.git
cd JUVIX-PYTHON-LIBRARY
pip install -e .
pip install pydantic typing_extensions
​Note: Inside the package, the core governance kernel module is maintained as sentix_core.py. You can also place sentix_core.py directly in your project directory and import SentixKernel standalone.
​Usage Example
​The example below demonstrates how to initialize Juvix's core SentixCore (SentixKernel) kernel and safely govern an autonomous agent task with token budgets, circuit breakers, HITL approval, and pre/post-flight state validation:
​import asyncio
from typing import Any, Dict, Tuple
from sentix_core import (
SentixKernel,
StateProtocol,
SentixBudgetError,
SentixCircuitOpenError,
SentixHITLError,
SentixValidationError,
)
​1. Pydantic-backed safe agent state model
​class AgentState(StateProtocol):
task_name: str
risk_score: float
completed: bool = False
​2. Pre-flight and post-flight validators
​def validate_risk(state: Dict[str, Any]) -> bool:
return state.get("risk_score", 1.0) <= 0.7
​def validate_output(result: Dict[str, Any]) -> bool:
return result.get("status") == "approved"
​3. Human-in-the-Loop (HITL) approval check
​async def hitl_approval(qualname: str, args: Tuple[Any, ...], kwargs: Dict[str, Any]) -> bool:
print(f"[HITL Review] Approval requested for: {qualname}")
return True  # Return True if approved, False to halt safely
​4. Configure Juvix's core SentixCore kernel
​kernel = SentixKernel(
token_budget=1000,
circuit_break_threshold=3,
circuit_break_reset_sec=30.0,
max_retries=2,
hitl_checker=hitl_approval,
pre_validators=[validate_risk],
post_validators=[validate_output],
)
​5. Governed autonomous agent task
​@kernel.govern(cost_tokens=150, require_hitl=True)
async def execute_agent_action(state: AgentState, action: str) -> Dict[str, Any]:
state.completed = True
return {"status": "approved", "action": action, "task": state.task_name}
​async def main() -> None:
initial_state = AgentState(task_name="deploy_model_v2", risk_score=0.35)
try:
outcome = await execute_agent_action(initial_state, action="promote_canary")
print("Execution Succeeded:", outcome)
print("Committed State:", initial_state.model_dump())
except (SentixBudgetError, SentixCircuitOpenError, SentixHITLError, SentixValidationError) as err:
print(f"Governance Halted Execution: {type(err).name} -> {err}")
​if name == "main":
asyncio.run(main())
​Architecture Governance (6-Stage Execution Pipeline)
​Every @kernel.govern-decorated operation in Juvix passes through SentixCore's deterministic 6-stage governance pipeline:
​1. Stage 1 — Upfront Budget & Circuit Gate: Acquires asyncio.Lock, checks CircuitState (CLOSED / HALF_OPEN), and atomically reserves cost_tokens via consume_token_budget before any user logic runs.
​2. Stage 2 — Human-in-the-Loop (HITL) Gate: If require_hitl=True, awaits hitl_checker. Rejection raises SentixHITLError and exits cleanly without incrementing circuit failure counts.
​3. Stage 3 — Isolated State Sandbox: Deep-copies (copy.deepcopy) all input arguments and StateProtocol instances so execution runs in complete isolation from live memory.
​4. Stage 4 — Pre-Flight Validation: Runs global, dynamic, and decorator-scoped pre-validators against the sandboxed inputs; any violation raises SentixValidationError.
​5. Stage 5 — Supervised Execution, Self-Healing & Retry: Executes the target coroutine inside an OpenTelemetry-style trace span. On failure, _supervisor_decide evaluates FailureReason, optionally invokes healer + revalidate_after_heal, and retries with exponential backoff and jitter—or routes to fallback.
​6. Stage 6 — Post-Flight Validation & Atomic State Commit: Validates execution outputs via post-validators, atomically commits sandboxed state mutations (_commit_state), records StateTransition and audit_log entries, and updates circuit breaker health.
