"""
SentixCore Runtime Kernel (v3.1 - Autonomous Governance Edition - Bug-Fixed)
Author: M Taju, Founder & CEO, Synth AI
"""

import asyncio
import copy
import inspect
import random
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import (
    Any,
    Awaitable,
    Callable,
    Deque,
    Dict,
    List,
    Optional,
    Tuple,
    TypeVar,
    Union,
)
from pydantic import BaseModel
from typing_extensions import ParamSpec

P = ParamSpec("P")
R = TypeVar("R")

ValidatorFn = Callable[[Any], Union[bool, Any]]
HealerFn = Callable[
    [Callable[..., Any], Exception, Tuple[Any, ...], Dict[str, Any]],
    Union[Tuple[Tuple[Any, ...], Dict[str, Any]], Any],
]
FallbackFn = Callable[[Exception, Tuple[Any, ...], Dict[str, Any]], Any]
SupervisorAlertFn = Callable[[Dict[str, Any]], Any]
SanitizerFn = Callable[[Dict[str, Any]], Dict[str, Any]]
HITLCheckFn = Callable[[str, Tuple[Any, ...], Dict[str, Any]], Awaitable[bool]]


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class FailureReason(str, Enum):
    VALIDATION_ERROR = "validation_error"
    TIMEOUT_ERROR = "timeout_error"
    CIRCUIT_OPEN = "circuit_open"
    HITL_INTERRUPTED = "hitl_interrupted"
    TOKEN_EXHAUSTED = "token_exhausted"
    HEAL_VALIDATION_FAILED = "heal_validation_failed"
    UNHANDLED_EXCEPTION = "unhandled_exception"


@dataclass
class SupervisorDecision:
    should_retry: bool
    should_heal: bool
    reason: FailureReason
    backoff_sec: float = 0.0
    degrade_hint: bool = False


@dataclass
class StateTransition:
    timestamp: float
    target: str = ""
    action: str = ""
    input_state: Dict[str, Any] = field(default_factory=dict)
    output_state: Dict[str, Any] = field(default_factory=dict)
    co_thought: str = ""


class SentixError(Exception):
    """Base exception for SentixCore."""


class SentixValidationError(SentixError):
    """Custom exception raised when validation fails."""


class SentixCircuitOpenError(SentixError):
    """Raised when the circuit breaker is open."""


class SentixTimeoutError(SentixError):
    """Raised when execution or validation exceeds timeout."""


class SentixHITLError(SentixError):
    """Raised when execution is interrupted by Human-in-the-Loop."""


class SentixBudgetError(SentixError):
    """Raised when resource token budget is exhausted."""


class StateProtocol(BaseModel):
    def snapshot(self) -> Dict[str, Any]:
        return copy.deepcopy(self.model_dump())


class SentixKernel:
    def __init__(
        self,
        max_retries: int = 3,
        base_backoff_sec: float = 0.25,
        max_backoff_sec: float = 5.0,
        backoff_jitter_sec: float = 0.1,
        timeout_sec: Optional[float] = None,
        max_concurrency: Optional[int] = None,
        circuit_break_threshold: int = 5,
        circuit_break_reset_sec: float = 30.0,
        half_open_max_calls: int = 1,
        max_audit_entries: int = 1000,
        revalidate_after_heal: bool = True,
        token_budget: Optional[int] = None,
        pre_validators: Tuple[ValidatorFn, ...] = (),
        post_validators: Tuple[ValidatorFn, ...] = (),
        healer: Optional[HealerFn] = None,
        fallback: Optional[FallbackFn] = None,
        supervisor_alert: Optional[SupervisorAlertFn] = None,
        audit_sanitizer: Optional[SanitizerFn] = None,
        hitl_checker: Optional[HITLCheckFn] = None,
    ):
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if circuit_break_threshold < 1:
            raise ValueError("circuit_break_threshold must be >= 1")
        if half_open_max_calls < 1:
            raise ValueError("half_open_max_calls must be >= 1")
        if max_concurrency is not None and max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        if max_audit_entries < 1:
            raise ValueError("max_audit_entries must be >= 1")

        self.max_retries = max_retries
        self.base_backoff_sec = max(0.0, base_backoff_sec)
        self.max_backoff_sec = max(self.base_backoff_sec, max_backoff_sec)
        self.backoff_jitter_sec = max(0.0, backoff_jitter_sec)
        self.timeout_sec = timeout_sec
        self.max_concurrency = max_concurrency
        self.circuit_break_threshold = circuit_break_threshold
        self.circuit_break_reset_sec = max(0.1, circuit_break_reset_sec)
        self.half_open_max_calls = half_open_max_calls
        self.max_audit_entries = max_audit_entries
        self.revalidate_after_heal = revalidate_after_heal

        self.tracer_provider: Dict[str, Any] = {"enabled": True, "service": "SentixCore-v3.1"}

        self._dynamic_pre_validators: Dict[str, List[ValidatorFn]] = {}
        self._dynamic_post_validators: Dict[str, List[ValidatorFn]] = {}
        self.pre_validators = list(pre_validators)
        self.post_validators = list(post_validators)

        self.token_budget = token_budget
        self.tokens_consumed = 0
        self._budget_lock = asyncio.Lock()

        self.healer = healer
        self.fallback = fallback
        self.supervisor_alert = supervisor_alert
        self.audit_sanitizer = audit_sanitizer
        self.hitl_checker = hitl_checker

        self.failure_counts: Dict[str, int] = {}
        self.circuit_state: Dict[str, CircuitState] = {}
        self.circuit_open_until: Dict[str, float] = {}
        self.half_open_in_flight: Dict[str, int] = {}
        self._semaphores: Dict[str, asyncio.Semaphore] = {}
        self._state_locks: Dict[str, asyncio.Lock] = {}

        self.metrics: Dict[str, Dict[str, Union[int, float]]] = {}
        self.audit_log: Deque[Dict[str, Any]] = deque(maxlen=max_audit_entries)
        self.state_history: Dict[str, List[StateTransition]] = {}

    def _now(self) -> float:
        try:
            return asyncio.get_running_loop().time()
        except RuntimeError:
            return time.monotonic()

    def add_pre_validator(self, qualname: str, fn: ValidatorFn) -> None:
        self._dynamic_pre_validators.setdefault(qualname, []).append(fn)

    def add_post_validator(self, qualname: str, fn: ValidatorFn) -> None:
        self._dynamic_post_validators.setdefault(qualname, []).append(fn)

    def _lookup_dynamic(self, registry: Dict[str, List[ValidatorFn]], qualname: str) -> List[ValidatorFn]:
        if qualname in registry:
            return list(registry[qualname])
        short_name = qualname.split(".")[-1]
        return list(registry.get(short_name, []))

    def _get_effective_pre_validators(
        self, qualname: str, extra: Optional[Tuple[ValidatorFn, ...]] = None
    ) -> List[ValidatorFn]:
        base = list(self.pre_validators) + self._lookup_dynamic(self._dynamic_pre_validators, qualname)
        if extra:
            base.extend(extra)
        return base

    def _get_effective_post_validators(
        self, qualname: str, extra: Optional[Tuple[ValidatorFn, ...]] = None
    ) -> List[ValidatorFn]:
        base = list(self.post_validators) + self._lookup_dynamic(self._dynamic_post_validators, qualname)
        if extra:
            base.extend(extra)
        return base

    async def consume_token_budget(self, delta: int) -> bool:
        if self.token_budget is None:
            return True
        if delta < 0:
            raise ValueError("cost_tokens must be >= 0")
        async with self._budget_lock:
            if self.tokens_consumed + delta > self.token_budget:
                return False
            self.tokens_consumed += delta
            return True

    def _start_otel_span(self, name: str) -> Dict[str, Any]:
        return {
            "name": name,
            "trace_id": hex(random.getrandbits(128))[2:],
            "span_id": hex(random.getrandbits(64))[2:],
            "start_time": time.time(),
        }

    def _end_otel_span(self, span: Dict[str, Any], status: str, err: Optional[str] = None) -> None:
        span["duration_ms"] = round((time.time() - span["start_time"]) * 1000.0, 3)
        span["status"] = status
        if err:
            span["error"] = err

    def _ensure_tracking(self, qualname: str) -> None:
        self.failure_counts.setdefault(qualname, 0)
        self.circuit_state.setdefault(qualname, CircuitState.CLOSED)
        self.half_open_in_flight.setdefault(qualname, 0)
        self._state_locks.setdefault(qualname, asyncio.Lock())
        self.state_history.setdefault(qualname, [])
        if self.max_concurrency is not None and qualname not in self._semaphores:
            self._semaphores[qualname] = asyncio.Semaphore(self.max_concurrency)
        self.metrics.setdefault(
            qualname,
            {
                "calls": 0,
                "successes": 0,
                "failures": 0,
                "retries": 0,
                "heals": 0,
                "healing_failures": 0,
                "fallbacks": 0,
                "validation_errors": 0,
                "timeout_errors": 0,
                "circuit_blocks": 0,
                "hitl_blocks": 0,
                "budget_blocks": 0,
                "total_latency_ms": 0.0,
                "avg_latency_ms": 0.0,
                "last_latency_ms": 0.0,
            },
        )

    def _record_audit(self, qualname: str, event: str, **details: Any) -> None:
        raw_details: Dict[str, Any] = dict(details)
        if self.audit_sanitizer is not None:
            try:
                sanitized = self.audit_sanitizer(raw_details)
                if isinstance(sanitized, dict):
                    raw_details = sanitized
            except Exception:
                pass

        entry = {
            "ts_wall": time.time(),
            "ts_loop": self._now(),
            "target": qualname,
            "event": event,
            "details": raw_details,
        }
        self.audit_log.append(entry)
        if self.supervisor_alert is not None and event in {
            "circuit_tripped",
            "circuit_reopened_from_half_open",
            "fallback_applied",
            "healing_failed",
            "heal_validation_failed",
            "hitl_interrupted",
            "token_budget_exceeded",
        }:
            try:
                res = self.supervisor_alert(entry)
                if inspect.isawaitable(res):
                    asyncio.create_task(res)
            except Exception:
                pass

    def _record_latency(self, qualname: str, elapsed_sec: float) -> None:
        latency_ms = round(max(0.0, elapsed_sec) * 1000.0, 3)
        m = self.metrics[qualname]
        m["last_latency_ms"] = latency_ms
        m["total_latency_ms"] = round(float(m["total_latency_ms"]) + latency_ms, 3)
        completed = int(m["successes"]) + int(m["failures"])
        if completed > 0:
            m["avg_latency_ms"] = round(float(m["total_latency_ms"]) / completed, 3)

    def _log_state_transition(
        self,
        qualname: str,
        action: str,
        input_state: Any,
        output_state: Any,
        co_thought: str = "",
    ) -> None:
        in_dict = dict(input_state) if isinstance(input_state, (dict, StateProtocol)) else {"val": input_state}
        out_dict = dict(output_state) if isinstance(output_state, (dict, StateProtocol)) else {"val": output_state}

        transition = StateTransition(
            timestamp=self._now(),
            target=qualname,
            action=action,
            input_state=copy.deepcopy(in_dict),
            output_state=copy.deepcopy(out_dict),
            co_thought=co_thought,
        )
        self.state_history[qualname].append(transition)

    def get_state_history(self, qualname: str) -> List[StateTransition]:
        return list(self.state_history.get(qualname, []))

    def reset_target(self, qualname: str) -> None:
        self._ensure_tracking(qualname)
        self.failure_counts[qualname] = 0
        self.circuit_state[qualname] = CircuitState.CLOSED
        self.circuit_open_until.pop(qualname, None)
        self.half_open_in_flight[qualname] = 0
        self.state_history[qualname] = []
        self._record_audit(qualname, "target_reset")

    def get_health(self, qualname: str) -> Dict[str, Any]:
        self._ensure_tracking(qualname)
        return {
            "target": qualname,
            "circuit_state": self.circuit_state[qualname].value,
            "failure_count": self.failure_counts[qualname],
            "tokens_consumed": self.tokens_consumed,
            "token_budget": self.token_budget,
            "metrics": dict(self.metrics[qualname]),
        }

    async def _acquire_circuit_slot(self, qualname: str) -> None:
        lock = self._state_locks[qualname]
        async with lock:
            state = self.circuit_state.get(qualname, CircuitState.CLOSED)
            open_until = self.circuit_open_until.get(qualname)

            if state == CircuitState.OPEN:
                if open_until is not None and self._now() >= open_until:
                    self.circuit_state[qualname] = CircuitState.HALF_OPEN
                    self.half_open_in_flight[qualname] = 0
                    self._record_audit(qualname, "circuit_half_open")
                    state = CircuitState.HALF_OPEN
                else:
                    self.metrics[qualname]["circuit_blocks"] = int(self.metrics[qualname]["circuit_blocks"]) + 1
                    self._record_audit(qualname, "circuit_blocked")
                    raise SentixCircuitOpenError(f"Execution blocked: Circuit {state.value} for {qualname}.")

            if state == CircuitState.HALF_OPEN:
                if self.half_open_in_flight[qualname] >= self.half_open_max_calls:
                    self.metrics[qualname]["circuit_blocks"] = int(self.metrics[qualname]["circuit_blocks"]) + 1
                    self._record_audit(qualname, "half_open_saturated")
                    raise SentixCircuitOpenError(f"Execution blocked: Circuit HALF_OPEN limit reached for {qualname}.")
                self.half_open_in_flight[qualname] += 1

    async def _release_half_open_slot_if_needed(self, qualname: str) -> None:
        lock = self._state_locks[qualname]
        async with lock:
            if self.circuit_state.get(qualname) == CircuitState.HALF_OPEN:
                current = self.half_open_in_flight.get(qualname, 0)
                if current > 0:
                    self.half_open_in_flight[qualname] = current - 1

    async def _on_success(self, qualname: str, elapsed_sec: float) -> None:
        lock = self._state_locks[qualname]
        async with lock:
            self.failure_counts[qualname] = 0
            self.half_open_in_flight[qualname] = 0
            self.circuit_open_until.pop(qualname, None)
            if self.circuit_state.get(qualname) != CircuitState.CLOSED:
                self.circuit_state[qualname] = CircuitState.CLOSED
                self._record_audit(qualname, "circuit_closed")
            self.metrics[qualname]["successes"] = int(self.metrics[qualname]["successes"]) + 1
            self._record_latency(qualname, elapsed_sec)

    async def _on_failure(
        self, qualname: str, exc: Exception, reason: FailureReason, elapsed_sec: float
    ) -> None:
        lock = self._state_locks[qualname]
        async with lock:
            self.metrics[qualname]["failures"] = int(self.metrics[qualname]["failures"]) + 1
            self._record_latency(qualname, elapsed_sec)

            if reason == FailureReason.VALIDATION_ERROR:
                self.metrics[qualname]["validation_errors"] = int(self.metrics[qualname]["validation_errors"]) + 1
            elif reason == FailureReason.TIMEOUT_ERROR:
                self.metrics[qualname]["timeout_errors"] = int(self.metrics[qualname]["timeout_errors"]) + 1
            elif reason == FailureReason.HITL_INTERRUPTED:
                self.metrics[qualname]["hitl_blocks"] = int(self.metrics[qualname]["hitl_blocks"]) + 1
            elif reason == FailureReason.TOKEN_EXHAUSTED:
                self.metrics[qualname]["budget_blocks"] = int(self.metrics[qualname]["budget_blocks"]) + 1

            if reason in (
                FailureReason.VALIDATION_ERROR,
                FailureReason.HITL_INTERRUPTED,
                FailureReason.TOKEN_EXHAUSTED,
            ):
                if self.circuit_state.get(qualname) == CircuitState.HALF_OPEN:
                    self.half_open_in_flight[qualname] = 0
                    self.circuit_state[qualname] = CircuitState.OPEN
                    self.circuit_open_until[qualname] = self._now() + self.circuit_break_reset_sec
                    self._record_audit(
                        qualname,
                        "circuit_reopened_from_half_open",
                        error=repr(exc),
                        reason=reason.value,
                    )
                return

            self.failure_counts[qualname] = self.failure_counts.get(qualname, 0) + 1

            if self.circuit_state.get(qualname) == CircuitState.HALF_OPEN:
                self.half_open_in_flight[qualname] = 0
                self.circuit_state[qualname] = CircuitState.OPEN
                self.circuit_open_until[qualname] = self._now() + self.circuit_break_reset_sec
                self._record_audit(
                    qualname,
                    "circuit_reopened_from_half_open",
                    error=repr(exc),
                    reason=reason.value,
                )
                return

            if (
                self.circuit_state.get(qualname) == CircuitState.CLOSED
                and self.failure_counts[qualname] >= self.circuit_break_threshold
            ):
                self.circuit_state[qualname] = CircuitState.OPEN
                self.circuit_open_until[qualname] = self._now() + self.circuit_break_reset_sec
                self._record_audit(
                    qualname,
                    "circuit_tripped",
                    failures=self.failure_counts[qualname],
                    error=repr(exc),
                    reason=reason.value,
                )

    def _classify_exception(self, exc: Exception) -> FailureReason:
        if isinstance(exc, SentixValidationError):
            return FailureReason.VALIDATION_ERROR
        if isinstance(exc, SentixTimeoutError):
            return FailureReason.TIMEOUT_ERROR
        if isinstance(exc, SentixCircuitOpenError):
            return FailureReason.CIRCUIT_OPEN
        if isinstance(exc, SentixHITLError):
            return FailureReason.HITL_INTERRUPTED
        if isinstance(exc, SentixBudgetError):
            return FailureReason.TOKEN_EXHAUSTED
        return FailureReason.UNHANDLED_EXCEPTION

    def _supervisor_decide(
        self, qualname: str, exc: Exception, attempt: int
    ) -> SupervisorDecision:
        reason = self._classify_exception(exc)
        can_retry = (
            attempt < self.max_retries
            and self.circuit_state.get(qualname) == CircuitState.CLOSED
            and reason not in (
                FailureReason.VALIDATION_ERROR,
                FailureReason.HITL_INTERRUPTED,
                FailureReason.TOKEN_EXHAUSTED,
                FailureReason.CIRCUIT_OPEN,
            )
        )
        should_heal = can_retry and self.healer is not None
        backoff = self._compute_backoff(attempt) if can_retry else 0.0
        degrade_hint = (
            self.circuit_state.get(qualname) != CircuitState.CLOSED
            or reason == FailureReason.TIMEOUT_ERROR
        )
        return SupervisorDecision(
            should_retry=can_retry,
            should_heal=should_heal,
            reason=reason,
            backoff_sec=backoff,
            degrade_hint=degrade_hint,
        )

    async def _eval_validator(self, validator: ValidatorFn, payload: Any) -> bool:
        res = validator(payload)
        if inspect.isawaitable(res):
            res = await res
        return bool(res)

    def _extract_state_view(self, call_args: Tuple[Any, ...]) -> Any:
        if call_args and hasattr(call_args[0], "snapshot"):
            return call_args[0].snapshot()
        if call_args:
            return call_args[0]
        return {}

    async def _run_pre_flight(self, state: Any, validators: List[ValidatorFn]) -> None:
        for validator in validators:
            if not await self._eval_validator(validator, state):
                raise SentixValidationError("Pre-flight validation failed.")

    async def _run_post_flight(self, result: Any, validators: List[ValidatorFn]) -> None:
        for validator in validators:
            if not await self._eval_validator(validator, result):
                raise SentixValidationError("Post-flight validation failed.")

    async def _heal(
        self,
        qualname: str,
        func: Callable[..., Any],
        exc: Exception,
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
        validators: List[ValidatorFn],
    ) -> Tuple[Tuple[Any, ...], Dict[str, Any]]:
        if self.healer is None:
            return args, kwargs
        try:
            healed = self.healer(func, exc, args, kwargs)
            if inspect.isawaitable(healed):
                healed = await healed
            if isinstance(healed, tuple) and len(healed) == 2:
                new_args, new_kwargs = healed
                if isinstance(new_args, tuple) and isinstance(new_kwargs, dict):
                    if self.revalidate_after_heal and validators:
                        state_view = self._extract_state_view(new_args)
                        await self._run_pre_flight(state_view, validators)
                    return new_args, new_kwargs
        except SentixValidationError:
            self.metrics[qualname]["healing_failures"] = int(self.metrics[qualname]["healing_failures"]) + 1
            self._record_audit(qualname, "heal_validation_failed", error=repr(exc))
        except Exception as heal_exc:
            self.metrics[qualname]["healing_failures"] = int(self.metrics[qualname]["healing_failures"]) + 1
            self._record_audit(qualname, "healing_failed", error=repr(heal_exc))
        return args, kwargs

    async def _apply_fallback(
        self,
        qualname: str,
        exc: Exception,
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
    ) -> Tuple[bool, Any]:
        if self.fallback is None:
            return False, None
        fb_res = self.fallback(exc, args, kwargs)
        if inspect.isawaitable(fb_res):
            fb_res = await fb_res
        self.metrics[qualname]["fallbacks"] = int(self.metrics[qualname]["fallbacks"]) + 1
        self._record_audit(qualname, "fallback_applied", error=repr(exc))
        return True, fb_res

    def _compute_backoff(self, attempt: int) -> float:
        delay = self.base_backoff_sec * (2**attempt)
        jitter = (
            random.uniform(0.0, self.backoff_jitter_sec)
            if self.backoff_jitter_sec > 0
            else 0.0
        )
        return min(delay + jitter, self.max_backoff_sec)

    def _commit_state(self, original_first: Any, simulated_first: Any) -> None:
        if original_first is None or simulated_first is None:
            return
        if isinstance(original_first, BaseModel) and isinstance(simulated_first, BaseModel):
            if type(original_first) is not type(simulated_first):
                return
            updated = original_first.model_copy(update=simulated_first.model_dump())
            for field_name in type(original_first).model_fields:
                setattr(original_first, field_name, getattr(updated, field_name))
        elif hasattr(original_first, "__dict__") and hasattr(simulated_first, "__dict__"):
            original_first.__dict__.update(copy.deepcopy(simulated_first.__dict__))

    def guard(
        self,
        func: Optional[Callable[P, R]] = None,
        *,
        timeout_sec: Optional[float] = None,
        pre_validators: Optional[Tuple[ValidatorFn, ...]] = None,
        post_validators: Optional[Tuple[ValidatorFn, ...]] = None,
        cost_tokens: int = 10,
        co_thought_generator: Optional[Callable[..., str]] = None,
    ) -> Union[Callable[[Callable[P, R]], Callable[P, R]], Callable[P, R]]:
        effective_timeout = timeout_sec if timeout_sec is not None else self.timeout_sec

        def decorator(func_to_wrap: Callable[P, R]) -> Callable[P, R]:
            qualname = getattr(func_to_wrap, "__qualname__", func_to_wrap.__name__)
            self._ensure_tracking(qualname)

            async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
                self._ensure_tracking(qualname)

                if not await self.consume_token_budget(cost_tokens):
                    exc = SentixBudgetError(f"Token budget exhausted for {qualname}.")
                    await self._on_failure(qualname, exc, FailureReason.TOKEN_EXHAUSTED, 0.0)
                    self._record_audit(qualname, "token_budget_exceeded")
                    raise exc

                await self._acquire_circuit_slot(qualname)

                try:
                    if self.hitl_checker is not None:
                        if not await self.hitl_checker(qualname, args, kwargs):
                            exc = SentixHITLError("Execution aborted by Human-in-the-Loop.")
                            await self._on_failure(qualname, exc, FailureReason.HITL_INTERRUPTED, 0.0)
                            self._record_audit(qualname, "hitl_interrupted")
                            raise exc

                    otel_span = self._start_otel_span(f"guard::{qualname}")
                    active_pre = self._get_effective_pre_validators(qualname, pre_validators)
                    active_post = self._get_effective_post_validators(qualname, post_validators)

                    self.metrics[qualname]["calls"] = int(self.metrics[qualname]["calls"]) + 1

                    sem = self._semaphores.get(qualname)
                    cur_args: Tuple[Any, ...] = copy.deepcopy(args)
                    cur_kwargs: Dict[str, Any] = copy.deepcopy(kwargs)

                    async def _run_attempts() -> R:
                        nonlocal cur_args, cur_kwargs
                        for attempt in range(self.max_retries + 1):
                            sim_args: Tuple[Any, ...] = copy.deepcopy(cur_args)
                            sim_kwargs: Dict[str, Any] = copy.deepcopy(cur_kwargs)
                            attempt_start = self._now()

                            try:
                                state_view = self._extract_state_view(sim_args)
                                await self._run_pre_flight(state_view, active_pre)

                                coro = func_to_wrap(*sim_args, **sim_kwargs)  # type: ignore[misc]
                                if effective_timeout is not None:
                                    try:
                                        result = await asyncio.wait_for(coro, timeout=effective_timeout)
                                    except asyncio.TimeoutError as te:
                                        raise SentixTimeoutError(
                                            f"Timeout after {effective_timeout}s in {qualname}."
                                        ) from te
                                else:
                                    result = await coro

                                await self._run_post_flight(result, active_post)

                                if args and sim_args:
                                    self._commit_state(args[0], sim_args[0])

                                elapsed = self._now() - attempt_start
                                await self._on_success(qualname, elapsed)
                                self._record_audit(
                                    qualname,
                                    "execution_success",
                                    attempt=attempt,
                                    latency_ms=round(elapsed * 1000.0, 3),
                                )
                                self._end_otel_span(otel_span, "OK")

                                co_log = ""
                                if co_thought_generator:
                                    try:
                                        co_log = co_thought_generator(*cur_args, **cur_kwargs)
                                    except Exception:
                                        co_log = "Error generating CoT trace."
                                self._log_state_transition(
                                    qualname, func_to_wrap.__name__, cur_args, result, co_log
                                )

                                return result  # type: ignore[return-value]

                            except Exception as exc:
                                elapsed = self._now() - attempt_start
                                decision = self._supervisor_decide(qualname, exc, attempt)
                                await self._on_failure(qualname, exc, decision.reason, elapsed)
                                self._record_audit(
                                    qualname,
                                    "execution_error",
                                    attempt=attempt,
                                    reason=decision.reason.value,
                                    degrade_hint=decision.degrade_hint,
                                    error=repr(exc),
                                )

                                if decision.should_retry:
                                    if decision.should_heal:
                                        prev_args, prev_kwargs = cur_args, cur_kwargs
                                        cur_args, cur_kwargs = await self._heal(
                                            qualname,
                                            func_to_wrap,
                                            exc,
                                            sim_args,
                                            sim_kwargs,
                                            active_pre,
                                        )
                                        if (cur_args, cur_kwargs) != (prev_args, prev_kwargs):
                                            self.metrics[qualname]["heals"] = int(self.metrics[qualname]["heals"]) + 1
                                            self._record_audit(
                                                qualname,
                                                "healed_inputs",
                                                attempt=attempt,
                                            )

                                    self.metrics[qualname]["retries"] = int(self.metrics[qualname]["retries"]) + 1
                                    self._record_audit(
                                        qualname,
                                        "retry_scheduled",
                                        attempt=attempt + 1,
                                        backoff_sec=decision.backoff_sec,
                                    )
                                    await asyncio.sleep(decision.backoff_sec)
                                else:
                                    applied, fb_val = await self._apply_fallback(qualname, exc, args, kwargs)
                                    if applied:
                                        self._end_otel_span(otel_span, "FALLBACK")
                                        return fb_val  # type: ignore[return-value]
                                    self._end_otel_span(otel_span, "ERROR", str(exc))
                                    raise

                        raise RuntimeError("Max retries exceeded.")

                    if sem is not None:
                        async with sem:
                            return await _run_attempts()
                    return await _run_attempts()
                finally:
                    await self._release_half_open_slot_if_needed(qualname)

            return async_wrapper  # type: ignore[return-value]

        return decorator if func is None else decorator(func)
