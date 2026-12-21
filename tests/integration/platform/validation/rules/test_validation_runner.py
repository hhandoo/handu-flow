"""Stage 2: ValidationRunner runs every registered rule and collects the outcomes.

Most tests replace the built-in rules with small stub rules, so they check the
runner itself and not the rules.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow.platform.configurator import ConfigurationContext
from handuflow.platform.exceptions import ConfigurationError, ConfigurationErrors
from handuflow.platform.exceptions.domains.validation import ValidationError
from handuflow.platform.exceptions.errors.validation import ValidationErrors
from handuflow.platform.validation import Validation, ValidationResult, ValidationRunner
from handuflow.platform.validation.validations import VALIDATIONS

BUILT_IN_RULES = [
    (2, "enforce_HFdir_structure"),
    (3, "hf_config_validation"),
    (4, "Enforce Feed Meta"),
    (5, "enforce_load_details"),
    (6, "enforce_source_and_target"),
    (7, "enforce_feed_specs"),
    (8, "enforce_data_quality_checks"),
]


class StubRule(Validation):
    """A rule that passes, fails with a ValidationError, or raises anything else."""

    def __init__(self, key: int, outcome: Any = None) -> None:
        self._key = key
        self._outcome = outcome
        self.calls = 0

    @property
    def name(self) -> str:
        return f"stub_{self._key}"

    @property
    def key(self) -> int:
        return self._key

    def validate(self, configuration_context: ConfigurationContext) -> ValidationResult:
        self.calls += 1
        if isinstance(self._outcome, BaseException):
            raise self._outcome
        return ValidationResult(self.key, self.name, True, f"{self.name} ok")


def _fails(key: int, error: Any = ValidationErrors.FEED_META_MISSING) -> StubRule:
    return StubRule(key, ValidationError(error))


@pytest.fixture
def context(make_hf_dir: Callable[..., Path], configure: Callable[..., Any]) -> Any:
    return configure(make_hf_dir())


@pytest.fixture
def runner_with(context: Any) -> Callable[..., ValidationRunner]:
    """Return a runner whose registered rules are exactly the given stubs."""

    def _runner_with(*rules: Validation) -> ValidationRunner:
        VALIDATIONS[:] = list(rules)
        return ValidationRunner(context)

    return _runner_with


def test_built_in_rules_are_registered_in_order() -> None:
    """
    The runner should use the 7 built-in rules, in a fixed order.
    """
    assert [(rule.key, rule.name) for rule in VALIDATIONS] == BUILT_IN_RULES


def test_results_come_back_in_registration_order(
    runner_with: Callable[..., ValidationRunner],
) -> None:
    """
    run() should return one result per rule, in the order the rules are registered.
    """
    runner = runner_with(StubRule(3), StubRule(1), StubRule(2))

    results = runner.run()

    assert [result.validation_key for result in results] == [3, 1, 2]
    assert all(result.passed for result in results)
    assert runner.all_passed() is True


def test_failed_rule_is_recorded_and_later_rules_still_run(
    runner_with: Callable[..., ValidationRunner],
) -> None:
    """
    A failing rule should give passed=False with its error message, without stopping the run.
    """
    last = StubRule(3)
    runner = runner_with(StubRule(1), _fails(2), last)

    results = runner.run()

    assert [result.passed for result in results] == [True, False, True]
    assert results[1] == ValidationResult(
        2, "stub_2", False, ValidationErrors.FEED_META_MISSING.message
    )
    assert last.calls == 1
    assert runner.all_passed() is False


def test_unexpected_exception_becomes_a_failed_result(
    runner_with: Callable[..., ValidationRunner],
) -> None:
    """
    A rule that crashes with a non-handu-flow error should be reported, not crash the run.
    """
    runner = runner_with(StubRule(1, RuntimeError("boom")), StubRule(2))

    results = runner.run()

    assert [result.passed for result in results] == [False, True]
    assert results[0].message == ValidationErrors.VALIDATION_UNKNOWN.message


def test_unexpected_exception_is_kept_as_the_cause(
    runner_with: Callable[..., ValidationRunner],
) -> None:
    """
    With raise_on_failure, the VALIDATION_UNKNOWN error should carry the original exception.
    """
    crash = RuntimeError("boom")
    runner = runner_with(StubRule(1, crash))

    with pytest.raises(ValidationError) as exc_info:
        runner.run(raise_on_failure=True)

    assert exc_info.value.error is ValidationErrors.VALIDATION_UNKNOWN
    assert exc_info.value.cause is crash
    assert exc_info.value.context == {"validation_name": "stub_1"}


def test_other_handuflow_errors_are_not_swallowed(
    runner_with: Callable[..., ValidationRunner],
) -> None:
    """
    A non-validation handu-flow error (for example a configuration error) should propagate.
    """
    error = ConfigurationError(ConfigurationErrors.LOGGER_ERROR)
    runner = runner_with(StubRule(1, error), StubRule(2))

    with pytest.raises(ConfigurationError) as exc_info:
        runner.run()

    assert exc_info.value is error


def test_raise_on_failure_with_one_failure_raises_that_error(
    runner_with: Callable[..., ValidationRunner],
) -> None:
    """
    With exactly one failure, raise_on_failure should raise that rule's own error.
    """
    failing = _fails(2, ValidationErrors.TARGET_MISSING)
    runner = runner_with(StubRule(1), failing, StubRule(3))

    with pytest.raises(ValidationError) as exc_info:
        runner.run(raise_on_failure=True)

    assert exc_info.value is failing._outcome


def test_raise_on_failure_with_many_failures_raises_a_summary(
    runner_with: Callable[..., ValidationRunner],
) -> None:
    """
    With several failures, raise_on_failure should raise VALIDATION_FAILED listing all of them.
    """
    runner = runner_with(
        _fails(1, ValidationErrors.SOURCE_MISSING),
        StubRule(2),
        _fails(3, ValidationErrors.TARGET_MISSING),
    )

    with pytest.raises(ValidationError) as exc_info:
        runner.run(raise_on_failure=True)

    error = exc_info.value
    assert error.error is ValidationErrors.VALIDATION_FAILED
    assert error.context["failure_count"] == 2
    assert [failure["message"] for failure in error.context["failures"]] == [
        ValidationErrors.SOURCE_MISSING.message,
        ValidationErrors.TARGET_MISSING.message,
    ]


def test_raise_on_failure_does_nothing_when_all_pass(
    runner_with: Callable[..., ValidationRunner],
) -> None:
    """
    raise_on_failure should not raise when every rule passes.
    """
    results = runner_with(StubRule(1), StubRule(2)).run(raise_on_failure=True)

    assert [result.passed for result in results] == [True, True]


def test_each_rule_is_logged_with_its_position_and_outcome(
    runner_with: Callable[..., ValidationRunner],
    context: Any,
    log_text: Callable[..., str],
) -> None:
    """
    The run log should have one PASSED/FAILED line per rule, numbered [i/n].
    """
    runner_with(StubRule(1), _fails(2), StubRule(3)).run()

    log = log_text(context)
    assert "INFO|VALIDATION [1/3]: stub_1 : PASSED" in log
    assert "ERROR|VALIDATION [2/3]: stub_2 : FAILED" in log
    assert "INFO|VALIDATION [3/3]: stub_3 : PASSED" in log


def test_running_twice_gives_the_same_results(
    runner_with: Callable[..., ValidationRunner],
) -> None:
    """
    run() should be repeatable and not accumulate results between calls.
    """
    runner = runner_with(StubRule(1), _fails(2))

    assert runner.run() == runner.run()


def test_adding_a_rule_to_one_runner_does_not_change_other_runners(
    context: Any,
) -> None:
    """
    add_validation() should affect only that runner, not every runner in the process.
    """
    before = len(VALIDATIONS)
    first = ValidationRunner(context)
    first.add_validation(StubRule(99))

    second = ValidationRunner(context)

    assert len(VALIDATIONS) == before, (
        "add_validation() appended to the module-level VALIDATIONS list, "
        f"which now has {len(VALIDATIONS)} rules instead of {before}"
    )
    assert len(second.run()) == before
