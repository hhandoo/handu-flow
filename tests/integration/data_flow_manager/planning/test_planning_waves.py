"""Stage 5: LoadPlanner groups manifests into dependency-ordered waves.

A feed goes into the first wave after all of its dependencies; feeds in the
same wave run in parallel.
"""

from __future__ import annotations

import random

import pytest
from hf_planning_helpers import graph, manifest, waves

from handuflow.data_flow_manager.load_planner import LoadPlanner
from handuflow.platform.exceptions import HanduflowError

PLANNER = LoadPlanner()


@pytest.mark.parametrize(
    ("edges", "expected"),
    [
        pytest.param({}, [], id="no_feeds"),
        pytest.param({"a": []}, [["a"]], id="single"),
        pytest.param({"c": [], "a": [], "b": []}, [["a", "b", "c"]], id="independent"),
        pytest.param({"a": ["c"], "b": ["c"], "c": []}, [["c"], ["a", "b"]], id="sandbox"),
        pytest.param({"c": ["b"], "b": ["a"], "a": []}, [["a"], ["b"], ["c"]], id="chain"),
        pytest.param(
            {"top": [], "left": ["top"], "right": ["top"], "bottom": ["left", "right"]},
            [["top"], ["left", "right"], ["bottom"]],
            id="diamond",
        ),
        pytest.param(
            {"a": [], "b": ["a"], "c": ["b"], "d": ["a", "c"], "e": []},
            [["a", "e"], ["b"], ["c"], ["d"]],
            id="longest_path_wins",
        ),
        pytest.param({"a": [], "b": ["a", "a"]}, [["a"], ["b"]], id="repeated_dependency"),
    ],
)
def test_waves_follow_dependencies(edges: dict[str, list[str]], expected: list[list[str]]) -> None:
    """
    Each feed lands in the earliest wave after all its dependencies, sorted by id.
    """
    plan = PLANNER.build_plan(graph(edges))

    assert waves(plan) == expected
    assert [wave.index for wave in plan] == list(range(len(expected)))


def test_plan_holds_the_given_manifest_objects() -> None:
    """
    The plan should carry the manifests it was given, not copies.
    """
    manifests = graph({"a": [], "b": ["a"]})

    plan = PLANNER.build_plan(manifests)

    assert [m for wave in plan for m in wave] == manifests


def test_plan_counts_and_parallel_flags() -> None:
    """
    feed_count, wave_count and is_parallel describe the plan.
    """
    plan = PLANNER.build_plan(graph({"a": [], "b": [], "c": ["a"]}))

    assert (plan.feed_count, plan.wave_count) == (3, 2)
    assert [wave.is_parallel for wave in plan] == [True, False]


def test_input_order_does_not_change_the_plan() -> None:
    """
    The order feed files are found in should not change the plan.
    """
    edges = {"a": [], "b": ["a"], "c": ["a"], "d": ["b", "c"], "e": []}
    expected = waves(PLANNER.build_plan(graph(edges)))
    manifests = graph(edges)

    for seed in range(5):
        random.Random(seed).shuffle(manifests)
        assert waves(PLANNER.build_plan(manifests)) == expected


@pytest.mark.parametrize("seed", range(20))
def test_random_dependency_graphs_are_planned_correctly(seed: int) -> None:
    """
    For random acyclic graphs, every feed appears once, at 1 + its deepest dependency.
    """
    rng = random.Random(seed)
    ids = [f"f{index:02d}" for index in range(rng.randint(1, 30))]
    edges = {
        feed_id: rng.sample(ids[:position], rng.randint(0, min(3, position)))
        for position, feed_id in enumerate(ids)
    }
    rng.shuffle(ids)

    plan = PLANNER.build_plan([manifest(feed_id, *edges[feed_id]) for feed_id in ids])

    wave_of = {feed_id: wave.index for wave in plan for feed_id in wave.unique_identifiers}
    assert sorted(wave_of) == sorted(ids)
    assert plan.feed_count == len(ids)
    for feed_id, deps in edges.items():
        expected = 1 + max((wave_of[dep] for dep in deps), default=-1)
        assert wave_of[feed_id] == expected, (feed_id, deps)


# ----------------------------------------------------------------------- errors


def _plan_error(edges: dict[str, list[str]]) -> Exception:
    with pytest.raises(Exception) as exc_info:
        PLANNER.build_plan(graph(edges))
    return exc_info.value


@pytest.mark.parametrize(
    ("edges", "words"),
    [
        pytest.param({"a": ["missing"]}, ["a", "missing"], id="unknown_dependency"),
        pytest.param({"a": ["a"]}, ["a", "itself"], id="self_dependency"),
        pytest.param({"a": ["b"], "b": ["a"]}, ["Circular", "a", "b"], id="cycle"),
    ],
)
def test_bad_dependencies_are_refused_with_a_clear_message(
    edges: dict[str, list[str]],
    words: list[str],
) -> None:
    """
    Unknown, self and circular dependencies are refused, naming the feeds involved.
    """
    message = str(_plan_error(edges))

    assert all(word in message for word in words), message


def test_duplicate_unique_identifier_is_refused() -> None:
    """
    Two manifests with one unique_identifier cannot be planned.
    """
    with pytest.raises(Exception, match="Duplicate unique_identifier: 'a'"):
        PLANNER.build_plan([manifest("a"), manifest("a")])


def test_cycle_message_names_only_feeds_in_the_cycle() -> None:
    """
    A feed that merely depends on a cycle is not part of it and should not be blamed.
    """
    message = str(_plan_error({"a": ["b"], "b": ["a"], "downstream": ["a"]}))

    assert "downstream" not in message, message


@pytest.mark.parametrize(
    "edges",
    [
        pytest.param({"a": ["missing"]}, id="unknown_dependency"),
        pytest.param({"a": ["a"]}, id="self_dependency"),
        pytest.param({"a": ["b"], "b": ["a"]}, id="cycle"),
        pytest.param({"a": [], "dup": []}, id="duplicate"),
    ],
)
def test_planning_errors_are_handuflow_errors(edges: dict[str, list[str]]) -> None:
    """
    Like every other stage, the planner should raise a handu-flow error with a code,
    not a bare ValueError.
    """
    manifests = graph(edges)
    if "dup" in edges:
        manifests = [manifest("a"), manifest("a")]

    with pytest.raises(Exception) as exc_info:
        PLANNER.build_plan(manifests)

    assert isinstance(exc_info.value, HanduflowError), (
        f"planner raised a bare {type(exc_info.value).__name__}: {exc_info.value}"
    )
