"""Stage 1.5: list every *.yml feed file under feed_configuration/.

The order of the returned list is not specified, so results are compared as sets.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow.platform.storage import StoragePath

NOT_FEEDS = [
    "notes.txt",
    "orders.yaml",
    "orders.yml.bak",
    "orders.json",
    "__feed_lookup",
    "README",
]


def _found(context: Any) -> set[Path]:
    return {Path(feed.uri) for feed in context.list_of_feed_ymls}


def _write(path: Path, content: str = "feed_meta: {}\n") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def test_yml_files_are_found_at_any_depth(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Feeds directly in feed_configuration/ and in nested folders should all be listed.
    """
    feeds = ["top.yml", "sales/orders.yml", "sales/eu/2026/returns.yml"]
    hf_dir = make_hf_dir(feeds=feeds)

    _, context = configure(hf_dir)

    feed_root = hf_dir / "feed_configuration"
    assert _found(context) == {feed_root / feed for feed in feeds}


def test_only_yml_files_are_listed(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Files with other extensions, including .yaml, should not be treated as feeds.
    """
    hf_dir = make_hf_dir(feeds=["sales/orders.yml"])
    feed_root = hf_dir / "feed_configuration"
    for name in NOT_FEEDS:
        _write(feed_root / "sales" / name)

    _, context = configure(hf_dir)

    assert _found(context) == {feed_root / "sales" / "orders.yml"}


def test_folder_named_like_a_feed_is_not_listed(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A folder called odd.yml is not a feed, but a real feed inside it is.
    """
    hf_dir = make_hf_dir(feeds=["odd.yml/inner.yml"])

    _, context = configure(hf_dir)

    assert _found(context) == {hf_dir / "feed_configuration" / "odd.yml" / "inner.yml"}


@pytest.mark.parametrize("name", ["orders.YML", "orders.Yml"])
def test_extension_match_is_case_insensitive(
    name: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    The storage provider lowercases the extension it searches for, and validation
    accepts any case, so orders.YML should be listed as a feed.
    """
    hf_dir = make_hf_dir(feeds=[name])

    _, context = configure(hf_dir)

    assert _found(context) == {hf_dir / "feed_configuration" / name}, (
        f"{name} is a feed file but was not discovered"
    )


def test_yml_files_outside_feed_configuration_are_ignored(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Only feed_configuration/ is searched, not the rest of the handu-flow directory.
    """
    hf_dir = make_hf_dir()
    _write(hf_dir / "extra.yml")
    _write(hf_dir / "logs" / "stray.yml")
    _write(hf_dir / "feed_configuration_old" / "old.yml")

    _, context = configure(hf_dir)

    assert _found(context) == {hf_dir / "feed_configuration" / "sample_feed" / "sample_feed.yml"}


def test_missing_feed_folder_gives_an_empty_list(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    configure() should still succeed when feed_configuration/ does not exist.
    """
    hf_dir = make_hf_dir(feeds=())

    _, context = configure(hf_dir)

    assert not (hf_dir / "feed_configuration").exists()
    assert list(context.list_of_feed_ymls) == []


def test_empty_feed_folder_gives_an_empty_list(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    An empty feed_configuration/ should give no feeds.
    """
    hf_dir = make_hf_dir(feeds=())
    (hf_dir / "feed_configuration").mkdir()

    _, context = configure(hf_dir)

    assert list(context.list_of_feed_ymls) == []


def test_listed_feeds_are_storage_paths_to_existing_files(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Every entry should be a StoragePath that points at a readable feed file.
    """
    hf_dir = make_hf_dir(feeds=["a.yml", "b/b.yml", "c/d/c.yml"])

    _, context = configure(hf_dir)

    assert len(context.list_of_feed_ymls) == 3
    for feed in context.list_of_feed_ymls:
        assert isinstance(feed, StoragePath)
        assert Path(feed.uri).is_file()
        assert Path(feed.uri).read_text(encoding="utf-8").startswith("feed_meta:")


def test_folder_named_like_the_log_directory_is_listed(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Regression for QA defect C01: no folder name exempts a feed, not even the
    log_directory_name (logs) inside feed_configuration/.
    """
    hf_dir = make_hf_dir(feeds=["sales/logs/orders.yml", "logs/events.yml"])

    _, context = configure(hf_dir)

    feed_root = hf_dir / "feed_configuration"
    assert _found(context) == {feed_root / "sales/logs/orders.yml", feed_root / "logs/events.yml"}


def test_symlinked_folders_are_followed_once(
    tmp_path: Path,
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Regression for QA defect C03: feeds in a symlinked folder are listed (validation
    and loading share this list), and a symlink loop does not repeat or hang.
    """
    shared = _write(tmp_path / "shared" / "customers.yml").parent
    hf_dir = make_hf_dir(feeds=["sales/orders.yml"])
    feed_root = hf_dir / "feed_configuration"
    (feed_root / "shared").symlink_to(shared, target_is_directory=True)
    (feed_root / "sales" / "loop").symlink_to(feed_root, target_is_directory=True)

    _, context = configure(hf_dir)

    assert _found(context) == {feed_root / "sales/orders.yml", feed_root / "shared/customers.yml"}
    assert [feed.uri for feed in context.list_of_feed_ymls] == sorted(
        feed.uri for feed in context.list_of_feed_ymls
    )
