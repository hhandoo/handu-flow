"""The shared table identity normaliser (handuflow.dataclasses.address)."""

from __future__ import annotations

import pytest

from handuflow.dataclasses.address import (
    Address,
    identifier_identity,
    split_table_identifier,
    table_identity,
    unquote_name,
)

KNOWN = ("spark_catalog", "unity")


def test_blanks_backticks_and_case_are_normalised() -> None:
    assert table_identity(
        None, [" `Sales` "], "`Orders`", current_catalog="Spark_Catalog", known_catalogs=KNOWN
    ) == ("spark_catalog", ("sales",), "orders")


def test_explicit_catalog_wins() -> None:
    assert table_identity("Unity", ["raw", "eu"], "t", current_catalog="spark_catalog") == (
        "unity",
        ("raw", "eu"),
        "t",
    )


def test_namespace_starting_with_a_known_catalog_names_that_catalog() -> None:
    assert table_identity(
        None, ["unity", "raw"], "t", current_catalog="spark_catalog", known_catalogs=KNOWN
    ) == ("unity", ("raw",), "t")
    # A one-part namespace is never a catalog.
    assert table_identity(
        None, ["unity"], "t", current_catalog="spark_catalog", known_catalogs=KNOWN
    ) == ("spark_catalog", ("unity",), "t")


@pytest.mark.parametrize("bad", ["a`b", "``", "   ", "`a`b`"])
def test_backticks_inside_names_are_rejected(bad: str) -> None:
    with pytest.raises(ValueError):
        unquote_name(bad)
    with pytest.raises(ValueError):
        table_identity(None, ["raw"], bad, current_catalog="spark_catalog")


def test_split_table_identifier() -> None:
    assert split_table_identifier("`a.b`.c") == ("a.b", "c")
    assert split_table_identifier("`x``y`.z") == ("x`y", "z")
    assert split_table_identifier(" raw . Orders ") == ("raw", "Orders")
    for bad in ("a..b", "`a", "a.`b`c", "", "a`b`.c"):
        with pytest.raises(ValueError):
            split_table_identifier(bad)


def test_address_identifier_and_section_map_to_the_same_identity() -> None:
    address = Address(catalog=None, namespace=("Raw",), name="Orders", format="delta")
    from_identifier = identifier_identity(
        address.table_identifier, current_catalog="spark_catalog", known_catalogs=KNOWN
    )
    from_section = table_identity(
        None, ["raw"], "orders", current_catalog="spark_catalog", known_catalogs=KNOWN
    )
    assert from_identifier == from_section == ("spark_catalog", ("raw",), "orders")
    assert identifier_identity(
        "`spark_catalog`.`raw`.`orders`", current_catalog="other", known_catalogs=KNOWN
    ) == ("spark_catalog", ("raw",), "orders")


def test_path_identifiers_keep_the_case_of_the_path() -> None:
    assert identifier_identity("delta.`/Data/Orders`", current_catalog="spark_catalog") == (
        "spark_catalog",
        ("delta",),
        "/Data/Orders",
    )
    assert identifier_identity(
        "delta.`/Data/Orders`", current_catalog="spark_catalog"
    ) != identifier_identity("delta.`/data/orders`", current_catalog="spark_catalog")
