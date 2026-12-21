"""Load manifest definitions for handu-flow."""

from __future__ import annotations

from dataclasses import dataclass

from ...dataclasses.address import Address
from .feed_meta import FeedMeta
from .feed_specs import FeedSpecs


@dataclass(slots=True)
class LoadManifest:
    """Complete manifest describing a handu-flow load."""

    feed_meta: FeedMeta
    source_address: Address
    target_address: Address
    load_type: str
    feed_specs: FeedSpecs
