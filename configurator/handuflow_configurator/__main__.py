"""Start the app: ``python -m handuflow_configurator [folder]`` or ``--self-test [file]``."""

from __future__ import annotations

import argparse
import sys

TITLE = "handu-flow configurator"


def main(arguments: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="handuflow_configurator", description=TITLE)
    parser.add_argument("folder", nargs="?", help="handu-flow folder to open")
    parser.add_argument(
        "--self-test",
        nargs="?",
        const="-",
        metavar="FILE",
        help="check the installation without opening a window and write a JSON report",
    )
    options = parser.parse_args(arguments)
    if options.self_test:
        from .selftest import run

        return run(options.self_test)

    from .window import open_window

    return open_window(options.folder)


if __name__ == "__main__":
    sys.exit(main())
