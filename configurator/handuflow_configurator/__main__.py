"""Start the app: ``python -m handuflow_configurator [folder]``, ``--mcp`` or ``--self-test``."""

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
    parser.add_argument(
        "--window-test",
        metavar="FILE",
        help="open the real window for a moment, check it and write a JSON report",
    )
    parser.add_argument(
        "--mcp",
        action="store_true",
        help="serve the folder to an AI application over standard input and output (MCP)",
    )
    options = parser.parse_args(arguments)
    if options.mcp:
        from . import mcp
        from .window import show_message

        if not options.folder:
            parser.error("--mcp needs the handu-flow folder")
        return mcp.run(options.folder, show_message)
    if options.self_test:
        from .selftest import run

        return run(options.self_test)

    from .window import open_window

    return open_window(options.folder, options.window_test)


if __name__ == "__main__":
    sys.exit(main())
