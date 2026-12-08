"""Lets ``python -m gribtoarrow`` run the command line tool."""

from gribtoarrow.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
