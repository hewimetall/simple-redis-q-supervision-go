"""Import fails before create() runs. The child exits 1, the same as a missing module in 1.3.0."""

import e2e_missing_module_for_s5  # noqa: F401


def create():
    raise RuntimeError("unreachable")
