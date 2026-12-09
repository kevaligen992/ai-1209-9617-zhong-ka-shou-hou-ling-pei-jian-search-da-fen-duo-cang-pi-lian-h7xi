"""Compatibility alias package for :mod:`truckpart_rank_norm.batch_recovery`.

The batch recovery/delivery capability is implemented in ``batch_recovery``; this
package re-exports its public API and submodules under the alternate ``batch_delivery``
name so callers can import the orchestrator under either vocabulary.
"""

from __future__ import annotations

import sys

from truckpart_rank_norm import batch_recovery as _batch_recovery
from truckpart_rank_norm.batch_recovery import *  # noqa: F401,F403
from truckpart_rank_norm.batch_recovery import __all__ as _BR_ALL

__all__ = list(_BR_ALL)

for _submodule_name in ("contracts", "store", "scheduler", "service", "replay"):
    sys.modules[f"{__name__}.{_submodule_name}"] = getattr(_batch_recovery, _submodule_name)
