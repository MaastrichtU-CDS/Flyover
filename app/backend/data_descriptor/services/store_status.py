"""
Where the store Flyover works on stands.

Flyover starts and stops no store. The store runs beside it (see
docker-compose.yml and flyover.sh) or elsewhere, and what Flyover knows of it
is whether it answers. The states the status bar shows (see
``store_status``):

- ``waiting``: nobody has chosen a project, or the standard RDF flow, yet,
  so Flyover does not know which store the work is on (a project's map may
  name another than the configured one);
- ``reachable`` and ``unreachable``: the store answers, or it does not, and
  why not;
- ``none``: the work uses no database. Nothing does yet; a later workflow
  (a mapped CSV export, say) may keep everything in memory.
"""

from typing import Callable, Tuple

from services.rdf_store_service import STORE_NOT_REACHED
from services.store_selection import StoreAddress

WAITING = "waiting"
REACHABLE = "reachable"
UNREACHABLE = "unreachable"
NO_DATABASE = "none"

# What to do about a store on the configured store's server that does not
# answer at all: it is the one that may run beside Flyover, and then it is
# the installation's to start.
START_THE_STORE = (
    "Flyover starts no store itself: if this one runs beside Flyover, start "
    "it with ./flyover.sh start (or docker compose up -d). A store that just "
    "started may need a minute before it answers."
)


def store_status(
    store: StoreAddress,
    chosen: bool,
    check: Callable[[], Tuple[bool, str]],
) -> Tuple[str, str]:
    """Where ``store`` stands: one of the states above, and the reason to
    show (empty unless the store is unreachable).

    Args:
        store: The store the app works on.
        chosen: Whether a user has chosen to work on it (a project, or the
            standard RDF flow); until then the app waits, and asks nothing
            of the store.
        check: Asks the store whether it answers: (reachable, reason).
    """
    if not chosen:
        return WAITING, ""
    reachable, reason = check()
    if reachable:
        return REACHABLE, ""
    if reason == STORE_NOT_REACHED and not store.external:
        reason = f"{reason} {START_THE_STORE}"
    return UNREACHABLE, reason
