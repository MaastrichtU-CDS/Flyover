"""
Allowlists of hosts: which servers an installation lets Flyover reach.

Whoever installs Flyover decides where it may read a project's map from
(``FLYOVER_ALLOWED_MAP_HOSTS``) and which RDF stores, besides the configured
one, a project's map may send data to (``FLYOVER_ALLOWED_STORE_HOSTS``). Both
settings are a list of hosts, separated by commas or spaces:

- ``example.org`` allows that host, and ``www.example.org`` with it;
- ``*.example.org`` allows every host under ``example.org``, but not
  ``example.org`` itself;
- ``*`` allows any host.

A port, a scheme or a path in an entry is dropped: an allowlist names hosts.
An entry that is not a host is left out, with a warning in the log, so a
typing error allows less, never more.
"""

import logging
import re
from typing import Iterable, Optional, Sequence, Tuple
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

ANY_HOST = "*"
_WILDCARD = "*."
_WWW = "www."
# A host name's labels, or an IPv4 address; an IPv6 address is checked apart.
_HOST = re.compile(
    r"^(?=.{1,253}$)[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?"
    r"(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)*$"
)
_IPV6 = re.compile(r"^[0-9a-f:.]{2,45}$")


def _entry(text: str) -> Optional[str]:
    """``text`` as an allowlist entry, or None when it names no host."""
    entry = text.strip().lower()
    if entry == ANY_HOST:
        return ANY_HOST
    wildcard = entry.startswith(_WILDCARD)
    host = entry[len(_WILDCARD) :] if wildcard else entry
    if "://" in host:
        host = urlsplit(host).hostname or ""
    elif host.startswith("["):
        # An IPv6 address in brackets, with or without a port.
        host = host[1:].split("]", 1)[0]
    else:
        host = host.split("/", 1)[0]
        if host.count(":") == 1:
            host = host.split(":", 1)[0]
    host = host.rstrip(".")
    if not (_HOST.match(host) or (":" in host and _IPV6.match(host))):
        return None
    return f"{_WILDCARD}{host}" if wildcard else host


def parse_allowed_hosts(
    value: Optional[str], default: Iterable[str] = ()
) -> Tuple[str, ...]:
    """The allowlist a setting holds.

    A setting that is not set at all (None) means ``default``; one that is
    set, also to nothing, means exactly what it lists. Entries are told apart
    by commas or spaces, and each host is listed once, in the order given.
    """
    if value is None:
        return tuple(default)
    hosts = []
    for text in re.split(r"[,\s]+", value):
        if not text:
            continue
        entry = _entry(text)
        if entry is None:
            logger.warning("%r in an allowlist of hosts is not a host: left out", text)
        elif entry not in hosts:
            hosts.append(entry)
    return tuple(hosts)


def host_is_allowed(host: Optional[str], allowed: Sequence[str]) -> bool:
    """Whether ``allowed`` lets Flyover reach ``host``."""
    host = (host or "").strip().lower().rstrip(".")
    if not host:
        return False
    for entry in allowed:
        if entry == ANY_HOST:
            return True
        if entry.startswith(_WILDCARD):
            if host.endswith(entry[1:]) and len(host) > len(entry) - 1:
                return True
        elif host in (entry, f"{_WWW}{entry}"):
            return True
    return False


def listed(allowed: Sequence[str], limit: int = 12) -> str:
    """``allowed`` as a sentence names it: "a, b and c"; past ``limit``
    hosts, the first ones "and N more"."""
    hosts = list(allowed)
    if len(hosts) > limit:
        more = len(hosts) - limit
        return f"{', '.join(hosts[:limit])} and {more} more"
    if len(hosts) <= 1:
        return "".join(hosts)
    return f"{', '.join(hosts[:-1])} and {hosts[-1]}"
