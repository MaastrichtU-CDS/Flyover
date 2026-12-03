"""
Where Flyover may read a project's map from by its web address.

The server fetches such a map itself (``services.project_service.fetch_map``).
Left open, that would let whoever can reach Flyover have it read any address
the server can reach, the services on its own network among them, and let
whoever writes a link send Flyover on to one. Two rules prevent it. Both hold
for the address a user gives and for every address it sends Flyover on to:

- the host has to be on the installation's allowlist
  (``FLYOVER_ALLOWED_MAP_HOSTS``), which starts out with the sites maps are
  commonly shared on;
- the host must not be on a private network, unless the installation says
  so (``FLYOVER_ALLOW_PRIVATE_MAP_HOSTS``), as it may for a code hosting site
  on a hospital's own network. This machine itself (loopback), link-local
  addresses (where cloud providers serve a machine's credentials) and other
  special-purpose addresses are never read.

A host's addresses are looked up before the request, which looks them up
again: a host whose answer changes in between could slip through, which
takes control of the name service of an allowed host. A request that goes
through a proxy (``HTTPS_PROXY``) is the proxy's to connect, so the host's
own addresses are not looked up here; an address written as numbers is
always checked.
"""

import ipaddress
import socket
from dataclasses import dataclass, field
from typing import Callable, List, Tuple
from urllib.parse import urlsplit

from requests.utils import get_environ_proxies, select_proxy

from utils.allowed_hosts import host_is_allowed, listed

# The sites maps are commonly shared on, which every installation allows
# until it says otherwise: Bitbucket, Codeberg, GitHub (its pages and the
# raw files behind them), GitLab, SourceHut and Zenodo.
COMMON_MAP_HOSTS = (
    "bitbucket.org",
    "codeberg.org",
    "git.sr.ht",
    "github.com",
    "gitlab.com",
    "raw.githubusercontent.com",
    "zenodo.org",
)
MAP_HOSTS_SETTING = "FLYOVER_ALLOWED_MAP_HOSTS"
PRIVATE_HOSTS_SETTING = "FLYOVER_ALLOW_PRIVATE_MAP_HOSTS"
MAP_SCHEMES = ("http", "https")

OPEN_THE_FILE = "Download the map and open the file instead"

# Why an address is refused.
NOT_A_WEB_ADDRESS = "not-a-web-address"
NOT_ALLOWED = "not-allowed"
PRIVATE = "private"
SPECIAL = "special"


class MapSourceRefused(Exception):
    """An address Flyover may not read a map from, with why for the user."""

    def __init__(self, message: str, reason: str, host: str = ""):
        super().__init__(message)
        self.message = message
        self.reason = reason
        self.host = host


def _addresses_of(host: str, port: int) -> List[str]:
    """The addresses ``host`` has, as the name service gives them."""
    found = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return [entry[4][0] for entry in found]


def _goes_through_a_proxy(url: str) -> bool:
    """Whether a request for ``url`` is sent to a proxy, as the environment
    sets one (``HTTP_PROXY``, ``HTTPS_PROXY``, ``NO_PROXY``)."""
    return bool(select_proxy(url, get_environ_proxies(url)))


def address_kind(address: str) -> str:
    """What kind of address ``address`` is: ``public``, ``private`` (a
    private network) or ``special`` (this machine, link-local, multicast,
    unspecified or reserved).

    An IPv4 address carried inside an IPv6 one (mapped, or 6to4) counts as
    the IPv4 address it is.
    """
    ip = ipaddress.ip_address(address.split("%", 1)[0])
    if ip.version == 6:
        ip = ip.ipv4_mapped or ip.sixtofour or ip
    if (
        ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_unspecified
        or ip.is_reserved
    ):
        return SPECIAL
    return "public" if ip.is_global else PRIVATE


@dataclass(frozen=True)
class MapSources:
    """Which web addresses Flyover may read a project's map from.

    Attributes:
        hosts: The allowlist (see ``utils.allowed_hosts``).
        allow_private: Whether an allowed host may be on a private network.
        addresses_of: Looks up a host's addresses; a test's own stand-in.
        through_proxy: Whether a request for a URL goes through a proxy.
    """

    hosts: Tuple[str, ...] = COMMON_MAP_HOSTS
    allow_private: bool = False
    addresses_of: Callable[[str, int], List[str]] = field(
        default=_addresses_of, compare=False, repr=False
    )
    through_proxy: Callable[[str], bool] = field(
        default=_goes_through_a_proxy, compare=False, repr=False
    )

    def check(self, url: str) -> None:
        """Pass when Flyover may read ``url``.

        Raises:
            MapSourceRefused: with the reason, worded for the user.
        """
        parts = urlsplit(url or "")
        host = (parts.hostname or "").lower()
        if parts.scheme.lower() not in MAP_SCHEMES or not host:
            raise MapSourceRefused(
                "Give a web address that starts with http:// or https://.",
                NOT_A_WEB_ADDRESS,
            )
        if not host_is_allowed(host, self.hosts):
            raise MapSourceRefused(self._not_allowed(host), NOT_ALLOWED, host)
        try:
            port = parts.port
        except ValueError:
            raise MapSourceRefused(
                "The web address names a port that is not a number.",
                NOT_A_WEB_ADDRESS,
                host,
            ) from None
        for address in self._addresses_to_check(url, host, port, parts.scheme):
            kind = address_kind(address)
            if kind == SPECIAL:
                raise MapSourceRefused(
                    f"{host} is this machine or a special-purpose address, "
                    f"which Flyover never reads maps from. {OPEN_THE_FILE}.",
                    SPECIAL,
                    host,
                )
            if kind == PRIVATE and not self.allow_private:
                raise MapSourceRefused(
                    f"{host} is on a private network, which Flyover does not "
                    f"read maps from. {OPEN_THE_FILE}, or ask whoever installed "
                    f"Flyover to set {PRIVATE_HOSTS_SETTING} to true.",
                    PRIVATE,
                    host,
                )

    def _addresses_to_check(
        self, url: str, host: str, port: object, scheme: str
    ) -> List[str]:
        """The addresses a request for ``url`` would connect to, as far as
        this process can tell: the host's own when it is written as numbers,
        none when a proxy connects, else the ones its name has. A name that
        has none is the request's to report."""
        try:
            ipaddress.ip_address(host)
            return [host]
        except ValueError:
            pass
        if self.through_proxy(url):
            return []
        default_port = 443 if scheme.lower() == "https" else 80
        try:
            return list(self.addresses_of(host, port or default_port))
        except OSError:
            return []

    def _not_allowed(self, host: str) -> str:
        if not self.hosts:
            return (
                "This installation reads no maps from web addresses. "
                f"{OPEN_THE_FILE}."
            )
        return (
            "Flyover reads maps from web addresses only on the sites this "
            f"installation allows ({listed(self.hosts)}), and {host} is not "
            f"one of them. {OPEN_THE_FILE}, or ask whoever installed Flyover "
            f"to add {host} to {MAP_HOSTS_SETTING}."
        )
