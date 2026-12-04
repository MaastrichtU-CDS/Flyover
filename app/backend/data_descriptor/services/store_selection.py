"""
Which RDF store the app works on.

Flyover starts on the store its settings name (``FLYOVER_RDF_STORE_URL`` and
``FLYOVER_REPOSITORY_NAME``). An open project may name another one through
its map's top-level ``endpoint``; while it is open, every step (ingest,
describe, annotate, share and the suggestions) works on that store instead.

A map can only move the work to a store on another server when whoever
installed Flyover allows that server (``FLYOVER_ALLOWED_STORE_HOSTS``): every
step writes to the store in use, so a map that named any server it liked
could send a site's data anywhere. A repository on the configured store's own
server needs no such leave.

The place a map names and the store the installation is set up with (the one
that runs beside Flyover, or the one ``FLYOVER_RDF_STORE_URL`` names) may
differ: another server, another repository, or an address on this machine
that is not the configured store's. ``StoreAddress.mismatch`` says which, so
the status bar can say so beside the store.

``StoreSelection`` holds the choice. ``SelectedStoreService`` stands in the
app context where the store service used to be: it hands every call to the
service of the selected store, and a request keeps the store it started on,
so a project that changes while a request is answered never splits that
request over two stores.
"""

from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional, Sequence, Tuple
from urllib.parse import urlsplit

from flask import g, has_request_context

from services.rdf_store_service import RDFStoreService
from utils.allowed_hosts import host_is_allowed
from utils.rdf_store_url import (
    build_repository_endpoint,
    names_this_machine,
    normalise_rdf_store_base_url,
    repository_of_endpoint,
    without_credentials,
)

CONFIGURED = "configured"
PROJECT = "project"

# Why a map's localhost endpoint does not mean what it says inside Docker.
LOCALHOST_NOTE = (
    "The map's endpoint names this machine (localhost), which inside "
    "Flyover's container is the container itself, so Flyover uses its "
    "configured store with the map's repository."
)

# A map may name the configured store as its users reach it.
PUBLIC_ADDRESS_NOTE = (
    "The map's endpoint names Flyover's configured store by the address its "
    "users reach it at, so Flyover uses that store with the map's repository."
)
STORE_HOSTS_SETTING = "FLYOVER_ALLOWED_STORE_HOSTS"

# How the place a map's endpoint names differs from the store the
# installation is set up with (``StoreAddress.mismatch``; empty when it does
# not). The first that applies counts:
# - a store on another server, which Flyover then works on;
# - an address on this machine that is not the configured store's, which
#   Flyover reads as its configured store;
# - another repository on the configured store's server.
OTHER_SERVER = "server"
OTHER_ADDRESS = "address"
OTHER_REPOSITORY = "repository"
_DEFAULT_PORTS = {"http": 80, "https": 443}

# The name the store a request works on is kept under in flask.g.
_REQUEST_STORE = "flyover_store_address"


@dataclass(frozen=True)
class StoreAddress:
    """Where an RDF store is: its server's base URL and the repository.

    Attributes:
        base_url: The store server's base URL as the app reaches it,
            credentials included.
        repository: The repository's name.
        source: ``configured`` for the store the settings name, ``project``
            for one an open project's map names.
        note: Anything worth telling the user about how the address was found.
        public_base_url: The same server's base URL as its users reach it,
            for showing; empty when that is ``base_url``. Inside Docker the
            app reaches the configured store by its service name.
        external: Whether the store is on another server than the configured
            store's, so working on it sends the data there.
        map_endpoint: The repository address a map's endpoint names, as the
            map wrote its server and without credentials, for showing; empty
            for a store no map's endpoint named.
        mismatch: How that place differs from the store the installation is
            set up with: ``server``, ``address`` or ``repository`` (see
            ``OTHER_SERVER`` and the others), or empty when it does not.
    """

    base_url: str
    repository: str
    source: str = CONFIGURED
    note: str = ""
    public_base_url: str = ""
    external: bool = False
    map_endpoint: str = ""
    mismatch: str = ""

    @property
    def key(self) -> Tuple[str, str]:
        """What makes two addresses the same store."""
        base = normalise_rdf_store_base_url(self.base_url, self.repository)
        return base.rstrip("/"), self.repository

    @property
    def repository_url(self) -> str:
        """The repository's query endpoint, credentials included."""
        return build_repository_endpoint(self.base_url, self.repository)

    def same_store(self, other: "StoreAddress") -> bool:
        return self.key == other.key

    def describe(self) -> Dict[str, str]:
        """What the browser may be told: the address its users know the
        store by, never the credentials."""
        shown = build_repository_endpoint(
            self.public_base_url or self.base_url, self.repository
        )
        return {
            "kind": "rdf-store",
            "repository": self.repository,
            "url": without_credentials(shown),
            "source": self.source,
            "note": self.note,
            "external": self.external,
            "mapEndpoint": self.map_endpoint,
            "mismatch": self.mismatch,
        }


class StoreNotAllowed(ValueError):
    """A map's endpoint names a store on a server this installation does not
    let a map move the work to; ``host`` is that server's."""

    def __init__(self, host: str):
        super().__init__(f"this installation does not allow a store on {host}")
        self.host = host


def _server(base_url: str) -> Tuple[str, str, Optional[int], str]:
    """What tells one store server from another: scheme, host, port and
    path, without credentials, and with the scheme's own port filled in."""
    parts = urlsplit(normalise_rdf_store_base_url(base_url) or "")
    scheme = parts.scheme.lower()
    try:
        port = parts.port
    except ValueError:
        port = None
    return (
        scheme,
        (parts.hostname or "").lower(),
        port or _DEFAULT_PORTS.get(scheme),
        parts.path.rstrip("/"),
    )


def _same_server(one: str, other: str) -> bool:
    """Whether two base URLs name one server. Two names of this machine
    (localhost, 127.0.0.1) are one host."""
    first, second = _server(one), _server(other)
    if names_this_machine(one) and names_this_machine(other):
        return first[0] == second[0] and first[2:] == second[2:]
    return first == second


def _is_another_address(base_url: str, configured: StoreAddress) -> bool:
    """Whether ``base_url``, on this machine, is another address than the
    configured store's, as far as Flyover can tell.

    Flyover can tell when it knows the configured store's address outside
    its own container: the public address, or the store's own address when
    that is on this machine (Flyover run outside Docker). Knowing neither,
    it takes the map's word.
    """
    if not configured.public_base_url and not names_this_machine(configured.base_url):
        return False
    known = (configured.public_base_url, configured.base_url)
    return not any(_same_server(base_url, address) for address in known if address)


def store_for_endpoint(
    endpoint: Optional[str],
    configured: StoreAddress,
    allowed_hosts: Sequence[str] = (),
) -> StoreAddress:
    """The store a map's top-level ``endpoint`` names.

    An empty or missing endpoint means the configured store. A localhost or
    loopback endpoint means the configured store too, with the repository
    the map names: such endpoints are written for the annotation tool run on
    the host, and inside Flyover's container localhost is the container. So
    does an endpoint that names the configured store by the address its
    users reach it at.

    Any other server is one the work would move to, data and all: its host
    has to be in ``allowed_hosts`` (see ``utils.allowed_hosts``), and the
    address that comes back says it is ``external``.

    The address also says what the map wrote (``map_endpoint``) and how that
    differs from the configured store (``mismatch``).

    Raises:
        StoreNotAllowed: the endpoint names a server that is not allowed.
        ValueError: when the endpoint cannot be used; the message says why.
    """
    if endpoint is None or not str(endpoint).strip():
        return configured
    base_url, repository = repository_of_endpoint(str(endpoint))
    map_endpoint = without_credentials(build_repository_endpoint(base_url, repository))
    note, public_base_url, external, mismatch = "", "", False, ""
    if names_this_machine(base_url):
        if _is_another_address(base_url, configured):
            mismatch = OTHER_ADDRESS
        # Shown as its users know it: the configured store's public address,
        # else the localhost address the map wrote.
        public_base_url = configured.public_base_url or base_url
        base_url, note = configured.base_url, LOCALHOST_NOTE
    elif configured.public_base_url and _server(base_url) == _server(
        configured.public_base_url
    ):
        public_base_url = configured.public_base_url
        base_url, note = configured.base_url, PUBLIC_ADDRESS_NOTE
    elif _server(base_url) != _server(configured.base_url):
        host = urlsplit(base_url).hostname or ""
        if not host_is_allowed(host, allowed_hosts):
            raise StoreNotAllowed(host)
        external = True
        mismatch = OTHER_SERVER
    if not mismatch and repository != configured.repository:
        mismatch = OTHER_REPOSITORY
    found = StoreAddress(
        base_url,
        repository,
        PROJECT,
        note,
        public_base_url,
        external,
        map_endpoint,
        mismatch,
    )
    if found.same_store(configured):
        return StoreAddress(
            configured.base_url,
            repository,
            CONFIGURED,
            note,
            public_base_url,
            map_endpoint=map_endpoint,
            mismatch=mismatch,
        )
    return found


class StoreSelection:
    """The store the app works on: the configured one or an open project's.

    It keeps one store service per store, so every caller that asks for the
    same store shares one service. ``allowed_hosts`` lists the servers,
    besides the configured store's, that a project's map may name.
    """

    def __init__(
        self,
        configured: StoreAddress,
        service_factory: Callable[[str, str], Any] = RDFStoreService,
        allowed_hosts: Sequence[str] = (),
    ):
        self.configured = configured
        self.allowed_hosts = tuple(allowed_hosts)
        self._current = configured
        self._service_factory = service_factory
        self._services: Dict[Tuple[str, str], Any] = {}

    @property
    def current(self) -> StoreAddress:
        return self._current

    def for_endpoint(self, endpoint: Optional[str]) -> StoreAddress:
        """The store a map's ``endpoint`` names here (``store_for_endpoint``
        with this installation's configured store and allowed servers)."""
        return store_for_endpoint(endpoint, self.configured, self.allowed_hosts)

    def use(self, address: StoreAddress) -> None:
        """Work on ``address`` from the next request on."""
        self._current = address

    def use_configured(self) -> None:
        """Work on the configured store from the next request on."""
        self._current = self.configured

    def service(self, address: Optional[StoreAddress] = None) -> Any:
        """The store service of ``address``, or of the current store."""
        address = address or self._current
        service = self._services.get(address.key)
        if service is None:
            service = self._service_factory(address.base_url, address.repository)
            self._services[address.key] = service
        return service


class SelectedStoreService:
    """The store service of whichever store is selected.

    Attribute look-ups go to the service of the store the current request
    works on: the store selected when the request first used one. Outside a
    request (a background job, a test) they go to the store selected at the
    time of the look-up; a job that must stay on one store takes
    ``pinned()`` once and keeps it.
    """

    def __init__(self, selection: StoreSelection):
        self._selection = selection

    @property
    def selection(self) -> StoreSelection:
        return self._selection

    def pinned(self) -> Any:
        """The concrete store service this request (or this moment) works on."""
        if has_request_context():
            address = g.get(_REQUEST_STORE)
            if address is None:
                address = self._selection.current
                setattr(g, _REQUEST_STORE, address)
            return self._selection.service(address)
        return self._selection.service()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.pinned(), name)

    def __repr__(self) -> str:
        url = without_credentials(self._selection.current.repository_url)
        return f"<SelectedStoreService on {url!r}>"


def pin_store(service: Any) -> Any:
    """The concrete store service ``service`` works on right now.

    A background job takes this once, so it keeps writing to the store it
    started on even when the project changes while it runs. Any other
    service (a test double, a plain store service) is returned as it is.
    """
    pinned = getattr(service, "pinned", None)
    return pinned() if callable(pinned) else service
