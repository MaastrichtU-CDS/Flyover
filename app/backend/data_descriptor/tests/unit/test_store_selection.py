"""
Unit tests of the store selection (``services/store_selection.py``): which
store a map's endpoint names, the choice between the configured store and an
open project's, and the store service that follows that choice while each
request keeps the store it started on.
"""

import sys
from pathlib import Path

import pytest
from flask import Flask

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from services.store_selection import (  # noqa: E402
    CONFIGURED,
    LOCALHOST_NOTE,
    OTHER_ADDRESS,
    OTHER_REPOSITORY,
    OTHER_SERVER,
    PROJECT,
    PUBLIC_ADDRESS_NOTE,
    SelectedStoreService,
    StoreAddress,
    StoreNotAllowed,
    StoreSelection,
    pin_store,
    store_for_endpoint,
)

CONFIGURED_STORE = StoreAddress("http://rdf-store:7200", "userRepo")
# The servers the installation of these tests lets a map move the work to.
ALLOWED = ("store.example.org",)


class FakeStoreService:
    """Stands in for RDFStoreService: records the store it was built for."""

    def __init__(self, rdf_store_url, repo):
        self.rdf_store_url = rdf_store_url
        self.repo = repo

    def where(self):
        return (self.rdf_store_url, self.repo)


@pytest.fixture
def selection():
    return StoreSelection(CONFIGURED_STORE, service_factory=FakeStoreService)


# ---------------------------------------------------------------------------
# The store a map's endpoint names
# ---------------------------------------------------------------------------


class TestTheStoreAnEndpointNames:
    @pytest.mark.parametrize("endpoint", [None, "", "   "])
    def test_no_endpoint_means_the_configured_store(self, endpoint):
        assert store_for_endpoint(endpoint, CONFIGURED_STORE) is CONFIGURED_STORE

    def test_a_store_on_an_allowed_server_is_the_projects_and_external(self):
        address = store_for_endpoint(
            "https://store.example.org/repositories/aya/statements",
            CONFIGURED_STORE,
            ALLOWED,
        )

        assert address == StoreAddress(
            "https://store.example.org",
            "aya",
            PROJECT,
            "",
            external=True,
            map_endpoint="https://store.example.org/repositories/aya",
            mismatch=OTHER_SERVER,
        )
        assert address.describe()["external"] is True

    @pytest.mark.parametrize(
        "endpoint",
        [
            "http://localhost:7200/repositories/aya/statements",
            "http://127.0.0.1:7200/repositories/aya",
            "http://[::1]:8080/repositories/aya",
        ],
    )
    def test_localhost_means_the_configured_store_with_the_maps_repository(
        self, endpoint
    ):
        address = store_for_endpoint(endpoint, CONFIGURED_STORE)

        assert address.base_url == "http://rdf-store:7200"
        assert address.repository == "aya"
        assert address.source == PROJECT
        assert address.note == LOCALHOST_NOTE

    def test_the_example_maps_endpoint_is_the_configured_store_itself(self):
        # example_data's maps name localhost's userRepo: the store Flyover
        # is configured with, so nothing changes.
        address = store_for_endpoint(
            "http://localhost:7200/repositories/userRepo/statements", CONFIGURED_STORE
        )

        assert address.same_store(CONFIGURED_STORE)
        assert address.source == CONFIGURED
        assert address.note == LOCALHOST_NOTE

    def test_the_configured_store_written_out_is_still_the_configured_store(self):
        address = store_for_endpoint(
            "http://rdf-store:7200/repositories/userRepo/statements", CONFIGURED_STORE
        )

        assert address.same_store(CONFIGURED_STORE)
        assert address.source == CONFIGURED
        assert address.note == ""

    def test_an_endpoint_flyover_cannot_use_is_refused(self):
        with pytest.raises(ValueError, match="/repositories/<name>"):
            store_for_endpoint(
                "http://store.example.org/sparql", CONFIGURED_STORE, ALLOWED
            )


class TestAStoreOnAnotherServer:
    """Every step writes to the store in use, so a map only moves the work
    to another server when the installation allows that server."""

    def test_is_refused_unless_the_installation_allows_its_server(self):
        with pytest.raises(StoreNotAllowed) as raised:
            store_for_endpoint(
                "https://flyover:s3cret@store.example.org:7200/repositories/aya",
                CONFIGURED_STORE,
            )

        assert raised.value.host == "store.example.org"
        assert "s3cret" not in str(raised.value)
        # Callers that tell an unusable endpoint by ValueError still do.
        assert isinstance(raised.value, ValueError)

    @pytest.mark.parametrize(
        "endpoint",
        [
            "https://store.example.org.evil.test/repositories/aya",
            "https://evilstore.example.org/repositories/aya",
            "https://sub.store.example.org/repositories/aya",
            "https://store.example.org@evil.test/repositories/aya",
            "http://10.0.0.5:7200/repositories/aya",
            # The configured store's host, but another server on it.
            "http://rdf-store.evil.test:7200/repositories/userRepo",
        ],
    )
    def test_is_refused_when_its_server_only_looks_allowed(self, endpoint):
        with pytest.raises(StoreNotAllowed):
            store_for_endpoint(endpoint, CONFIGURED_STORE, ALLOWED)

    @pytest.mark.parametrize(
        "allowed, endpoint",
        [
            (("store.example.org",), "https://store.example.org/repositories/aya"),
            (("store.example.org",), "http://STORE.example.org:7200/repositories/aya"),
            (("*.example.org",), "https://a.store.example.org/repositories/aya"),
            (("10.0.0.5",), "http://10.0.0.5:7200/repositories/aya"),
            (("*",), "https://anywhere.test/repositories/aya"),
        ],
    )
    def test_is_the_projects_where_the_installation_allows_it(self, allowed, endpoint):
        address = store_for_endpoint(endpoint, CONFIGURED_STORE, allowed)

        assert address.source == PROJECT
        assert address.external is True

    @pytest.mark.parametrize(
        "endpoint",
        [
            "http://rdf-store:7200/repositories/aya/statements",
            "http://RDF-Store:7200/repositories/aya",
            "http://someone:else@rdf-store:7200/repositories/aya",
        ],
    )
    def test_another_repository_on_the_configured_server_needs_no_leave(self, endpoint):
        address = store_for_endpoint(endpoint, CONFIGURED_STORE)

        assert address.source == PROJECT
        assert address.repository == "aya"
        assert address.external is False

    @pytest.mark.parametrize(
        "endpoint",
        [
            # Another port, scheme or path is another server.
            "http://rdf-store:7300/repositories/aya",
            "https://rdf-store:7200/repositories/aya",
            "http://rdf-store:7200/graphdb/repositories/aya",
        ],
    )
    def test_another_server_on_the_configured_host_does(self, endpoint):
        with pytest.raises(StoreNotAllowed) as raised:
            store_for_endpoint(endpoint, CONFIGURED_STORE)

        assert raised.value.host == "rdf-store"

    def test_a_port_the_scheme_implies_names_the_same_server(self):
        configured = StoreAddress("https://graphdb.example.org", "userRepo")

        address = store_for_endpoint(
            "https://graphdb.example.org:443/repositories/aya", configured
        )

        assert address.external is False

    def test_the_configured_store_by_its_public_address_is_the_configured_store(self):
        configured = StoreAddress(
            "http://rdf-store:7200",
            "userRepo",
            public_base_url="https://graphdb.hospital.example",
        )

        other = store_for_endpoint(
            "https://graphdb.hospital.example/repositories/aya/statements", configured
        )
        same = store_for_endpoint(
            "https://graphdb.hospital.example/repositories/userRepo", configured
        )

        assert other == StoreAddress(
            "http://rdf-store:7200",
            "aya",
            PROJECT,
            PUBLIC_ADDRESS_NOTE,
            "https://graphdb.hospital.example",
            map_endpoint="https://graphdb.hospital.example/repositories/aya",
            mismatch=OTHER_REPOSITORY,
        )
        assert other.external is False
        assert same.source == CONFIGURED
        assert same.same_store(configured)

    def test_the_selection_knows_which_servers_its_installation_allows(self):
        selection = StoreSelection(
            CONFIGURED_STORE, FakeStoreService, allowed_hosts=["store.example.org"]
        )

        allowed = selection.for_endpoint("https://store.example.org/repositories/aya")

        assert allowed.external is True
        assert selection.allowed_hosts == ("store.example.org",)
        with pytest.raises(StoreNotAllowed):
            selection.for_endpoint("https://other.example.org/repositories/aya")
        # Naming a store changes nothing by itself.
        assert selection.current is CONFIGURED_STORE

    def test_a_selection_allows_no_other_server_unless_told(self, selection):
        assert selection.allowed_hosts == ()
        assert selection.for_endpoint(None) is CONFIGURED_STORE
        with pytest.raises(StoreNotAllowed):
            selection.for_endpoint("https://store.example.org/repositories/aya")


class TestHowAMapsPlaceDiffers:
    """The place a map's endpoint names against the store the installation
    is set up with: the default one here runs beside Flyover, which reaches
    it as rdf-store, and its users as localhost."""

    BESIDE = StoreAddress(
        "http://rdf-store:7200", "userRepo", public_base_url="http://localhost:7200"
    )

    @pytest.mark.parametrize(
        "endpoint",
        [
            "http://localhost:7200/repositories/userRepo",
            "http://localhost:7200/repositories/userRepo/statements",
            # Another name of this machine is the same place.
            "http://127.0.0.1:7200/repositories/userRepo",
            "http://[::1]:7200/repositories/userRepo",
            # The address Flyover itself reaches the store at.
            "http://rdf-store:7200/repositories/userRepo",
            "http://flyover:s3cret@localhost:7200/repositories/userRepo",
        ],
    )
    def test_a_map_that_names_the_installations_store_differs_in_nothing(
        self, endpoint
    ):
        address = store_for_endpoint(endpoint, self.BESIDE)

        assert address.mismatch == ""
        assert address.source == CONFIGURED
        assert address.describe()["mismatch"] == ""

    @pytest.mark.parametrize("endpoint", [None, "", "  "])
    def test_a_map_that_names_no_place_differs_in_nothing(self, endpoint):
        address = store_for_endpoint(endpoint, self.BESIDE)

        assert address.mismatch == ""
        assert address.map_endpoint == ""

    @pytest.mark.parametrize(
        "endpoint",
        [
            "http://localhost:7200/repositories/aya",
            "http://rdf-store:7200/repositories/aya/statements",
        ],
    )
    def test_another_repository_on_the_installations_store(self, endpoint):
        address = store_for_endpoint(endpoint, self.BESIDE)

        assert address.mismatch == OTHER_REPOSITORY
        assert address.repository == "aya"
        assert address.external is False

    @pytest.mark.parametrize(
        "endpoint",
        [
            # Another port, another path, another scheme.
            "http://localhost:7201/repositories/userRepo",
            "http://localhost:7200/graphdb/repositories/userRepo",
            "https://localhost:7200/repositories/userRepo",
            "http://127.0.0.1:8080/repositories/aya",
        ],
    )
    def test_an_address_on_this_machine_that_is_not_the_stores(self, endpoint):
        address = store_for_endpoint(endpoint, self.BESIDE)

        assert address.mismatch == OTHER_ADDRESS
        # Flyover works on its configured store all the same.
        assert address.base_url == "http://rdf-store:7200"
        assert address.external is False

    def test_an_address_on_this_machine_counts_before_the_repository(self):
        address = store_for_endpoint(
            "http://localhost:7201/repositories/aya", self.BESIDE
        )

        assert address.mismatch == OTHER_ADDRESS
        assert address.repository == "aya"

    def test_the_configured_store_itself_still_says_its_address_differs(self):
        address = store_for_endpoint(
            "http://localhost:7201/repositories/userRepo", self.BESIDE
        )

        assert address.source == CONFIGURED
        assert address.same_store(self.BESIDE)
        assert address.mismatch == OTHER_ADDRESS
        assert address.map_endpoint == "http://localhost:7201/repositories/userRepo"

    def test_localhost_is_another_address_than_a_store_reached_elsewhere(self):
        elsewhere = StoreAddress(
            "http://rdf-store:7200",
            "userRepo",
            public_base_url="https://graphdb.hospital.example",
        )

        address = store_for_endpoint(
            "http://localhost:7200/repositories/userRepo", elsewhere
        )

        assert address.mismatch == OTHER_ADDRESS
        assert address.describe()["url"] == (
            "https://graphdb.hospital.example/repositories/userRepo"
        )

    def test_without_a_public_address_flyover_takes_the_maps_word(self):
        # Flyover knows the store only as its container reaches it, so it
        # cannot tell which address on this machine is the store's.
        address = store_for_endpoint(
            "http://localhost:7201/repositories/userRepo", CONFIGURED_STORE
        )
        other = store_for_endpoint(
            "http://localhost:7201/repositories/aya", CONFIGURED_STORE
        )

        assert address.mismatch == ""
        assert other.mismatch == OTHER_REPOSITORY

    @pytest.mark.parametrize(
        "endpoint, mismatch",
        [
            ("http://localhost:7200/repositories/userRepo", ""),
            ("http://127.0.0.1:7200/repositories/userRepo", ""),
            ("http://localhost:7201/repositories/userRepo", OTHER_ADDRESS),
            ("http://localhost:7200/repositories/aya", OTHER_REPOSITORY),
        ],
    )
    def test_a_store_configured_on_this_machine_is_compared_by_its_own_address(
        self, endpoint, mismatch
    ):
        # Flyover run outside Docker, with its store on the same machine.
        on_this_machine = StoreAddress("http://localhost:7200", "userRepo")

        assert store_for_endpoint(endpoint, on_this_machine).mismatch == mismatch

    @pytest.mark.parametrize(
        "endpoint",
        [
            "https://store.example.org/repositories/userRepo",
            "https://store.example.org/repositories/aya",
        ],
    )
    def test_another_server_whatever_its_repository(self, endpoint):
        address = store_for_endpoint(endpoint, self.BESIDE, ALLOWED)

        assert address.mismatch == OTHER_SERVER
        assert address.external is True
        assert address.describe()["mismatch"] == "server"

    def test_the_browser_is_told_what_the_map_wrote_without_credentials(self):
        address = store_for_endpoint(
            "https://flyover:s3cret@store.example.org/repositories/aya/statements?x=1",
            self.BESIDE,
            ALLOWED,
        )

        assert address.describe()["mapEndpoint"] == (
            "https://store.example.org/repositories/aya"
        )
        assert "s3cret" not in str(address.describe())

    def test_the_address_shown_for_a_localhost_map_stays_the_public_one(self):
        address = store_for_endpoint(
            "http://localhost:7201/repositories/aya", self.BESIDE
        )

        described = address.describe()
        assert described["mapEndpoint"] == "http://localhost:7201/repositories/aya"
        assert described["url"] == "http://localhost:7200/repositories/aya"

    def test_what_a_map_wrote_makes_no_other_store(self):
        named = store_for_endpoint(
            "http://localhost:7201/repositories/userRepo", self.BESIDE
        )

        assert named.same_store(self.BESIDE)
        assert named.key == self.BESIDE.key


class TestTheAddressShown:
    PUBLIC = StoreAddress(
        "http://rdf-store:7200", "userRepo", public_base_url="http://localhost:7200"
    )

    def test_the_configured_store_is_shown_at_its_public_address(self):
        assert (
            self.PUBLIC.describe()["url"]
            == "http://localhost:7200/repositories/userRepo"
        )

    def test_without_a_public_address_the_stores_own_is_shown(self):
        assert CONFIGURED_STORE.describe()["url"] == (
            "http://rdf-store:7200/repositories/userRepo"
        )

    def test_a_localhost_endpoint_is_shown_at_the_configured_public_address(self):
        address = store_for_endpoint(
            "http://127.0.0.1:7200/repositories/aya/statements", self.PUBLIC
        )

        assert address.describe()["url"] == "http://localhost:7200/repositories/aya"
        assert address.base_url == "http://rdf-store:7200"

    def test_without_one_a_localhost_endpoint_is_shown_as_the_map_wrote_it(self):
        address = store_for_endpoint(
            "http://localhost:7200/repositories/aya/statements", CONFIGURED_STORE
        )

        assert address.describe()["url"] == "http://localhost:7200/repositories/aya"
        assert address.base_url == "http://rdf-store:7200"

    def test_another_server_is_shown_at_its_own_address(self):
        address = store_for_endpoint(
            "https://store.example.org/repositories/aya", self.PUBLIC, ALLOWED
        )

        assert address.describe()["url"] == "https://store.example.org/repositories/aya"

    def test_the_address_shown_does_not_make_another_store(self):
        assert self.PUBLIC.same_store(CONFIGURED_STORE)


class TestAStoreAddress:
    def test_the_browser_is_told_the_store_without_its_credentials(self):
        address = StoreAddress(
            "https://flyover:s3cret@store.example.org", "aya", PROJECT, "a note"
        )

        assert address.describe() == {
            "kind": "rdf-store",
            "repository": "aya",
            "url": "https://store.example.org/repositories/aya",
            "source": PROJECT,
            "note": "a note",
            "external": False,
            "mapEndpoint": "",
            "mismatch": "",
        }

    def test_the_same_store_written_differently_is_the_same_store(self):
        assert StoreAddress("http://rdf-store:7200/", "userRepo").same_store(
            StoreAddress("http://rdf-store:7200/repositories", "userRepo", PROJECT)
        )

    def test_another_repository_is_another_store(self):
        assert not CONFIGURED_STORE.same_store(
            StoreAddress("http://rdf-store:7200", "aya")
        )


# ---------------------------------------------------------------------------
# The selection and the store service that follows it
# ---------------------------------------------------------------------------

PROJECT_STORE = StoreAddress("http://project-store:7200", "aya", PROJECT)


class TestTheSelection:
    def test_the_configured_store_is_selected_first(self, selection):
        assert selection.current is CONFIGURED_STORE
        assert selection.service().where() == ("http://rdf-store:7200", "userRepo")

    def test_a_projects_store_can_be_selected_and_left_again(self, selection):
        selection.use(PROJECT_STORE)
        assert selection.service().where() == ("http://project-store:7200", "aya")

        selection.use_configured()
        assert selection.current is CONFIGURED_STORE

    def test_every_caller_shares_one_service_per_store(self, selection):
        first = selection.service(PROJECT_STORE)
        written_differently = StoreAddress("http://project-store:7200/", "aya")

        assert selection.service(written_differently) is first
        assert selection.service(CONFIGURED_STORE) is not first


class TestTheSelectedStoreService:
    def test_outside_a_request_each_call_follows_the_selection(self, selection):
        service = SelectedStoreService(selection)

        assert service.where() == ("http://rdf-store:7200", "userRepo")
        selection.use(PROJECT_STORE)
        assert service.where() == ("http://project-store:7200", "aya")
        assert service.repo == "aya"

    def test_a_request_keeps_the_store_it_started_on(self, selection):
        service = SelectedStoreService(selection)
        app = Flask(__name__)

        with app.test_request_context():
            assert service.repo == "userRepo"
            # Another request opens a project while this one is answered.
            selection.use(PROJECT_STORE)
            assert service.where() == ("http://rdf-store:7200", "userRepo")

        with app.test_request_context():
            assert service.where() == ("http://project-store:7200", "aya")

    def test_a_request_that_has_not_used_the_store_takes_the_current_one(
        self, selection
    ):
        service = SelectedStoreService(selection)
        app = Flask(__name__)

        with app.test_request_context():
            selection.use(PROJECT_STORE)
            assert service.repo == "aya"

    def test_its_description_names_the_store_without_credentials(self):
        secret = StoreAddress("https://u:pw@store.example.org", "aya")
        service = SelectedStoreService(StoreSelection(secret, FakeStoreService))

        assert "pw" not in repr(service)
        assert "store.example.org/repositories/aya" in repr(service)


class TestPinningAStore:
    def test_a_selected_store_service_is_pinned_to_the_current_store(self, selection):
        selection.use(PROJECT_STORE)
        pinned = pin_store(SelectedStoreService(selection))

        selection.use_configured()

        assert pinned.where() == ("http://project-store:7200", "aya")

    def test_any_other_service_is_kept_as_it_is(self):
        plain = FakeStoreService("http://rdf-store:7200", "userRepo")

        assert pin_store(plain) is plain
