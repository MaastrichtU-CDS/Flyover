"""
Tests of the application factory the API layer stands on
(``app_factory.py``): the settings read from the environment, the default
wiring of ``APP_CONTEXT`` (each helper delegating to the service production
uses), the guard against misspelt overrides, and the gunicorn entry point,
which is imported in a fresh process because it monkey-patches gevent.
"""

import json
import os
import re
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from unittest.mock import create_autospec

import pytest
import responses

import app_factory
from app_factory import AppSettings, SessionCache, build_app_context, create_app
from services.ingest_service import IngestService
from services.map_sources import COMMON_MAP_HOSTS, MapSources
from services.project_service import MapFetchError, fetch_map
from services.rdf_store_service import RDFStoreService
from services.store_selection import SelectedStoreService, StoreAddress, StoreSelection
from services.suggestions import SuggestionService
from tests.api.support import REPO, STORE_URL, api_settings

PACKAGE_DIR = Path(app_factory.__file__).parent
COMPOSE_FILE = PACKAGE_DIR.parents[2] / "docker-compose.yml"


class TestSettingsFromTheEnvironment:
    def test_the_docker_variables_point_at_the_store_and_the_image_folders(self):
        settings = AppSettings.from_env(
            {
                "FLYOVER_RDF_STORE_URL": "http://rdf-store:7200/",
                "FLYOVER_REPOSITORY_NAME": "userRepo",
            }
        )

        assert settings == AppSettings(
            rdf_store_url="http://rdf-store:7200",
            repo="userRepo",
            root_dir="/app/",
            child_dir="data_descriptor",
            upload_folder=os.path.join("data_descriptor", "static", "files"),
        )

    @pytest.mark.parametrize(
        "public_url, shown",
        [
            ("http://localhost:7200", "http://localhost:7200"),
            ("http://localhost:7200/", "http://localhost:7200"),
            ("http://localhost:7200/repositories/userRepo", "http://localhost:7200"),
            ("  ", ""),
        ],
    )
    def test_the_stores_public_address_is_read_and_normalised(self, public_url, shown):
        settings = AppSettings.from_env(
            {
                "FLYOVER_RDF_STORE_URL": "http://rdf-store:7200",
                "FLYOVER_REPOSITORY_NAME": "userRepo",
                "FLYOVER_RDF_STORE_PUBLIC_URL": public_url,
            }
        )

        assert settings.rdf_store_url == "http://rdf-store:7200"
        assert settings.rdf_store_public_url == shown

    @pytest.mark.parametrize(
        "environ, launcher_url, module",
        [
            ({}, "", "rdf-store"),
            (
                {"FLYOVER_STORE_LAUNCHER_URL": " http://store-launcher:7290 "},
                "http://store-launcher:7290",
                "rdf-store",
            ),
            ({"FLYOVER_RDF_STORE_MODULE": "rdf-store-2"}, "", "rdf-store-2"),
            ({"FLYOVER_RDF_STORE_MODULE": " "}, "", "rdf-store"),
        ],
    )
    def test_the_store_launcher_is_read_and_absent_without_its_address(
        self, environ, launcher_url, module
    ):
        for base in (
            {},
            {
                "FLYOVER_RDF_STORE_URL": "http://rdf-store:7200",
                "FLYOVER_REPOSITORY_NAME": "r",
            },
        ):
            settings = AppSettings.from_env({**base, **environ})

            assert settings.store_launcher_url == launcher_url
            assert settings.rdf_store_module == module

    def test_outside_docker_the_public_address_is_read_too(self):
        settings = AppSettings.from_env(
            {"FLYOVER_RDF_STORE_PUBLIC_URL": "http://graphdb.example.org"}
        )

        assert settings.rdf_store_public_url == "http://graphdb.example.org"

    def test_the_older_graphdb_variable_still_works(self):
        settings = AppSettings.from_env(
            {
                "FLYOVER_GRAPHDB_URL": "http://graphdb:7200",
                "FLYOVER_REPOSITORY_NAME": "r",
            }
        )

        assert (settings.rdf_store_url, settings.repo) == ("http://graphdb:7200", "r")

    def test_a_store_url_that_includes_the_repository_is_normalised(self):
        settings = AppSettings.from_env(
            {
                "FLYOVER_RDF_STORE_URL": "http://rdf-store:7200/repositories/userRepo",
                "FLYOVER_REPOSITORY_NAME": "userRepo",
            }
        )

        assert settings.rdf_store_url == "http://rdf-store:7200"

    @pytest.mark.parametrize(
        "environ",
        [
            {},
            {"FLYOVER_RDF_STORE_URL": "http://rdf-store:7200"},
            {"FLYOVER_REPOSITORY_NAME": "userRepo"},
            {"FLYOVER_RDF_STORE_URL": "", "FLYOVER_REPOSITORY_NAME": "userRepo"},
        ],
        ids=["nothing", "no-repository", "no-store", "empty-store"],
    )
    def test_without_both_variables_the_local_defaults_apply(self, environ):
        settings = AppSettings.from_env(environ)

        assert settings == AppSettings(
            rdf_store_url="http://localhost:7200",
            repo="userRepo",
            root_dir="",
            child_dir=".",
            upload_folder=os.path.join(".", "static", "files"),
        )

    def test_the_process_environment_is_read_by_default(self, monkeypatch):
        monkeypatch.setenv("FLYOVER_RDF_STORE_URL", "http://from-env:7200")
        monkeypatch.setenv("FLYOVER_REPOSITORY_NAME", "envRepo")

        assert AppSettings.from_env().repo == "envRepo"


IN_DOCKER = {
    "FLYOVER_RDF_STORE_URL": "http://rdf-store:7200",
    "FLYOVER_REPOSITORY_NAME": "userRepo",
}
IN_DOCKER_OR_NOT = pytest.mark.parametrize(
    "base", [IN_DOCKER, {}], ids=["docker", "local"]
)


class TestTheStoreServersAMapMayName:
    """``FLYOVER_ALLOWED_STORE_HOSTS``, in and outside Docker."""

    @IN_DOCKER_OR_NOT
    def test_an_installation_that_says_nothing_allows_no_other_server(self, base):
        assert AppSettings.from_env(dict(base)).allowed_store_hosts == ()

    @IN_DOCKER_OR_NOT
    def test_the_servers_it_lists_are_read(self, base):
        settings = AppSettings.from_env(
            {
                **base,
                "FLYOVER_ALLOWED_STORE_HOSTS": "store.hospital.example, *.aya.example",
            }
        )

        assert settings.allowed_store_hosts == (
            "store.hospital.example",
            "*.aya.example",
        )

    def test_an_entry_that_is_no_host_is_left_out(self):
        settings = AppSettings.from_env(
            {
                **IN_DOCKER,
                "FLYOVER_ALLOWED_STORE_HOSTS": "store.example.org, store_two!",
            }
        )

        # A typing error allows less, never more.
        assert settings.allowed_store_hosts == ("store.example.org",)


class TestTheSitesAMapIsReadFrom:
    """``FLYOVER_ALLOWED_MAP_HOSTS`` and ``FLYOVER_ALLOW_PRIVATE_MAP_HOSTS``,
    in and outside Docker."""

    @IN_DOCKER_OR_NOT
    def test_an_installation_that_says_nothing_reads_the_common_sites(self, base):
        settings = AppSettings.from_env(dict(base))

        assert settings.allowed_map_hosts == COMMON_MAP_HOSTS
        assert settings.allow_private_map_hosts is False

    @IN_DOCKER_OR_NOT
    def test_the_sites_it_lists_and_the_switch_are_read(self, base):
        settings = AppSettings.from_env(
            {
                **base,
                "FLYOVER_ALLOWED_MAP_HOSTS": "git.hospital.example zenodo.org",
                "FLYOVER_ALLOW_PRIVATE_MAP_HOSTS": " True ",
            }
        )

        assert settings.allowed_map_hosts == ("git.hospital.example", "zenodo.org")
        assert settings.allow_private_map_hosts is True

    @pytest.mark.parametrize("value", ["", "  ", ","])
    def test_a_list_set_to_nothing_allows_no_site(self, value):
        settings = AppSettings.from_env(
            {**IN_DOCKER, "FLYOVER_ALLOWED_MAP_HOSTS": value}
        )

        assert settings.allowed_map_hosts == ()

    @pytest.mark.parametrize("value", ["", "false", "0", "no", "yes", "1", "on"])
    def test_only_the_word_true_allows_private_networks(self, value):
        settings = AppSettings.from_env(
            {**IN_DOCKER, "FLYOVER_ALLOW_PRIVATE_MAP_HOSTS": value}
        )

        assert settings.allow_private_map_hosts is False

    def test_an_entry_that_is_no_host_is_left_out(self):
        settings = AppSettings.from_env(
            {**IN_DOCKER, "FLYOVER_ALLOWED_MAP_HOSTS": "git.example.org, -oops-"}
        )

        assert settings.allowed_map_hosts == ("git.example.org",)


class TestTheComposeFile:
    """What ``docker-compose.yml`` hands the app when the installer set
    nothing: the same as the app's own defaults."""

    @staticmethod
    def _default(setting: str) -> str:
        line = re.search(
            rf"^\s*- {setting}=\$\{{{setting}:?-([^}}]*)\}}\s*$",
            COMPOSE_FILE.read_text(encoding="utf-8"),
            re.MULTILINE,
        )
        assert line, f"docker-compose.yml does not set {setting}"
        return line.group(1)

    def _settings(self) -> AppSettings:
        return AppSettings.from_env(
            {
                **IN_DOCKER,
                **{
                    setting: self._default(setting)
                    for setting in (
                        "FLYOVER_ALLOWED_MAP_HOSTS",
                        "FLYOVER_ALLOW_PRIVATE_MAP_HOSTS",
                        "FLYOVER_ALLOWED_STORE_HOSTS",
                    )
                },
            }
        )

    def test_it_lists_the_common_map_sites(self):
        assert self._settings().allowed_map_hosts == COMMON_MAP_HOSTS

    def test_it_allows_no_private_network_and_no_other_store_server(self):
        settings = self._settings()

        assert settings.allow_private_map_hosts is False
        assert settings.allowed_store_hosts == ()

    def test_a_list_set_empty_stays_empty(self):
        # ${NAME-default}, not ${NAME:-default}: an installer who sets a
        # list to nothing means nothing, not the default.
        text = COMPOSE_FILE.read_text(encoding="utf-8")

        assert "${FLYOVER_ALLOWED_MAP_HOSTS-" in text
        assert "${FLYOVER_ALLOWED_STORE_HOSTS-" in text


class TestTheDefaultWiring:
    def test_create_app_builds_the_real_services_and_folders(self, tmp_path):
        settings = api_settings(tmp_path)

        app = create_app(settings, spa_dir=str(tmp_path / "spa"))

        context = app.config["APP_CONTEXT"]
        assert isinstance(context["session_cache"], SessionCache)
        assert context["session_cache"].repo == REPO
        # The store service is the selected store's, and the configured
        # store is selected until a project names another.
        selection = context["store_selection"]
        assert isinstance(selection, StoreSelection)
        assert selection.current == StoreAddress(STORE_URL, REPO)
        assert isinstance(context["rdf_store_service"], SelectedStoreService)
        assert isinstance(context["rdf_store_service"].pinned(), RDFStoreService)
        assert context["rdf_store_service"].pinned() is selection.service()
        assert context["rdf_store_service"].repo == REPO
        assert context["rdf_store_service"].rdf_store_url == STORE_URL
        assert isinstance(context["suggestion_service"], SuggestionService)
        assert context["upload_folder"] == settings.upload_folder
        assert os.path.isdir(settings.upload_folder)
        assert app.config["rdf_store_url"] == STORE_URL
        assert app.config["repo"] == REPO
        assert app.config["DEBUG"] is False
        assert Path(app.static_folder) == PACKAGE_DIR / "static"

    def test_an_unknown_override_is_refused(self, tmp_path):
        with pytest.raises(
            ValueError, match=r"Unknown APP_CONTEXT entries: \['rdf_store_servce'\]"
        ):
            build_app_context(api_settings(tmp_path), {"rdf_store_servce": object()})

    def test_the_defaults_act_on_the_overridden_session(self, tmp_path, monkeypatch):
        ingest = create_autospec(IngestService)
        ingest.return_value.run_triplifier.return_value = (True, "done", ["out.ttl"])
        monkeypatch.setattr(app_factory, "IngestService", ingest)
        session = SessionCache(REPO)
        session.csvData, session.csvTableNames = ["frame"], ["patients"]
        settings = api_settings(tmp_path)

        context = build_app_context(settings, {"session_cache": session})
        result = context["run_triplifier"]("triplifierCSV.properties")

        assert result == (True, "done")
        assert session.output_files == ["out.ttl"]
        ingest.return_value.run_triplifier.assert_called_once_with(
            "triplifierCSV.properties",
            settings.root_dir,
            settings.child_dir,
            csv_data_list=["frame"],
            csv_table_names=["patients"],
        )


@pytest.fixture
def wiring(tmp_path, monkeypatch):
    """The default context with the services it delegates to replaced."""
    ingest = create_autospec(IngestService)
    describe = create_autospec(app_factory.DescribeService)
    spawned = []
    monkeypatch.setattr(app_factory, "IngestService", ingest)
    monkeypatch.setattr(app_factory, "DescribeService", describe)
    monkeypatch.setattr(app_factory.gevent, "spawn", lambda *a: spawned.append(a) or a)
    settings = api_settings(tmp_path)
    store = create_autospec(RDFStoreService, instance=True)
    # Instance attributes set in __init__ are invisible to autospec.
    store.rdf_store_url = STORE_URL
    store.repo = REPO
    context = build_app_context(settings, {"rdf_store_service": store})
    return {
        "context": context,
        "settings": settings,
        "ingest": ingest,
        "describe": describe,
        "spawned": spawned,
        "store": store,
    }


@pytest.fixture
def selected_wiring(tmp_path, monkeypatch):
    """The default context, store service included, with the ingest replaced."""
    ingest = create_autospec(IngestService)
    spawned = []
    monkeypatch.setattr(app_factory, "IngestService", ingest)
    monkeypatch.setattr(app_factory.gevent, "spawn", lambda *a: spawned.append(a) or a)
    context = build_app_context(api_settings(tmp_path))
    return {
        "context": context,
        "ingest": ingest,
        "spawned": spawned,
        "selection": context["store_selection"],
    }


PROJECT_STORE = StoreAddress("http://project-store:7200", "projectRepo", "project")


class TestTheSelectedStore:
    def test_an_upload_goes_to_the_store_selected_at_that_time(self, selected_wiring):
        selected_wiring["selection"].use(PROJECT_STORE)

        selected_wiring["context"]["upload_func"]("CSV", ["a.ttl"])

        upload = selected_wiring["ingest"].return_value.upload_multiple_graphs
        assert upload.call_args.args[1:3] == (
            "http://project-store:7200",
            "projectRepo",
        )

    def test_the_relationship_jobs_keep_the_store_they_started_on(
        self, selected_wiring
    ):
        selection = selected_wiring["selection"]
        selection.use(PROJECT_STORE)

        selected_wiring["context"]["start_background"](SessionCache(REPO))
        selection.use_configured()

        on_project_store = selection.service(PROJECT_STORE)
        assert [job[2] for job in selected_wiring["spawned"]] == [
            on_project_store,
            on_project_store,
        ]
        assert on_project_store.rdf_store_url == "http://project-store:7200"

    def test_a_store_selection_can_be_passed_in(self, tmp_path):
        selection = StoreSelection(StoreAddress("http://elsewhere:7200", "other"))

        context = build_app_context(
            api_settings(tmp_path), {"store_selection": selection}
        )

        assert context["store_selection"] is selection
        assert context["rdf_store_service"].rdf_store_url == "http://elsewhere:7200"


class TestTheAllowedStoreServers:
    def test_the_store_selection_gets_the_installations_list(self, tmp_path):
        settings = replace(
            api_settings(tmp_path), allowed_store_hosts=("store.hospital.example",)
        )

        selection = build_app_context(settings)["store_selection"]

        assert selection.allowed_hosts == ("store.hospital.example",)


class TestTheAllowedMapSites:
    def test_a_map_is_fetched_from_the_installations_sites_only(self, tmp_path):
        settings = replace(
            api_settings(tmp_path),
            allowed_map_hosts=("git.hospital.example",),
            allow_private_map_hosts=True,
        )

        fetch = build_app_context(settings)["fetch_map"]

        assert fetch.func is fetch_map
        assert fetch.keywords == {
            "sources": MapSources(hosts=("git.hospital.example",), allow_private=True)
        }

    def test_the_default_wiring_refuses_a_site_that_is_not_listed(self, tmp_path):
        fetch = build_app_context(api_settings(tmp_path))["fetch_map"]

        with responses.RequestsMock() as web:
            with pytest.raises(MapFetchError) as refused:
                fetch("https://maps.example.net/aya.jsonld")
            requested = len(web.calls)

        assert refused.value.reason == "refused"
        assert refused.value.upstream is False
        assert requested == 0


class TestTheDefaultHelpers:
    @pytest.mark.parametrize("file_type", ["CSV", "Excel"])
    def test_file_uploads_send_every_triplified_graph(self, wiring, file_type):
        settings = wiring["settings"]

        wiring["context"]["upload_func"](file_type, ["a.ttl", "b.ttl"])

        wiring["ingest"].return_value.upload_multiple_graphs.assert_called_once_with(
            settings.root_dir,
            STORE_URL,
            REPO,
            ["a.ttl", "b.ttl"],
            data_background=False,
        )

    def test_a_database_ingest_uploads_the_ontology_then_the_data(self, wiring):
        settings = wiring["settings"]

        wiring["context"]["upload_func"]("Postgres", None)

        wiring["ingest"].return_value.upload_ontology_then_data.assert_called_once_with(
            settings.root_dir, STORE_URL, REPO, data_background=False
        )

    def test_an_upload_goes_to_the_store_the_service_names_at_that_time(self, wiring):
        # The store service, not the settings the app started with, says
        # where the graphs go: an upload follows a store that changed since.
        wiring["store"].rdf_store_url = "http://another-store:7200"
        wiring["store"].repo = "projectRepo"

        wiring["context"]["upload_func"]("CSV", ["a.ttl"])

        wiring["ingest"].return_value.upload_multiple_graphs.assert_called_once_with(
            wiring["settings"].root_dir,
            "http://another-store:7200",
            "projectRepo",
            ["a.ttl"],
            data_background=False,
        )

    def test_the_relationship_jobs_run_as_greenlets_on_the_store(self, wiring):
        session = SessionCache(REPO)

        wiring["context"]["start_background"](session)

        assert wiring["spawned"] == [
            (wiring["ingest"].background_pk_fk_processing, session, wiring["store"]),
            (
                wiring["ingest"].background_cross_graph_processing,
                session,
                wiring["store"],
            ),
        ]

    def test_the_database_connection_is_handed_to_the_ingest_service(self, wiring):
        settings = wiring["settings"]

        wiring["context"]["handle_postgres"]("user", "pw", "db.example", "clinic", "t")

        wiring[
            "ingest"
        ].return_value.handle_postgres_connection.assert_called_once_with(
            "user",
            "pw",
            "db.example",
            "clinic",
            "t",
            settings.root_dir,
            settings.child_dir,
        )

    def test_the_lookups_delegate_to_their_services(self, wiring, monkeypatch):
        session = SessionCache(REPO)
        looked_up = []
        monkeypatch.setattr(
            app_factory,
            "get_semantic_map_for_annotation",
            lambda sc, key, table: looked_up.append((sc, key, table))
            or ("map", "db", True),
        )
        context = wiring["context"]

        context["has_semantic_map"](session)
        context["get_table_names"](session)

        wiring["describe"].has_semantic_map.assert_called_once_with(session)
        wiring["ingest"].get_table_names_from_mapping.assert_called_once_with(session)
        assert context["get_semantic_map"](session) == ("map", "db", True)
        assert context["get_semantic_map"](session, "centre_x") == ("map", "db", True)
        assert context["get_semantic_map"](
            session, database_key="centre_x", table_key="visits"
        ) == ("map", "db", True)
        assert looked_up == [
            (session, None, None),
            (session, "centre_x", None),
            (session, "centre_x", "visits"),
        ]

    @pytest.mark.parametrize(
        "map_db, target, expected",
        [
            ("patients", "patients", True),
            ("patients.csv", "patients", True),
            ("patients", "visits", False),
            (None, "anything", True),
        ],
    )
    def test_the_name_matcher_is_the_store_services(
        self, wiring, map_db, target, expected
    ):
        assert wiring["context"]["name_matcher"](map_db, target) is expected

    def test_the_local_map_is_formulated_from_the_legacy_map_and_the_database(
        self, wiring
    ):
        session_cache = wiring["context"]["session_cache"]
        session_cache.global_semantic_map = {"database_name": "template"}
        session_cache.descriptive_info = {
            "patients": {"age": {"description": "Variable description: Age"}},
            "visits": {},
        }

        # The autospecced service refuses a call that misses an argument.
        wiring["context"]["formulate_local_map"]("patients")

        wiring["describe"].formulate_local_semantic_map.assert_called_once_with(
            {"database_name": "template"},
            "patients",
            {"age": {"description": "Variable description: Age"}},
        )

    def test_a_database_not_described_yet_gets_no_descriptions(self, wiring):
        session_cache = wiring["context"]["session_cache"]
        session_cache.global_semantic_map = {"database_name": "template"}

        wiring["context"]["formulate_local_map"]("patients")

        call = wiring["describe"].formulate_local_semantic_map.call_args
        assert call.args[2] is None


class TestTheGunicornEntryPoint:
    def test_the_entry_point_builds_the_app_in_a_fresh_process(self, tmp_path):
        # data_descriptor_main monkey-patches gevent at import, so it is
        # imported in its own process, as gunicorn would.
        probe = (
            "import json, data_descriptor_main as main;"
            "app = main.app;"
            "print(json.dumps({"
            "'routes': sorted(r.rule for r in app.url_map.iter_rules()),"
            "'store': app.config['rdf_store_url'], 'repo': app.config['repo'],"
            "'compress': 'COMPRESS_MIMETYPES' in app.config}))"
        )
        environment = {
            **os.environ,
            "PYTHONPATH": os.pathsep.join([str(PACKAGE_DIR), *sys.path]),
            "FLYOVER_RDF_STORE_URL": "http://rdf-store:7200",
            "FLYOVER_REPOSITORY_NAME": "userRepo",
        }

        # A fixed argv and no shell.
        result = subprocess.run(  # nosec B603
            [sys.executable, "-c", probe],
            cwd=tmp_path,
            env=environment,
            capture_output=True,
            text=True,
            timeout=120,
        )

        assert result.returncode == 0, result.stderr
        built = json.loads(result.stdout.strip().splitlines()[-1])
        assert built["store"] == "http://rdf-store:7200"
        assert built["repo"] == "userRepo"
        assert built["compress"] is True
        assert "/api/v1/suggestions/status" in built["routes"]
        assert "/<path:subpath>" in built["routes"]
        assert len(built["routes"]) == 54
