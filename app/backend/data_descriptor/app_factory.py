"""
Application factory for the Flyover backend.

``create_app()`` builds the Flask app the way production runs it: the
controller blueprints, the Vue SPA served at the root, the refusal of
state-changing requests from other sites, JSON errors for the JSON API,
response compression
(``utils/response_compression.py``), and the ``APP_CONTEXT`` the controllers read
their services and helpers from.

The gunicorn entry point (``data_descriptor_main.py``) applies gevent's
monkey patching first and then calls ``create_app()`` with the settings it
reads from the environment. Tests call it with their own settings and
replace the services and helpers through ``context``, so they drive the same
wiring production uses.
"""

import json
import os
from dataclasses import dataclass
from functools import partial
from typing import Any, Dict, Mapping, Optional, Tuple
from urllib.parse import urlsplit

import gevent
from flask import Flask, abort, current_app, request, send_from_directory
from werkzeug.exceptions import HTTPException
from werkzeug.security import safe_join

from controllers import (
    annotate_bp,
    describe_bp,
    ingest_bp,
    project_bp,
    share_bp,
    store_bp,
    suggestions_bp,
)
from services.describe_service import DescribeService
from services.ingest_service import IngestService
from services.map_sources import COMMON_MAP_HOSTS, MapSources
from services.project_service import ProjectService, fetch_map
from services.rdf_store_service import RDFStoreService
from services.store_datasets import StoreDatasets
from services.store_launcher import StoreLauncher
from services.store_lifecycle import StoreLifecycle
from services.store_selection import (
    SelectedStoreService,
    StoreAddress,
    StoreSelection,
    pin_store,
)
from services.suggestions import SuggestionService
from utils.allowed_hosts import parse_allowed_hosts
from utils.response_compression import FlyoverCompress
from utils.rdf_store_url import normalise_rdf_store_base_url
from utils.session_helpers import get_semantic_map_for_annotation

# The Vite build output is copied into data_descriptor/spa/ by the Dockerfile.
SPA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "spa")

STATE_CHANGING_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})


@dataclass(frozen=True)
class AppSettings:
    """Where the app finds the RDF store and keeps its working files.

    Attributes:
        rdf_store_url: Base URL of the RDF store, as the app reaches it.
        repo: RDF store repository name.
        root_dir: Directory the triplifier output and uploads are read from.
        child_dir: The package directory below ``root_dir``.
        upload_folder: Where uploaded annotation maps are saved.
        rdf_store_public_url: Base URL of the same store as its users reach
            it, shown in the UI. Inside Docker the app reaches the store by
            its service name (``rdf-store``), which means nothing to a user;
            empty means the UI shows ``rdf_store_url``.
        store_launcher_url: Where the stack's store launcher answers, which
            starts the local store once a user chooses to work on it; empty
            where the stack runs none, and then the store counts as running.
        rdf_store_module: The launcher's name for the local RDF store.
        allowed_store_hosts: The servers, besides the configured store's,
            that a project's map may move the work to (and so send the data
            to); none unless the installation names them.
        allowed_map_hosts: The sites a project's map may be read from by
            its web address: the common ones, unless the installation says
            otherwise.
        allow_private_map_hosts: Whether such a site may be on a private
            network, as a hospital's own code hosting site is.
    """

    rdf_store_url: str
    repo: str
    root_dir: str
    child_dir: str
    upload_folder: str
    rdf_store_public_url: str = ""
    store_launcher_url: str = ""
    rdf_store_module: str = "rdf-store"
    allowed_store_hosts: Tuple[str, ...] = ()
    allowed_map_hosts: Tuple[str, ...] = COMMON_MAP_HOSTS
    allow_private_map_hosts: bool = False

    @property
    def state_file(self) -> str:
        """Where the open project is kept for the next worker.

        It sits next to the package's folders, never in ``static/`` (which
        Flask serves): the map may name its store with credentials.
        """
        return os.path.join(self.root_dir, self.child_dir, "state", "open_project.json")

    @classmethod
    def from_env(cls, environ: Optional[Mapping[str, str]] = None) -> "AppSettings":
        """Read the settings the Docker image passes in, or local defaults."""
        env = os.environ if environ is None else environ
        rdf_store_url = env.get("FLYOVER_RDF_STORE_URL") or env.get(
            "FLYOVER_GRAPHDB_URL"
        )
        repo = env.get("FLYOVER_REPOSITORY_NAME")
        public_url = (env.get("FLYOVER_RDF_STORE_PUBLIC_URL") or "").strip()
        launcher = {
            "store_launcher_url": (env.get("FLYOVER_STORE_LAUNCHER_URL") or "").strip(),
            "rdf_store_module": (env.get("FLYOVER_RDF_STORE_MODULE") or "").strip()
            or "rdf-store",
        }
        # What a project's map may make Flyover reach (see
        # utils/allowed_hosts.py). An unset list keeps its default; one set
        # to nothing allows nothing.
        reach = {
            "allowed_store_hosts": parse_allowed_hosts(
                env.get("FLYOVER_ALLOWED_STORE_HOSTS")
            ),
            "allowed_map_hosts": parse_allowed_hosts(
                env.get("FLYOVER_ALLOWED_MAP_HOSTS"), COMMON_MAP_HOSTS
            ),
            "allow_private_map_hosts": (
                env.get("FLYOVER_ALLOW_PRIVATE_MAP_HOSTS") or ""
            )
            .strip()
            .lower()
            == "true",
        }
        if rdf_store_url and repo:
            # Assume it is running in Docker
            child_dir = "data_descriptor"
            return cls(
                rdf_store_url=normalise_rdf_store_base_url(rdf_store_url, repo),
                repo=repo,
                root_dir="/app/",
                child_dir=child_dir,
                upload_folder=os.path.join(child_dir, "static", "files"),
                rdf_store_public_url=normalise_rdf_store_base_url(public_url, repo),
                **launcher,
                **reach,
            )
        # Assume it is not running in Docker
        child_dir = "."
        return cls(
            rdf_store_url="http://localhost:7200",
            repo="userRepo",
            root_dir="",
            child_dir=child_dir,
            upload_folder=os.path.join(child_dir, "static", "files"),
            rdf_store_public_url=normalise_rdf_store_base_url(public_url, "userRepo"),
            **launcher,
            **reach,
        )


class SessionCache:
    """
    Session cache for storing application state.

    This class holds session-specific data for the Flyover application,
    including RDF store configuration, semantic mappings, and processing status.
    There is one instance per app, shared by every request (and every browser).

    Attributes:
        repo: RDF store repository name
        csvData: List of parsed CSV dataframes
        csvTableNames: List of table names derived from CSV filenames
        global_semantic_map: DEPRECATED - Legacy JSON semantic map (for backward compatibility)
        jsonld_mapping: JSONLDMapping object for JSON-LD format semantic maps
        existing_graph: Boolean indicating if data graph exists
        databases: List of database names from the RDF store
        descriptive_info: Variable description metadata by database
        DescriptiveInfoDetails: Detailed variable info (categories, units) by database
        StatusToDisplay: Message to display on status pages
        pk_fk_data: Primary key/foreign key relationship data
        pk_fk_status: PK/FK processing status ("processing", "success", "failed")
        cross_graph_link_data: Cross-graph linking relationship data
        cross_graph_link_status: Cross-graph processing status
        annotation_status: Annotation results by variable
        annotation_progress: How far the latest annotation run is
        annotation_json_path: Path to uploaded annotation JSON file
        output_files: List of output files from triplification

    Removed attributes (no longer used):
        table, url, username, password, db_name, conn: PostgreSQL connection
            details - removed as PostgreSQL connections are no longer managed
            via the session cache.
        file_path, col_cursor, uploaded_file: File handling attributes -
            removed as file handling is now managed in the frontend.
    """

    def __init__(self, repo: str):
        # RDF store configuration
        self.repo = repo

        # CSV data storage
        self.csvData = None
        self.csvTableNames = None

        # Semantic mapping storage
        # DEPRECATED: global_semantic_map is deprecated in favor of jsonld_mapping.
        # Kept for backward compatibility with legacy JSON uploads.
        # Scheduled for removal in a future version.
        self.global_semantic_map = None
        self.jsonld_mapping = None  # Store JSONLDMapping object for JSON-LD format

        # Application state
        self.existing_graph = False
        self.databases = None
        self.descriptive_info = None
        self.DescriptiveInfoDetails = None
        self.StatusToDisplay = None

        # Relationship processing
        self.pk_fk_data = None
        self.pk_fk_status = None  # "processing", "success", "failed"
        self.cross_graph_link_data = None
        self.cross_graph_link_status = None

        # Annotation state
        self.annotation_status = None  # Store annotation results
        self.annotation_progress = None  # See /api/v1/annotation-progress
        self.annotation_json_path = None  # Store path to the uploaded JSON file

        # Output files from triplification
        self.output_files = None


def build_app_context(
    settings: AppSettings, overrides: Optional[Mapping[str, Any]] = None
) -> Dict[str, Any]:
    """Build the ``APP_CONTEXT`` the controllers read.

    ``overrides`` replaces entries of the default wiring. The session cache,
    the store selection and the two services are resolved first, so the
    default helpers act on the ones that end up in the context. An unknown
    entry is an error: it would otherwise sit unused next to the default it
    was meant to replace.

    The default store service is the selected store's: the configured store
    until a project names another one (see ``services/store_selection.py``).
    """
    overrides = dict(overrides or {})
    session_cache = (
        overrides["session_cache"]
        if "session_cache" in overrides
        else SessionCache(settings.repo)
    )
    store_selection = (
        overrides["store_selection"]
        if "store_selection" in overrides
        else StoreSelection(
            StoreAddress(
                settings.rdf_store_url,
                settings.repo,
                public_base_url=settings.rdf_store_public_url,
            ),
            allowed_hosts=settings.allowed_store_hosts,
        )
    )
    rdf_store_service = (
        overrides["rdf_store_service"]
        if "rdf_store_service" in overrides
        else SelectedStoreService(store_selection)
    )
    project_service = (
        overrides["project_service"]
        if "project_service" in overrides
        else ProjectService(session_cache, store_selection, settings.state_file)
    )
    store_lifecycle = (
        overrides["store_lifecycle"]
        if "store_lifecycle" in overrides
        else StoreLifecycle(
            store_selection,
            (
                StoreLauncher(settings.store_launcher_url)
                if settings.store_launcher_url
                else None
            ),
            module=settings.rdf_store_module,
        )
    )
    suggestion_service = (
        overrides["suggestion_service"]
        if "suggestion_service" in overrides
        else SuggestionService()
    )
    root_dir = settings.root_dir
    child_dir = settings.child_dir

    def run_triplifier(properties_file: str) -> tuple:
        """Run triplifier and cache output files in session_cache."""
        result = IngestService().run_triplifier(
            properties_file,
            root_dir,
            child_dir,
            csv_data_list=getattr(session_cache, "csvData", None),
            csv_table_names=getattr(session_cache, "csvTableNames", None),
        )
        session_cache.output_files = result[2]
        return result[:2]

    def upload_func(file_type: str, output_files: Optional[list]) -> tuple:
        """Upload the triplifier's output to the store the service works on."""
        store = pin_store(rdf_store_service)
        store_url, repo = store.rdf_store_url, store.repo
        if file_type in ("CSV", "Excel"):
            return IngestService().upload_multiple_graphs(
                root_dir, store_url, repo, output_files, data_background=False
            )
        return IngestService().upload_ontology_then_data(
            root_dir, store_url, repo, data_background=False
        )

    context: Dict[str, Any] = {
        "session_cache": session_cache,
        "store_selection": store_selection,
        "rdf_store_service": rdf_store_service,
        "project_service": project_service,
        # Starts the local store once a user chooses to work on it, and
        # tells the status bar where the store stands.
        "store_lifecycle": store_lifecycle,
        "upload_folder": settings.upload_folder,
        "root_dir": root_dir,
        "child_dir": child_dir,
        "run_triplifier": run_triplifier,
        "suggestion_service": suggestion_service,
        "upload_func": upload_func,
        # The jobs run on after the request: each keeps the store the ingest
        # wrote to, even if the project changes while it runs.
        "start_background": lambda sc: [
            gevent.spawn(
                IngestService.background_pk_fk_processing,
                sc,
                pin_store(rdf_store_service),
            ),
            gevent.spawn(
                IngestService.background_cross_graph_processing,
                sc,
                pin_store(rdf_store_service),
            ),
        ],
        "handle_postgres": lambda username, password, postgres_url, postgres_db, table: (
            IngestService().handle_postgres_connection(
                username,
                password,
                postgres_url,
                postgres_db,
                table,
                root_dir,
                child_dir,
            )
        ),
        "has_semantic_map": lambda sc: DescribeService.has_semantic_map(sc),
        # A legacy JSON map becomes one database's local map: the session's
        # legacy map, filled in from what the user described for that database.
        "formulate_local_map": lambda db: DescribeService.formulate_local_semantic_map(
            session_cache.global_semantic_map,
            db,
            (session_cache.descriptive_info or {}).get(db),
        ),
        "get_table_names": lambda sc: IngestService.get_table_names_from_mapping(sc),
        "name_matcher": lambda map_db, target_db: (
            RDFStoreService.graph_database_find_name_match(map_db, target_db)
        ),
        "get_semantic_map": lambda sc, database_key=None, table_key=None: (
            get_semantic_map_for_annotation(sc, database_key, table_key)
        ),
        # A project's map from a web address, read only from where the
        # installation allows.
        "fetch_map": partial(
            fetch_map,
            sources=MapSources(
                hosts=settings.allowed_map_hosts,
                allow_private=settings.allow_private_map_hosts,
            ),
        ),
        # The datasets of a store (a store service), for the status bar's panel.
        "store_datasets": lambda store: StoreDatasets(store.rdf_store_url, store.repo),
    }

    unknown = set(overrides) - set(context)
    if unknown:
        raise ValueError(f"Unknown APP_CONTEXT entries: {sorted(unknown)}")
    context.update(overrides)
    return context


def _refuse_requests_from_other_sites() -> None:
    """Refuse a state-changing request that a page on another site sent.

    Flyover's forms (``/upload``, ``/units``, ``/end``) carry no CSRF token,
    so without this any page the user visits could submit them to the Flyover
    on their machine. Browsers name the sending page's origin in ``Origin``
    (older ones only in ``Referer``); a request naming another host or port
    is refused with a 403. Requests with neither header (scripts, curl) do not
    come from a page and are let through. A reverse proxy in front of Flyover
    must pass the original ``Host`` header on.
    """
    if request.method not in STATE_CHANGING_METHODS:
        return
    source = request.headers.get("Origin") or request.headers.get("Referer")
    if not source:
        return
    if urlsplit(source).netloc.lower() != request.host.lower():
        abort(403)


def _catch_up_with_the_open_project() -> None:
    """Work on the project the state file names before answering.

    A worker gunicorn started after the project changed would otherwise
    answer from the state the app had when it was built (see
    ``services/project_service.py``).
    """
    current_app.config["APP_CONTEXT"]["project_service"].sync()


def _is_api_path(path: str) -> bool:
    return path == "/api" or path.startswith("/api/")


def _answer_http_error(error: HTTPException):
    """Answer an HTTP error in the form the client reads.

    The JSON API under ``/api/``, and any client that asks for JSON first (the
    SPA's requests), get ``{"error": <description>}`` with the error's status
    and headers; page routes keep Flask's HTML page. A 500 says only that the
    server failed, never what the exception was.
    """
    if not (
        _is_api_path(request.path)
        or request.accept_mimetypes.best == "application/json"
    ):
        return error
    response = error.get_response()
    response.data = json.dumps({"error": error.description})
    response.content_type = "application/json"
    return response


def _register_spa(app: Flask, spa_dir: str) -> None:
    """Serve the built Vue SPA at the application root.

    In non-Docker dev the directory may not exist yet, in which case
    requests return 404.
    """

    @app.route("/")
    @app.route("/<path:subpath>")
    def serve_spa(subpath: str = ""):
        if not os.path.isdir(spa_dir):
            abort(404)
        # safe_join refuses a path that leaves the SPA folder before anything
        # touches the file system, so the answer never shows whether a file
        # outside it exists.
        asset = safe_join(spa_dir, subpath) if subpath else None
        if asset is not None and os.path.isfile(asset):
            return send_from_directory(spa_dir, subpath)
        # Any other path is a client route the SPA's router renders, except an
        # API path or a bundle file: those would otherwise get HTML with a 200,
        # which an API call cannot parse and a browser cannot run as a script.
        if _is_api_path(f"/{subpath}") or subpath.startswith("assets/"):
            abort(404)
        return send_from_directory(spa_dir, "index.html")


def create_app(
    settings: Optional[AppSettings] = None,
    *,
    context: Optional[Mapping[str, Any]] = None,
    spa_dir: str = SPA_DIR,
) -> Flask:
    """Build the Flask app.

    Args:
        settings: Store location and working directories; read from the
            environment when omitted.
        context: ``APP_CONTEXT`` entries that replace the default wiring
            (tests inject their own services and helpers here).
        spa_dir: Directory holding the built Vue SPA.

    Returns:
        The configured Flask application.
    """
    settings = settings or AppSettings.from_env()

    app = Flask(__name__)
    app.config["DEBUG"] = False
    app.secret_key = "secret_key"
    app.config["UPLOAD_FOLDER"] = settings.upload_folder
    os.makedirs(settings.upload_folder, exist_ok=True)
    app.before_request(_refuse_requests_from_other_sites)
    app.before_request(_catch_up_with_the_open_project)
    app.register_error_handler(HTTPException, _answer_http_error)
    FlyoverCompress(app)

    for blueprint in (
        ingest_bp,
        describe_bp,
        annotate_bp,
        share_bp,
        suggestions_bp,
        project_bp,
        store_bp,
    ):
        app.register_blueprint(blueprint)
    _register_spa(app, spa_dir)

    app.config["rdf_store_url"] = settings.rdf_store_url
    app.config["repo"] = settings.repo
    app.config["APP_CONTEXT"] = build_app_context(settings, context)
    # Reopen the project the previous run left open.
    app.config["APP_CONTEXT"]["project_service"].sync()
    return app
