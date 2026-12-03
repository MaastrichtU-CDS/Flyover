"""
Annotate controller for annotation endpoints.

This module handles HTTP requests related to semantic annotation,
including annotation execution and verification.
"""

import json
import logging
import os
import tempfile
from typing import Optional

from flask import Blueprint, jsonify, redirect, request
from werkzeug.utils import secure_filename

from services import AnnotateService
from validation import MappingValidator
from loaders import JSONLDMapping
from utils.rdf_store_url import build_repository_endpoint

logger = logging.getLogger(__name__)

annotate_bp = Blueprint("annotate", __name__)


def get_app_context() -> dict:
    """Get application context (session_cache, rdf_store_service, etc.)."""
    from flask import current_app

    return current_app.config.get("APP_CONTEXT", {})


def _extract_filtered_semantic_map(request_data: dict) -> Optional[dict]:
    """
    Extract filtered semantic map from request data.

    The frontend may send the filtered semantic map either:
    - Wrapped in a "semantic_map" key, or
    - As the raw request body itself

    Returns None if no valid filtered map is provided.
    """
    if not request_data:
        return None

    filtered_semantic_map = (
        request_data.get("semantic_map") if isinstance(request_data, dict) else None
    )

    # If not wrapped in a "semantic_map" key, the body itself may be the map
    if filtered_semantic_map is None and request_data:
        filtered_semantic_map = request_data

    # Treat an empty dict as "no filter provided"
    if not filtered_semantic_map:
        return None

    return filtered_semantic_map


def _filtered_run_mapping(filtered_semantic_map) -> Optional[JSONLDMapping]:
    """The filtered map for one annotation run, or None if it fails validation."""
    if not isinstance(filtered_semantic_map, dict):
        return None
    validation_result = MappingValidator().validate(filtered_semantic_map)
    if not validation_result.is_valid:
        return None
    return JSONLDMapping.from_dict(filtered_semantic_map)


class _SessionWithRunMapping:
    """The shared session cache as one filtered annotation run reads it.

    ``jsonld_mapping`` is the run's own filtered map; every other attribute is
    the session's. Overlapping runs each read their own map, and the session's
    map, which the Share page exports, is never swapped out, not even while a
    run is in flight. The view is read-only: the annotation helpers only read
    the session, and the route writes its results to the session itself.
    """

    def __init__(self, session_cache, jsonld_mapping: JSONLDMapping) -> None:
        object.__setattr__(self, "_session_cache", session_cache)
        object.__setattr__(self, "jsonld_mapping", jsonld_mapping)

    def __getattr__(self, name: str):
        return getattr(self._session_cache, name)

    def __setattr__(self, name: str, value) -> None:
        raise AttributeError(
            f"an annotation run's view of the session is read-only: set {name!r} "
            "on the session itself"
        )


def safe_remove_file(filepath: str) -> None:
    try:
        if filepath and os.path.exists(filepath):
            os.remove(filepath)
    except OSError as e:
        logger.warning(f"Failed to remove file {filepath}: {e}")


def _tables_the_map_does_not_name(databases, map_table_names, name_matcher) -> list:
    """The store's tables that no table of the map names, which annotation
    skips. A map that names no table at all applies to every table."""
    if not map_table_names:
        return []
    return [
        database
        for database in databases
        if not any(name_matcher(name, database) for name in map_table_names)
    ]


def _jsonld_table_names(json_data) -> list:
    """The tables a map defines: each table's sourceFile (else its key), or a
    legacy map's database_name.

    An uploaded file is untrusted, so each section's shape is checked before
    it is walked: a document, databases or tables section that is not an
    object defines no tables.
    """
    if not isinstance(json_data, dict):
        return []
    databases = json_data.get("databases")
    if databases:
        if not isinstance(databases, dict):
            return []
        names = []
        for db_data in databases.values():
            tables = db_data.get("tables") if isinstance(db_data, dict) else None
            if not isinstance(tables, dict):
                continue
            for table_key, table_data in tables.items():
                names.append(
                    table_data.get("sourceFile", table_key)
                    if isinstance(table_data, dict)
                    else table_key
                )
        return names
    if json_data.get("database_name"):
        return [json_data["database_name"]]
    return []


@annotate_bp.route("/annotation_landing")
def annotation_landing():
    return redirect("/annotate")


@annotate_bp.route("/upload-annotation-json", methods=["POST"])
def upload_annotation_json():
    """Handle JSON-LD file upload for annotation."""
    ctx = get_app_context()
    session_cache = ctx.get("session_cache")
    rdf_store_service = ctx.get("rdf_store_service")
    name_matcher = ctx.get("name_matcher")
    upload_folder = ctx.get("upload_folder")

    try:
        if "annotationJsonFile" not in request.files:
            return jsonify({"error": "No file uploaded"}), 400

        file = request.files["annotationJsonFile"]
        if file.filename == "":
            return jsonify({"error": "No file selected"}), 400

        if not file.filename.lower().endswith(".jsonld"):
            return jsonify({"error": "File must be a .jsonld file"}), 400

        filename = secure_filename(file.filename)
        filepath = os.path.join(upload_folder, filename)
        # The file is kept only when the upload succeeds: every refusal and
        # every failure, a failed save included, removes it again.
        kept = False
        try:
            file.save(filepath)
            with open(filepath, "r", encoding="utf-8") as f:
                json_data = json.load(f)

            databases = rdf_store_service.get_databases() if rdf_store_service else []
            session_cache.databases = databases

            if not databases:
                return (
                    jsonify(
                        {
                            "error": "No data found. Please complete Ingest step first.",
                            "rdf_store_databases": [],
                            "jsonld_databases": [],
                        }
                    ),
                    400,
                )

            jsonld_tables = _jsonld_table_names(json_data)

            if not jsonld_tables:
                return (
                    jsonify(
                        {
                            "error": "No table definitions found in semantic map.",
                            "rdf_store_databases": databases,
                            "jsonld_databases": [],
                        }
                    ),
                    400,
                )

            matching = []
            non_matching = []

            for jsonld_table in jsonld_tables:
                matched = None
                for db in databases:
                    if name_matcher(jsonld_table, db):
                        matched = db
                        break
                if matched:
                    matching.append({"jsonld": jsonld_table, "rdf_store": matched})
                else:
                    non_matching.append(jsonld_table)

            if not matching:
                return (
                    jsonify(
                        {
                            "error": "No data sources match RDF store data.",
                            "rdf_store_databases": databases,
                            "jsonld_databases": jsonld_tables,
                            "matching_databases": [],
                            "non_matching_jsonld": non_matching,
                        }
                    ),
                    400,
                )

            # Clean the mapping of orphan columns right at the start.
            # This ensures faulty mappings don't persist anywhere.
            removed_columns = []
            try:
                columns_by_database = (
                    rdf_store_service.get_column_info_by_database() or {}
                )
                if columns_by_database:
                    from .ingest_controller import (
                        _collect_orphan_column_issues,
                        _remove_orphan_columns_from_mapping,
                    )

                    orphan_warnings, _, orphan_columns = _collect_orphan_column_issues(
                        json_data, columns_by_database, databases
                    )

                    if orphan_columns:
                        json_data = _remove_orphan_columns_from_mapping(
                            json_data, orphan_columns
                        )
                        # Record which local column mappings were removed so the
                        # user can be warned about them in the UI.
                        for warning in orphan_warnings:
                            removed_columns.extend(warning["values"])
            except Exception as e:
                logger.warning(f"Orphan column check skipped: {e}")

            session_cache.global_semantic_map = json_data
            session_cache.annotation_json_path = filepath

            validator = MappingValidator()
            result = validator.validate(json_data)
            if result.is_valid:
                session_cache.jsonld_mapping = JSONLDMapping.from_dict(json_data)

            response = jsonify(
                {
                    "success": True,
                    "message": "JSON-LD file validated successfully",
                    "filename": filename,
                    "rdf_store_databases": databases,
                    "jsonld_databases": jsonld_tables,
                    "matching_databases": matching,
                    "non_matching_jsonld": non_matching,
                    "removed_columns": removed_columns,
                    "cleaned_mapping": json_data,
                    "map_warnings": validator.format_warnings_for_ui(result),
                }
            )
            kept = True
            return response

        except (json.JSONDecodeError, UnicodeDecodeError):
            # JSON is UTF-8 text, so a file that does not decode is not JSON.
            return jsonify({"error": "Invalid JSON file format"}), 400

        finally:
            if not kept:
                safe_remove_file(filepath)

    except Exception as e:
        return jsonify({"error": f"Upload failed: {e}"}), 500


@annotate_bp.route("/annotation-review")
def annotation_review():
    return redirect("/annotate/review")


@annotate_bp.route("/start-annotation", methods=["POST"])
def start_annotation():
    """Start the annotation process."""
    ctx = get_app_context()
    session_cache = ctx.get("session_cache")
    rdf_store_service = ctx.get("rdf_store_service")
    get_semantic_map = ctx.get("get_semantic_map")
    formulate_local_map = ctx.get("formulate_local_map")
    name_matcher = ctx.get("name_matcher")
    get_table_names = ctx.get("get_table_names")
    has_semantic_map = ctx.get("has_semantic_map")

    request_data = request.get_json(silent=True) or {}
    filtered_semantic_map = _extract_filtered_semantic_map(request_data)

    # A posted map narrows this run only: the run reads it through its own
    # view of the session, and the session's map is never touched.
    run_session = session_cache
    if filtered_semantic_map:
        run_mapping = _filtered_run_mapping(filtered_semantic_map)
        if run_mapping is None:
            return jsonify(
                {"success": False, "error": "Filtered semantic map validation failed"}
            )
        run_session = _SessionWithRunMapping(session_cache, run_mapping)

    try:
        if not has_semantic_map(run_session):
            return jsonify({"success": False, "error": "No semantic map available"})

        databases = rdf_store_service.get_databases() if rdf_store_service else []
        session_cache.databases = databases

        if not databases:
            return jsonify({"success": False, "error": "No databases available"})

        # The annotations go to the store the reads above came from.
        endpoint = build_repository_endpoint(
            rdf_store_service.rdf_store_url, rdf_store_service.repo, "/statements"
        )
        map_table_names = get_table_names(run_session)
        skipped_tables = _tables_the_map_does_not_name(
            databases, map_table_names, name_matcher
        )
        if skipped_tables:
            logger.info(
                "Not annotated, as no table of the map names them: %s",
                ", ".join(skipped_tables),
            )

        annotation_data = AnnotateService.prepare_annotation_data(
            databases,
            run_session,
            map_table_names,
            name_matcher,
            get_semantic_map,
            formulate_local_map,
        )

        if not annotation_data:
            return jsonify(
                {
                    "success": False,
                    "error": "No variables with local definitions found",
                    "skipped_tables": skipped_tables,
                }
            )

        session_cache.annotation_status = {}
        total_annotated = 0

        # How far the run is, for the review page's progress bar
        # (/api/v1/annotation-progress).
        progress = {
            "running": True,
            "variables_done": 0,
            "variables_total": sum(
                len(data["variables"]) for data in annotation_data.values()
            ),
            "tables_done": 0,
            "tables_total": len(annotation_data),
            "table": None,
            "materialising": False,
        }
        session_cache.annotation_progress = progress

        def _on_progress(event):
            if event == "variable":
                progress["variables_done"] += 1
            elif event == "materialising":
                progress["materialising"] = True

        def _annotate_database(database, data):
            """Run annotation for a single database and return (database, results, error)."""
            logger.info(f"Processing annotation for database: {database}")
            # Give each database its own temp directory so that concurrent
            # annotation runs never race on directory creation or overwrite
            # each other's generated query files (add_annotation writes into
            # <temp_dir>/generated_queries using non-atomic os.mkdir calls).
            temp_dir = os.path.join(
                tempfile.gettempdir(),
                "annotation_temp",
                secure_filename(database) or "db",
            )
            annotation_results, error = AnnotateService.execute_annotation(
                endpoint,
                database,
                data["prefixes"],
                data["variables"],
                temp_dir=temp_dir,
                on_progress=_on_progress,
            )
            return database, data, annotation_results, error

        # One table at a time. Each table already runs up to 32 variables at
        # once against the store (annotation_helper's pool), so running tables
        # side by side multiplies the open connections: NKI's 12 tables ran
        # out of open files in the container ("Too many open files" at
        # Docker's default limit of 1,024) and most variables failed. The
        # store applies the writes one after another anyway, so tables side by
        # side were also slower (403 s against 38 s for NKI's map at 50 rows).
        variables_done = 0
        for database, data in annotation_data.items():
            progress["table"] = database
            database, data, annotation_results, error = _annotate_database(
                database, data
            )
            # All its variables are done now, also when the table failed as a
            # whole and so reported none of them one by one.
            variables_done += len(data["variables"])
            progress.update(
                variables_done=variables_done,
                tables_done=progress["tables_done"] + 1,
                materialising=False,
            )

            for var_name in data["variables"]:
                status_key = f"{database}.{var_name}"
                if annotation_results is None:
                    session_cache.annotation_status[status_key] = {
                        "success": False,
                        "error": error,
                        "database": database,
                    }
                    continue

                result = annotation_results.get(var_name, {})
                is_success = result.get("success", False)

                session_cache.annotation_status[status_key] = {
                    "success": is_success,
                    "message": (
                        "Annotation completed successfully"
                        if is_success
                        else "Annotation failed"
                    ),
                    "database": database,
                    "details": result,
                }

                if not is_success and error:
                    session_cache.annotation_status[status_key]["error"] = error

                total_annotated += int(is_success)

        if total_annotated == 0:
            return jsonify(
                {
                    "success": False,
                    "error": "No variables were successfully annotated",
                    "skipped_tables": skipped_tables,
                }
            )

        return jsonify(
            {
                "success": True,
                "message": f"Annotated {total_annotated} variables across {len(annotation_data)} databases",
                "skipped_tables": skipped_tables,
            }
        )

    except Exception as e:
        logger.error(f"Annotation error: {e}")
        return jsonify({"success": False, "error": str(e)})

    finally:
        if session_cache.annotation_progress:
            session_cache.annotation_progress["running"] = False


@annotate_bp.route("/api/v1/annotation-progress", methods=["GET"])
def api_annotation_progress():
    """How far the latest annotation run is, for the review page."""
    session_cache = get_app_context().get("session_cache")
    return jsonify(session_cache.annotation_progress or {"running": False})


@annotate_bp.route("/annotation-verify")
def annotation_verify():
    return redirect("/annotate/verify")


@annotate_bp.route("/api/v1/annotation-verify-state", methods=["GET"])
def api_annotation_verify_state():
    """Return the data the SPA's AnnotationVerifyView needs."""
    ctx = get_app_context()
    session_cache = ctx.get("session_cache")
    rdf_store_service = ctx.get("rdf_store_service")
    get_semantic_map = ctx.get("get_semantic_map")
    formulate_local_map = ctx.get("formulate_local_map")
    name_matcher = ctx.get("name_matcher")
    get_table_names = ctx.get("get_table_names")
    has_semantic_map = ctx.get("has_semantic_map")

    if not has_semantic_map(session_cache):
        return jsonify({"error": "No semantic map available"}), 400

    databases = rdf_store_service.get_databases() if rdf_store_service else []
    session_cache.databases = databases

    if not databases:
        return jsonify({"error": "No databases available"}), 400

    map_table_names = get_table_names(session_cache)

    annotated, unannotated, variable_data = AnnotateService.get_verification_data(
        databases,
        session_cache,
        map_table_names,
        name_matcher,
        get_semantic_map,
        formulate_local_map,
    )

    annotation_status = session_cache.annotation_status or {}
    success_message = None
    if annotation_status and all(s.get("success") for s in annotation_status.values()):
        success_message = (
            "Data processing complete. Semantic interoperability achieved."
        )

    return jsonify(
        {
            "annotated_variables": annotated,
            "unannotated_variables": unannotated,
            "variable_data": variable_data,
            "annotation_status": annotation_status,
            "success_message": success_message,
        }
    )


@annotate_bp.route("/verify-annotation-ask", methods=["POST"])
def verify_annotation_ask():
    """Verify annotation using ASK query."""
    ctx = get_app_context()
    session_cache = ctx.get("session_cache")
    rdf_store_service = ctx.get("rdf_store_service")
    get_semantic_map = ctx.get("get_semantic_map")
    formulate_local_map = ctx.get("formulate_local_map")

    try:
        data = request.get_json()
        variable_name = data.get("variable")

        if not variable_name:
            return jsonify({"success": False, "error": "No variable specified"})

        success, is_valid, query, error = AnnotateService.verify_single_annotation(
            variable_name,
            session_cache,
            rdf_store_service,
            get_semantic_map,
            formulate_local_map,
        )

        if not success:
            return jsonify({"success": False, "error": error})

        return jsonify(
            {
                "success": True,
                "valid": is_valid,
                "query": query,
            }
        )

    except Exception as e:
        logger.error(f"Verification error: {e}")
        return jsonify({"success": False, "error": str(e)})
