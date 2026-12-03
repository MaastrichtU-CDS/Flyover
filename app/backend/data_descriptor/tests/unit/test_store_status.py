"""
Unit tests of where a store stands (``services.store_status``): Flyover
starts and stops no store, and only says whether the one it works on answers.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from services.rdf_store_service import STORE_NOT_REACHED  # noqa: E402
from services.store_selection import StoreAddress  # noqa: E402
from services.store_status import (  # noqa: E402
    NO_DATABASE,
    REACHABLE,
    START_THE_STORE,
    UNREACHABLE,
    WAITING,
    store_status,
)

LOCAL = StoreAddress("http://rdf-store:7200", "userRepo")
LOCAL_OTHER_REPOSITORY = StoreAddress("http://rdf-store:7200/", "aya", source="project")
REMOTE = StoreAddress(
    "https://graphdb.example.org", "aya", source="project", external=True
)


def answers(reachable, reason=""):
    """A check of the store, and how often it was asked."""
    asked = []

    def check():
        asked.append(True)
        return reachable, reason

    return check, asked


def test_the_states_are_the_words_the_status_bar_knows():
    assert (WAITING, REACHABLE, UNREACHABLE, NO_DATABASE) == (
        "waiting",
        "reachable",
        "unreachable",
        "none",
    )


@pytest.mark.parametrize("store", [LOCAL, REMOTE])
def test_until_someone_chooses_flyover_waits_and_asks_no_store(store):
    check, asked = answers(True)

    assert store_status(store, False, check) == (WAITING, "")
    assert asked == []


@pytest.mark.parametrize("store", [LOCAL, LOCAL_OTHER_REPOSITORY, REMOTE])
def test_a_store_that_answers_is_reachable_wherever_it_runs(store):
    check, asked = answers(True)

    assert store_status(store, True, check) == (REACHABLE, "")
    assert asked == [True]


@pytest.mark.parametrize("store", [LOCAL, LOCAL_OTHER_REPOSITORY])
def test_a_silent_store_on_the_configured_server_says_how_to_start_it(store):
    check, _ = answers(False, STORE_NOT_REACHED)

    state, reason = store_status(store, True, check)

    assert state == UNREACHABLE
    assert reason == f"{STORE_NOT_REACHED} {START_THE_STORE}"
    # The words a user needs: Flyover will not start it, and what will.
    assert "Flyover starts no store itself" in reason
    assert "./flyover.sh start" in reason


def test_a_silent_store_on_another_server_is_not_this_installations_to_start():
    check, _ = answers(False, STORE_NOT_REACHED)

    assert store_status(REMOTE, True, check) == (UNREACHABLE, STORE_NOT_REACHED)


@pytest.mark.parametrize(
    "reason",
    [
        "The store has no repository named 'aya'.",
        "The store did not answer within 3 seconds.",
        "The store refused Flyover's request (HTTP 401); check the credentials "
        "the endpoint carries.",
        "Something answered at that address, but not an RDF store.",
        "Flyover could not check the store.",
    ],
)
def test_a_store_that_runs_but_cannot_be_used_keeps_its_own_reason(reason):
    # Something answered, or took too long to: starting it would not help.
    check, _ = answers(False, reason)

    assert store_status(LOCAL, True, check) == (UNREACHABLE, reason)
