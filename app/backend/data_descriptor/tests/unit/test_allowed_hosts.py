"""
Unit tests of the allowlists of hosts (``utils.allowed_hosts``): what a
setting's text means, and which hosts an allowlist lets Flyover reach.
"""

import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from utils.allowed_hosts import (  # noqa: E402
    host_is_allowed,
    listed,
    parse_allowed_hosts,
)

DEFAULT = ("codeberg.org", "zenodo.org")


class TestWhatASettingMeans:
    def test_a_setting_that_is_not_set_keeps_the_default(self):
        assert parse_allowed_hosts(None, DEFAULT) == DEFAULT
        assert parse_allowed_hosts(None) == ()

    @pytest.mark.parametrize("value", ["", "   ", ",", " , ,"])
    def test_a_setting_set_to_nothing_allows_nothing(self, value):
        assert parse_allowed_hosts(value, DEFAULT) == ()

    def test_a_setting_replaces_the_default(self):
        assert parse_allowed_hosts("git.example.org", DEFAULT) == ("git.example.org",)

    @pytest.mark.parametrize(
        "value",
        [
            "codeberg.org,zenodo.org",
            "codeberg.org, zenodo.org",
            "codeberg.org zenodo.org",
            " codeberg.org ,\n zenodo.org ,",
        ],
    )
    def test_commas_and_spaces_tell_the_hosts_apart(self, value):
        assert parse_allowed_hosts(value) == ("codeberg.org", "zenodo.org")

    def test_a_host_is_listed_once_in_the_order_given(self):
        assert parse_allowed_hosts("b.org, a.org, B.ORG, a.org") == ("b.org", "a.org")

    @pytest.mark.parametrize(
        "written, host",
        [
            ("GitLab.Example.ORG", "gitlab.example.org"),
            ("gitlab.example.org.", "gitlab.example.org"),
            ("gitlab.example.org:8443", "gitlab.example.org"),
            ("https://gitlab.example.org/group/project", "gitlab.example.org"),
            ("https://user:secret@gitlab.example.org:8443/", "gitlab.example.org"),
            ("gitlab.example.org/group", "gitlab.example.org"),
            ("192.168.1.20", "192.168.1.20"),
            ("192.168.1.20:7200", "192.168.1.20"),
            ("[2001:db8::7]", "2001:db8::7"),
            ("[2001:db8::7]:7200", "2001:db8::7"),
            ("2001:db8::7", "2001:db8::7"),
            ("*.example.org", "*.example.org"),
            ("*.Example.org:443", "*.example.org"),
            ("*", "*"),
            ("rdf-store", "rdf-store"),
        ],
    )
    def test_an_entry_names_a_host_whatever_else_it_carries(self, written, host):
        assert parse_allowed_hosts(written) == (host,)

    @pytest.mark.parametrize(
        "written",
        [
            "-example.org",
            "example..org",
            "*example.org",
            "*.*.example.org",
            "exa_mple.org",
            "https://",
            "a" * 64 + ".org",
            "[]",
            "**",
        ],
    )
    def test_what_is_not_a_host_is_left_out_with_a_warning(self, written, caplog):
        with caplog.at_level(logging.WARNING, logger="utils.allowed_hosts"):
            assert parse_allowed_hosts(f"good.org, {written}") == ("good.org",)

        assert "is not a host" in caplog.text

    @pytest.mark.parametrize("broken", ["*.", "*:443", "*/path", "*x", "x*", "*.*"])
    def test_a_typing_error_around_a_star_never_allows_any_host(self, broken):
        assert parse_allowed_hosts(broken) == ()


class TestWhichHostsAnAllowlistLetsThrough:
    def test_an_empty_allowlist_allows_nothing(self):
        assert host_is_allowed("example.org", ()) is False

    def test_a_host_and_its_www_are_allowed(self):
        assert host_is_allowed("example.org", ("example.org",))
        assert host_is_allowed("www.example.org", ("example.org",))
        assert host_is_allowed("EXAMPLE.org.", ("example.org",))

    @pytest.mark.parametrize(
        "host",
        [
            "git.example.org",
            "example.org.evil.test",
            "evilexample.org",
            "example.com",
            "www.www.example.org",
            "",
            None,
        ],
    )
    def test_no_other_host_is(self, host):
        assert host_is_allowed(host, ("example.org",)) is False

    def test_a_wildcard_allows_every_host_under_it_but_not_itself(self):
        allowed = ("*.example.org",)
        assert host_is_allowed("git.example.org", allowed)
        assert host_is_allowed("a.b.example.org", allowed)
        assert host_is_allowed("example.org", allowed) is False
        assert host_is_allowed("evilexample.org", allowed) is False
        assert host_is_allowed("example.org.evil.test", allowed) is False

    def test_a_star_allows_any_host(self):
        assert host_is_allowed("anything.test", ("*",))
        assert host_is_allowed("10.0.0.5", ("zenodo.org", "*"))
        assert host_is_allowed("", ("*",)) is False

    def test_an_address_is_allowed_as_written(self):
        assert host_is_allowed("192.168.1.20", ("192.168.1.20",))
        assert host_is_allowed("192.168.1.21", ("192.168.1.20",)) is False
        assert host_is_allowed("2001:db8::7", ("2001:db8::7",))


class TestHowAnAllowlistIsNamed:
    @pytest.mark.parametrize(
        "hosts, text",
        [
            ((), ""),
            (("a.org",), "a.org"),
            (("a.org", "b.org"), "a.org and b.org"),
            (("a.org", "b.org", "c.org"), "a.org, b.org and c.org"),
        ],
    )
    def test_as_a_sentence_lists_it(self, hosts, text):
        assert listed(hosts) == text

    def test_a_long_one_is_cut_short(self):
        hosts = tuple(f"h{n}.org" for n in range(15))

        assert listed(hosts, limit=3) == "h0.org, h1.org, h2.org and 12 more"
