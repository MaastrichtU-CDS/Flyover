"""
Unit tests of where Flyover may read a project's map from
(``services.map_sources``): the allowlist of hosts, and the addresses on
this machine or a private network that it does not read.
"""

import socket
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from services import map_sources  # noqa: E402
from services.map_sources import (  # noqa: E402
    COMMON_MAP_HOSTS,
    MapSourceRefused,
    MapSources,
    address_kind,
)

PUBLIC = "93.184.216.34"


def sources(hosts=COMMON_MAP_HOSTS, addresses=None, allow_private=False, proxy=False):
    """Map sources whose name service is ``addresses`` (host: an address, a
    list of them, or an OSError to raise); any other name is public."""
    addresses = addresses or {}
    looked_up = []

    def addresses_of(host, port):
        looked_up.append((host, port))
        found = addresses.get(host, PUBLIC)
        if isinstance(found, Exception):
            raise found
        return found if isinstance(found, list) else [found]

    checked = MapSources(
        hosts=tuple(hosts),
        allow_private=allow_private,
        addresses_of=addresses_of,
        through_proxy=lambda url: proxy,
    )
    return checked, looked_up


def refusal(checked, url):
    with pytest.raises(MapSourceRefused) as raised:
        checked.check(url)
    return raised.value


class TestTheSitesEveryInstallationStartsWith:
    def test_are_the_common_ones_in_alphabetical_order(self):
        assert COMMON_MAP_HOSTS == (
            "bitbucket.org",
            "codeberg.org",
            "git.sr.ht",
            "github.com",
            "gitlab.com",
            "raw.githubusercontent.com",
            "zenodo.org",
        )
        assert MapSources().hosts == COMMON_MAP_HOSTS
        assert MapSources().allow_private is False

    @pytest.mark.parametrize(
        "url",
        [
            "https://bitbucket.org/w/r/raw/main/map.jsonld",
            "https://codeberg.org/o/r/raw/branch/main/map.jsonld",
            "https://git.sr.ht/~u/r/blob/main/map.jsonld",
            "https://github.com/o/r/blob/main/map.jsonld",
            "https://gitlab.com/g/p/-/raw/main/map.jsonld",
            "https://raw.githubusercontent.com/o/r/main/map.jsonld",
            "https://zenodo.org/api/records/1486992",
            "https://www.zenodo.org/records/1486992/files/map.jsonld",
            "http://GitHub.com/o/r/raw/main/map.jsonld",
        ],
    )
    def test_may_be_read(self, url):
        checked, _ = sources()

        checked.check(url)


class TestAHostThatIsNotAllowed:
    def test_is_refused_with_the_sites_that_are_and_how_to_add_it(self):
        checked, looked_up = sources()

        refused = refusal(checked, "https://maps.example.org/aya.jsonld")

        assert refused.reason == "not-allowed"
        assert refused.host == "maps.example.org"
        assert refused.message == (
            "Flyover reads maps from web addresses only on the sites this "
            "installation allows (bitbucket.org, codeberg.org, git.sr.ht, "
            "github.com, gitlab.com, raw.githubusercontent.com and zenodo.org), "
            "and maps.example.org is not one of them. Download the map and open "
            "the file instead, or ask whoever installed Flyover to add "
            "maps.example.org to FLYOVER_ALLOWED_MAP_HOSTS."
        )
        # Its name is not even looked up.
        assert looked_up == []

    @pytest.mark.parametrize(
        "url",
        [
            "https://github.com.evil.test/o/r/map.jsonld",
            "https://evilgithub.com/map.jsonld",
            "https://user@evil.test:443@github.com.evil.test/",
            "https://gist.github.com/o/abc/raw/map.jsonld",
            "http://rdf-store:7200/rest/repositories",
            "http://store-launcher:7290/modules/rdf-store",
            "http://169.254.169.254/latest/meta-data/",
            "http://127.0.0.1:5000/api/v1/project",
            "http://[::1]/",
        ],
    )
    def test_whatever_it_looks_like(self, url):
        checked, _ = sources()

        assert refusal(checked, url).reason == "not-allowed"

    def test_credentials_in_the_address_do_not_pass_for_its_host(self):
        checked, _ = sources()

        refused = refusal(checked, "https://github.com:secret@evil.test/map.jsonld")

        assert refused.host == "evil.test"

    def test_an_installation_that_allows_none_says_so(self):
        checked, _ = sources(hosts=())

        refused = refusal(checked, "https://github.com/o/r/blob/main/map.jsonld")

        assert refused.message == (
            "This installation reads no maps from web addresses. Download the "
            "map and open the file instead."
        )

    def test_an_installation_may_allow_its_own_sites(self):
        checked, _ = sources(hosts=("git.hospital.example", "*.uni.example"))

        checked.check("https://git.hospital.example/g/p/-/raw/main/map.jsonld")
        checked.check("https://code.uni.example/o/r/raw/branch/main/map.jsonld")
        assert refusal(checked, "https://github.com/o/r").reason == "not-allowed"

    def test_or_any_site(self):
        checked, _ = sources(hosts=("*",))

        checked.check("https://maps.example.org/aya.jsonld")


class TestWhatIsNotAWebAddress:
    @pytest.mark.parametrize(
        "url",
        [
            "file:///etc/passwd",
            "ftp://github.com/map.jsonld",
            "github.com/o/r",
            "",
            None,
        ],
    )
    def test_is_refused(self, url):
        checked, _ = sources(hosts=("*",))

        refused = refusal(checked, url)

        assert refused.reason == "not-a-web-address"
        assert "http:// or https://" in refused.message

    def test_nor_is_one_whose_port_is_no_number(self):
        checked, _ = sources(hosts=("*",))

        assert (
            refusal(checked, "https://github.com:port/").reason == "not-a-web-address"
        )


class TestAHostOnAPrivateNetwork:
    @pytest.mark.parametrize(
        "address",
        ["10.1.2.3", "172.16.0.9", "192.168.1.20", "100.64.0.1", "fd00::7"],
    )
    def test_is_refused_unless_the_installation_allows_it(self, address):
        strict, _ = sources(
            hosts=("git.hospital.example",),
            addresses={"git.hospital.example": address},
        )
        lenient, _ = sources(
            hosts=("git.hospital.example",),
            addresses={"git.hospital.example": address},
            allow_private=True,
        )
        url = "https://git.hospital.example/g/p/-/raw/main/map.jsonld"

        refused = refusal(strict, url)

        assert refused.reason == "private"
        assert refused.message == (
            "git.hospital.example is on a private network, which Flyover does "
            "not read maps from. Download the map and open the file instead, or "
            "ask whoever installed Flyover to set FLYOVER_ALLOW_PRIVATE_MAP_HOSTS "
            "to true."
        )
        lenient.check(url)

    def test_is_refused_when_any_of_its_addresses_is_private(self):
        checked, _ = sources(
            hosts=("*",), addresses={"two.example": [PUBLIC, "10.0.0.5"]}
        )

        assert refusal(checked, "https://two.example/map.jsonld").reason == "private"

    def test_is_looked_up_at_the_port_the_address_names(self):
        checked, looked_up = sources(hosts=("*",))

        checked.check("https://a.example/map.jsonld")
        checked.check("http://b.example/map.jsonld")
        checked.check("https://c.example:8443/map.jsonld")

        assert looked_up == [("a.example", 443), ("b.example", 80), ("c.example", 8443)]


class TestThisMachineAndSpecialPurposeAddresses:
    @pytest.mark.parametrize(
        "address",
        [
            "127.0.0.1",
            "127.8.8.8",
            "::1",
            "169.254.169.254",
            "fe80::1",
            "0.0.0.0",
            "::",
            "224.0.0.1",
            "240.0.0.1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "2002:7f00:1::",
        ],
    )
    def test_are_never_read_even_where_private_networks_are(self, address):
        checked, _ = sources(
            hosts=("*",), addresses={"inside.example": address}, allow_private=True
        )

        refused = refusal(checked, "https://inside.example/map.jsonld")

        assert refused.reason == "special"
        assert refused.message == (
            "inside.example is this machine or a special-purpose address, which "
            "Flyover never reads maps from. Download the map and open the file "
            "instead."
        )

    @pytest.mark.parametrize(
        "url, reason",
        [
            ("http://127.0.0.1:5000/api/v1/project", "special"),
            ("http://[::1]:5000/", "special"),
            ("http://169.254.169.254/latest/meta-data/", "special"),
            ("http://10.0.0.5/map.jsonld", "private"),
            ("http://[fd00::7]/map.jsonld", "private"),
            ("http://[::ffff:10.0.0.5]/map.jsonld", "private"),
        ],
    )
    def test_an_address_written_as_numbers_is_checked_without_a_look_up(
        self, url, reason
    ):
        # Not even a proxy on the way makes such an address worth asking.
        checked, looked_up = sources(hosts=("*",), proxy=True)

        assert refusal(checked, url).reason == reason
        assert looked_up == []

    def test_a_public_address_written_as_numbers_may_be_read(self):
        checked, looked_up = sources(hosts=("*",))

        checked.check(f"https://{PUBLIC}/map.jsonld")

        assert looked_up == []


class TestWhatThisProcessCannotTell:
    def test_a_name_without_an_address_is_left_to_the_request_to_report(self):
        checked, _ = sources(
            hosts=("*",), addresses={"gone.example": socket.gaierror("no such name")}
        )

        checked.check("https://gone.example/map.jsonld")

    def test_behind_a_proxy_the_name_is_the_proxys_to_look_up(self):
        checked, looked_up = sources(
            hosts=("*",), addresses={"inside.example": "10.0.0.5"}, proxy=True
        )

        checked.check("https://inside.example/map.jsonld")

        assert looked_up == []

    def test_but_the_allowlist_holds_behind_a_proxy_too(self):
        checked, _ = sources(proxy=True)

        assert (
            refusal(checked, "https://maps.example.org/a.jsonld").reason
            == "not-allowed"
        )


class TestTheKindOfAnAddress:
    @pytest.mark.parametrize(
        "address, kind",
        [
            ("93.184.216.34", "public"),
            ("2606:2800:220:1:248:1893:25c8:1946", "public"),
            ("::ffff:93.184.216.34", "public"),
            ("10.0.0.1", "private"),
            ("172.31.255.255", "private"),
            ("192.168.0.1", "private"),
            ("100.64.0.1", "private"),
            ("fc00::1", "private"),
            ("192.0.2.1", "private"),
            ("127.0.0.1", "special"),
            ("169.254.0.1", "special"),
            ("fe80::1%eth0", "special"),
            ("ff02::1", "special"),
            ("0.0.0.0", "special"),
        ],
    )
    def test_is_told_from_the_address(self, address, kind):
        assert address_kind(address) == kind


class TestTheRealNameServiceAndProxySettings:
    def test_a_hosts_addresses_come_from_the_name_service(self, monkeypatch):
        asked = []

        def getaddrinfo(host, port, **kwargs):
            asked.append((host, port, kwargs))
            return [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.0.0.5", port)),
                (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("fd00::7", port, 0, 0)),
            ]

        monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)

        assert map_sources._addresses_of("git.example", 443) == ["10.0.0.5", "fd00::7"]
        assert asked == [("git.example", 443, {"type": socket.SOCK_STREAM})]

    def test_the_environment_says_whether_a_proxy_is_on_the_way(self, monkeypatch):
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
            monkeypatch.delenv(name, raising=False)
            monkeypatch.delenv(name.lower(), raising=False)
        url = "https://git.example/map.jsonld"

        assert map_sources._goes_through_a_proxy(url) is False

        monkeypatch.setenv("HTTPS_PROXY", "http://proxy.hospital.example:3128")
        assert map_sources._goes_through_a_proxy(url) is True
        assert map_sources._goes_through_a_proxy("http://git.example/") is False

        monkeypatch.setenv("NO_PROXY", "git.example")
        assert map_sources._goes_through_a_proxy(url) is False
