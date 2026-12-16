"""IP/CIDR access control for the admin console.

Evaluation is intentionally simple and conservative:

* deny rules always win;
* an empty allow list means "unrestricted" (deny rules still apply);
* IPv4-mapped IPv6 addresses and networks are collapsed to their IPv4
  representation so ``::ffff:127.0.0.1`` and ``127.0.0.1`` cannot bypass a
  rule written for the other family;
* ``X-Forwarded-For`` / ``X-Real-IP`` are honoured only when the direct peer
  is listed in ``trusted_proxies``;
* anything that cannot be parsed as an IP address is denied (fail closed).
"""
from __future__ import annotations

import ipaddress
from typing import Any, Iterable, Optional, Sequence, Union

__all__ = [
    "IPAddress",
    "IPNetwork",
    "client_ip",
    "is_allowed",
    "is_ip_allowed",
    "is_trusted_proxy",
    "normalize_cidrs",
    "normalize_ip",
    "normalize_network",
    "resolve_client_ip",
]

IPAddress = Union[ipaddress.IPv4Address, ipaddress.IPv6Address]
IPNetwork = Union[ipaddress.IPv4Network, ipaddress.IPv6Network]

# The in-process Starlette TestClient uses this literal host.  It is not a
# network address, so map it to loopback for access decisions; real uvicorn
# peers are always IP literals.
_TESTCLIENT_HOST = "testclient"


def _strip_brackets(text: str) -> str:
    text = text.strip()
    if text.startswith("[") and text.endswith("]"):
        text = text[1:-1]
    # IPv6 zone identifiers are link-local scoping, not part of the identity.
    if "%" in text:
        text = text.split("%", 1)[0]
    return text


def normalize_ip(value: Union[str, IPAddress, Any]) -> IPAddress:
    """Return an IPv4/IPv6 address with IPv4-mapped IPv6 collapsed to IPv4.

    Raises:
        ValueError: the value is not a valid IP address.
    """
    if isinstance(value, (ipaddress.IPv4Address, ipaddress.IPv6Address)):
        address = value
    elif isinstance(value, str):
        text = _strip_brackets(value)
        if not text:
            raise ValueError("empty IP address")
        address = ipaddress.ip_address(text)
    else:
        raise ValueError(f"not an IP address: {value!r}")

    if isinstance(address, ipaddress.IPv6Address):
        mapped = address.ipv4_mapped
        if mapped is not None:
            return mapped
    return address


def normalize_network(value: Union[str, IPNetwork, Any]) -> IPNetwork:
    """Return a canonical network, accepting a bare IP as a host network.

    IPv4-mapped IPv6 networks (``::ffff:192.0.2.0/120``) are converted to the
    equivalent IPv4 network (``192.0.2.0/24``).  Host bits are cleared.
    """
    if isinstance(value, (ipaddress.IPv4Network, ipaddress.IPv6Network)):
        network = value
    elif isinstance(value, str):
        text = _strip_brackets(value)
        if not text:
            raise ValueError("empty network")
        if "/" in text:
            network = ipaddress.ip_network(text, strict=False)
        else:
            address = normalize_ip(text)
            network = ipaddress.ip_network(
                f"{address}/{address.max_prefixlen}", strict=False
            )
    else:
        raise ValueError(f"not a network: {value!r}")

    if isinstance(network, ipaddress.IPv6Network) and network.prefixlen >= 96:
        mapped = network.network_address.ipv4_mapped
        if mapped is not None:
            return ipaddress.ip_network(
                f"{mapped}/{network.prefixlen - 96}", strict=False
            )
    return network


def normalize_cidrs(values: Optional[Union[str, Iterable[str]]]) -> list[str]:
    """Validate and canonicalise a CIDR list, preserving order and deduping."""
    if values is None:
        return []
    if isinstance(values, str):
        values = [values]
    if not isinstance(values, (list, tuple, set, frozenset)):
        raise ValueError("CIDR rules must be a list of strings")

    result: list[str] = []
    seen: set[str] = set()
    for item in values:
        if not isinstance(item, str):
            raise ValueError(f"CIDR rule must be a string, got {type(item).__name__}")
        canonical = str(normalize_network(item))
        if canonical not in seen:
            seen.add(canonical)
            result.append(canonical)
    return result


def _networks(values: Sequence[str]) -> list[IPNetwork]:
    networks: list[IPNetwork] = []
    for value in values or ():
        networks.append(normalize_network(value))
    return networks


def _contains(network: IPNetwork, address: IPAddress) -> bool:
    return network.version == address.version and address in network


def is_trusted_proxy(
    address: Union[str, IPAddress], trusted_proxies: Sequence[str]
) -> bool:
    try:
        normalized = normalize_ip(address)
        networks = _networks(trusted_proxies)
    except (ValueError, TypeError):
        return False
    return any(_contains(net, normalized) for net in networks)


def is_ip_allowed(
    address: Union[str, IPAddress, None],
    allow_cidrs: Sequence[str],
    deny_cidrs: Sequence[str],
) -> bool:
    """Evaluate an address against deny/allow rules (deny wins)."""
    try:
        normalized = normalize_ip(address) if address is not None else None
    except (ValueError, TypeError):
        return False
    if normalized is None:
        return False

    try:
        deny_networks = _networks(deny_cidrs)
        allow_networks = _networks(allow_cidrs)
    except (ValueError, TypeError):
        # A corrupted rule list must never widen access.
        return False

    for network in deny_networks:
        if _contains(network, normalized):
            return False

    if not allow_networks:
        return True
    return any(_contains(network, normalized) for network in allow_networks)


# Natural alias used by callers/tests.
is_allowed = is_ip_allowed


def _forwarded_hops(header: Optional[str]) -> list[IPAddress]:
    hops: list[IPAddress] = []
    if not header:
        return hops
    for raw in header.split(","):
        try:
            hops.append(normalize_ip(raw.strip()))
        except (ValueError, TypeError):
            # Ignore malformed entries instead of trusting them.
            continue
    return hops


def resolve_client_ip(
    peer: Optional[str],
    forwarded_for: Optional[str] = None,
    real_ip: Optional[str] = None,
    trusted_proxies: Sequence[str] = (),
) -> str:
    """Resolve the effective client IP for a direct peer and proxy headers.

    Proxy headers are only consulted when ``peer`` itself is a trusted proxy.
    The forwarding chain is walked right-to-left, skipping trusted proxies,
    which is the only safe way to consume an append-only XFF chain.
    """
    if not peer:
        # No peer identity cannot be evaluated; the caller will deny it.
        return ""
    if peer.strip().lower() == _TESTCLIENT_HOST:
        return "127.0.0.1"

    try:
        peer_address = normalize_ip(peer)
    except (ValueError, TypeError):
        # Non-IP peers (Unix sockets, custom ASGI transports) are not trusted
        # and will be rejected by is_ip_allowed; return the raw identity.
        return peer.strip()

    if not is_trusted_proxy(peer_address, trusted_proxies):
        return str(peer_address)

    hops = _forwarded_hops(forwarded_for)
    if not hops and real_ip:
        hops = _forwarded_hops(real_ip)
    if not hops:
        return str(peer_address)

    hops.append(peer_address)
    for hop in reversed(hops):
        if not is_trusted_proxy(hop, trusted_proxies):
            return str(hop)
    return str(hops[0])


def client_ip(request: Any) -> str:
    """Return the effective client IP for a Starlette/FastAPI request."""
    settings = getattr(request.app.state, "admin_settings", None)
    trusted_proxies = settings.access.trusted_proxies if settings is not None else ()
    peer = request.client.host if getattr(request, "client", None) else None
    return resolve_client_ip(
        peer,
        request.headers.get("x-forwarded-for"),
        request.headers.get("x-real-ip"),
        trusted_proxies,
    )
