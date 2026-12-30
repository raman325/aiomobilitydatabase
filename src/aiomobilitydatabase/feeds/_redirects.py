"""The feeds' network boundary: every request, and every redirect, by hand.

Two rules keep producer-controlled input from escaping as a bare exception
or reaching another URL than the producer named:

- :func:`network` is the only place a network await can fail. Whatever
  aiohttp or yarl raise there -- which exceptions they raise varies by
  version and build -- is a :class:`SourceConnectionError` named by its type
  alone, raised after the ``except`` so not even its context rides along:
  its text can quote the request, a credential with it. Only network
  awaits go through it, never a caller's callback or a file write, which
  keep their own exceptions.
- :func:`get_withholding` follows every redirect itself, through one loop:
  each Location is checked like a first URL (:func:`._urls.require_requestable`)
  before anything is sent to it. aiohttp never follows one, so no hop can
  skip the check. The loop also withholds, from the first hop to another
  origin on, what RFC 9110 section 15.4 says to remove there: fields with
  security implications (a header-auth secret, and the Authorization, Cookie
  and Proxy-Authorization aiohttp would drop) and validators the cache added.
"""

from __future__ import annotations

import base64
from collections.abc import AsyncIterator, Awaitable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from http import HTTPStatus
from time import monotonic

import aiohttp
from yarl import URL

from .._http import CREDENTIAL_HEADERS, REQUEST_OPTIONS, URL_ERRORS, require_session
from ._realtime_sources import CREDENTIALS_BESIDE_AUTHORIZATION
from ._urls import _require_http_url, has_credentials, redact, require_requestable
from .exceptions import (
    MobilityFeedsError,
    SourceAuthenticationError,
    SourceConnectionError,
)

# aiohttp's own redirect limit: the tenth redirect raises.
_MAX_REDIRECTS = 10
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
# The statuses a source refuses credentials, or their lack, with.
_AUTH_STATUSES = frozenset({HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN})


@dataclass(frozen=True)
class Carried:
    """Which of a request's own inputs the final hop sent.

    What :func:`get_withholding` was given, never what a redirect added:
    ``params``, whether the given query parameters went out -- each name
    with exactly its value: a redirect replaces the URL, so after one only
    a Location that repeats them sends them;
    ``headers``, the lowercased names of the given headers still sent (a
    hop to another origin sheds the secret and credential headers, and a
    URL's credentials replace an Authorization header);
    ``userinfo``, whether the given URL's credentials went out (shed there
    too, and replaced by any a Location carries, which are not these).
    """

    params: bool
    headers: frozenset[str]
    userinfo: bool


def refused(
    status: int,
    carried: Carried,
    *,
    source: str,
    url: str | None,
    caller_url: bool,
) -> SourceAuthenticationError | None:
    """Return the error for a 401 or 403 answer; None for any other status.

    One rule for every fetch (GTFS-RT, GBFS documents, the export, static
    datasets): ``credentials_sent`` is whether the final hop carried the
    caller's credentials -- the given query parameters (only a key goes
    there), any given header (the library can't tell which are
    credentials), or the given URL's credentials when ``caller_url`` says
    the URL is the caller's own: one taken from catalog or producer data
    carries the data's credentials, not the caller's. What a redirect left
    behind (see :class:`Carried`) never counts. ``source`` starts the
    message; ``url`` is the URL asked for, redacted (see
    :func:`._urls.redact`).
    """
    if status not in _AUTH_STATUSES:
        return None
    return SourceAuthenticationError(
        f"{source} rejected credentials ({status})",
        status=status,
        url=url,
        credentials_sent=(
            carried.params or bool(carried.headers) or (carried.userinfo and caller_url)
        ),
    )


async def network[T](awaitable: Awaitable[T], url: str) -> T:
    """Await one network step; any failure is SourceConnectionError.

    The boundary (see the module docstring): a library error passes
    through, anything else is named by type, without its text.
    """
    try:
        return await awaitable
    except MobilityFeedsError:
        raise
    except Exception as err:
        failure = type(err).__name__
    # Outside the except: from None would only hide the original, still
    # attached as the context.
    raise SourceConnectionError(f"Request failed ({failure})", url=redact(url))


def _origin(url: URL) -> tuple[str, str | None, int | None]:
    """RFC 6454 origin: an explicit default port names the same origin.

    (yarl's ``URL.origin()`` keeps an explicit ``:443``, so it can't be
    compared directly.) The host in its ASCII form, as RFC 6454 compares
    it: decoding punycode (``url.host``) raises for a label such as
    ``xn--`` that a request can still be made to.
    """
    return url.scheme, url.raw_host, url.port


def same_origin(a: str, b: str) -> bool:
    """Return whether two checked URLs share an RFC 6454 origin."""
    return _origin(URL(a)) == _origin(URL(b))


def _basic(user: str | None, password: str | None) -> str:
    """Return the Basic credentials header value (RFC 7617).

    The URL guard has checked them: Latin-1 (aiohttp's encoding), no
    control character, no colon in the user-id.
    """
    pair = f"{user or ''}:{password or ''}".encode("latin-1")
    return "Basic " + base64.b64encode(pair).decode("ascii")


def basic_credentials(url: str) -> str | None:
    """Return a checked URL's credentials as an Authorization value, or None.

    The value :func:`get_withholding` sends for them (see :func:`_basic`).
    """
    parsed = URL(url)
    if not has_credentials(parsed):
        return None
    return _basic(parsed.user, parsed.password)


def _with_userinfo(
    headers: Mapping[str, str],
    userinfo: tuple[str | None, str | None] | None,
    secret: str | None,
    url: str,
) -> tuple[dict[str, str], bool]:
    """Return a hop's headers with its URL credentials, and if they replaced one.

    The credentials go as Basic auth in place of any Authorization header
    (see :func:`get_withholding`), unless that header is the ``secret``
    key: the caller's key against the data's credentials is refused.
    """
    if userinfo is None:
        return dict(headers), False
    authorization = [name for name in headers if name.lower() == "authorization"]
    if authorization and secret is not None and secret.lower() == "authorization":
        # Neither is the library's to drop: the request is refused.
        raise SourceConnectionError(CREDENTIALS_BESIDE_AUTHORIZATION, url=redact(url))
    kept = {name: value for name, value in headers.items() if name not in authorization}
    return {**kept, "Authorization": _basic(*userinfo)}, bool(authorization)


def sent_headers(url: str, headers: Mapping[str, str]) -> dict[str, str]:
    """Return the headers :func:`get_withholding` sends ``url``'s first hop.

    ``headers`` as it sends them, ``dict(headers)`` (a name a multidict
    repeats goes once, with its first value), with the URL's credentials as
    the Basic auth that replaces any Authorization among them (see
    :func:`_with_userinfo`); the cache's validators aside. What a
    prediction of the request's fields starts from
    (:func:`._freshness.request_fields`). (A key placed in Authorization
    beside them refuses the request instead: nothing to predict.)
    """
    sent = dict(headers)
    parsed = URL(url)
    if not has_credentials(parsed):
        return sent
    return _with_userinfo(sent, (parsed.user, parsed.password), None, url)[0]


def _remaining(deadline: float | None, url: str) -> float | None:
    """Seconds left before ``deadline`` (None: no bound); none left raises."""
    if deadline is None:
        return None
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise SourceConnectionError("Request timed out", url=redact(url))
    return remaining


def _resource(url: URL) -> URL:
    """Return the resource a request for ``url`` asks for, as it is compared.

    Credentials aren't part of it (they go as Basic auth), nor is a fragment:
    the target URI excludes it (RFC 9110 section 7.1) and no request carries
    one. The query is, exactly as sent. An explicit default port isn't
    either (RFC 3986 section 6.2.3), as for :func:`_origin`: yarl compares
    ``:443`` as part of the URL but leaves it out of ``str()``, so a
    resource kept as text -- the URL validators name -- would never equal
    the one asked for again.
    """
    resource = url.with_user(None).with_fragment(None)
    if resource.explicit_port is not None and resource.is_default_port():
        return resource.with_port(None)
    return resource


def _query_name(part: str) -> str:
    """Return the name one raw query part gives, decoded as yarl reads it."""
    return next(iter(URL.build(query_string=part, encoded=True).query), "")


def _with_param(query: str, name: str, value: str) -> str:
    """Return the raw ``query`` carrying ``value``, and only it, as ``name``.

    The encoded ``name=value`` stands where the first part naming ``name``
    stood (each part's name decoded as yarl reads it), the others naming
    it go, and it is appended when none does. Every other part of
    ``query`` is kept byte for byte: a flag without ``=``, ``%20`` or
    ``+``, a ``;``.
    """
    pair = URL.build(query={name: value}).raw_query_string
    parts: list[str] = []
    placed = False
    for part in query.split("&") if query else ():
        if not part or _query_name(part) != name:
            parts.append(part)
        elif not placed:
            parts.append(pair)
            placed = True
    if placed:
        return "&".join(parts)
    return f"{query}{pair}" if not query or query.endswith("&") else f"{query}&{pair}"


def requested(url: str, params: Mapping[str, str]) -> URL:
    """Return the resource a first hop asks for: ``url`` with ``params``.

    The one rule for what a request names (see :func:`_resource`). Each of
    ``params`` replaces every value the URL's own query gives its name, in
    the place of the first, and the rest of the query is sent as yarl
    normalizes it when it parses ``url`` -- an escaped unreserved
    character decoded (``%7e`` as ``~``), a stray ``%`` escaped (``%zz``
    as ``%25zz``) -- and not otherwise rewritten (see
    :func:`_with_param`): the request carries one value per name, the
    given one -- an API key in place of a placeholder the producer URL
    holds under the key's name, as a header key replaces a custom header
    of its name. :func:`get_withholding` sends exactly this URL, so the URL
    a response answers for (``response.url``), the one validators kept
    from it name, and the one a later request asks for are one value.
    """
    resource = _resource(URL(url))
    if not params:
        return resource
    query = resource.raw_query_string
    for name, value in params.items():
        query = _with_param(query, name, value)
    return URL(f"{resource.with_query(None)}?{query}", encoded=True)


def _resolve(base: URL, location: str, session: aiohttp.ClientSession, url: str) -> URL:
    """Resolve a Location by RFC 3986; refuse what no request can go to.

    A reference without a scheme is joined onto the base; one with a scheme
    of its own is used as it is (section 5.2.2, the strict parser), where
    joining -- as aiohttp would -- gives ``http:///x`` the base's host.
    Then the same checks as a first URL: UTF-8 text (yarl drops a lone
    surrogate, naming another URL), a host the resolver can encode,
    credentials Basic auth can carry -- and an http(s) scheme.
    """
    try:
        location.encode("utf-8")
        reference = URL(location, encoded=not session.requote_redirect_url)
        following = reference if reference.scheme else base.join(reference)
        require_requestable(following)
    except URL_ERRORS:
        pass
    else:
        if following.scheme in ("http", "https"):
            return following
        raise SourceConnectionError(
            "Producer redirected to a non-HTTP URL", url=redact(url)
        )
    raise SourceConnectionError(
        "Producer redirected to an invalid URL", url=redact(url)
    )


@asynccontextmanager
async def get_withholding(
    session: aiohttp.ClientSession,
    url: str,
    *,
    params: Mapping[str, str],
    headers: Mapping[str, str],
    total: float | None,
    secret: str | None,
    conditional: Mapping[str, str] | None = None,
    conditional_url: str | None = None,
    method: str = "GET",
    sock_read: float | None = None,
) -> AsyncIterator[
    tuple[aiohttp.ClientResponse, Sequence[aiohttp.ClientResponse], Carried]
]:
    """Request ``url``; yield the final response, redirects and what it carried.

    What the final hop carried of the given ``params``, ``headers`` and
    URL credentials is a :class:`Carried`.

    Every redirect is followed here (see the module docstring), up to
    aiohttp's own limit. From the first hop to another origin on, the
    ``secret`` header is never sent again, nor are the Authorization, Cookie
    and Proxy-Authorization headers aiohttp drops there, nor credentials in
    the URL (which, as on aiohttp's redirects, follow hops within their
    origin). The session itself carries no credential (the shared policy,
    :func:`.._http.require_session`, checked here too), so there is none of
    its own to shed.

    Credentials in a hop's URL (``url``'s, or a Location's) go as Basic
    auth, replacing an Authorization header among ``headers``: the URL
    names the credentials for its own resource, where a header was carried
    from elsewhere (a caller's own URL can't come with both: see
    :func:`._urls.require_caller_inputs`). The replaced header isn't
    carried (see :class:`Carried`). An API key placed in Authorization
    (``secret``) is the exception: the key is the caller's and the URL's
    credentials the data's, so neither is sent and the request raises.

    The first hop asks for :func:`requested` (``url`` with ``params``, no
    fragment), and is sent exactly that URL, as each later hop is sent its
    Location's.

    ``conditional`` are the cache's validators (If-None-Match and
    If-Modified-Since), for the resource at ``conditional_url`` (None:
    the first hop's): sent only on a hop asking for exactly that resource
    (credentials and fragment aside, the query exactly as sent). Never
    carried along a redirect to another (RFC 9110 section 15.4 step 2.4),
    and never sent to a URL that redirected to the one they came from
    (RFC 9111 section 4.3.1) -- whose own request then gets them.

    ``total`` seconds bound every hop (``None``, zero or less: no bound);
    ``sock_read`` bounds each read. A 303 turns a request other than HEAD
    into a GET (RFC 9110 section 15.4.4). The caller reads the body through
    :func:`network`.
    """
    if session.closed:
        raise RuntimeError("the session is closed")  # the caller's, not a source's
    require_session(session)
    # Callers check first, naming what they fetch; checked here too, so no
    # path reaches the network with a URL yarl would change or can't send.
    _require_http_url(url, "a URL")
    deadline = monotonic() + total if total is not None and total > 0 else None
    withheld = CREDENTIAL_HEADERS | ({secret.lower()} if secret else set())
    history: list[aiohttp.ClientResponse] = []
    target = URL(url)
    sent = dict(headers)  # the one reading of them sent_headers() predicts
    # Credentials in the URL: sent for the first hop, and kept while the
    # chain stays in their origin. Sent as Basic auth by the library, the URL
    # stripped of them: whether aiohttp derives auth from a URL (3.10 skips a
    # password without a user; 3.14 deprecates its auth) no longer decides.
    userinfo = (target.user, target.password) if has_credentials(target) else None
    own_userinfo = userinfo is not None
    # Each hop sends exactly the resource it compares (see requested()).
    target = requested(url, params)
    validated = (
        _resource(URL(conditional_url)) if conditional_url is not None else target
    )
    while True:
        remaining = _remaining(deadline, url)
        # The validators go to the resource they came from, and only to it.
        asked = target == validated
        hop_headers = {**sent, **conditional} if conditional and asked else sent
        hop_headers, replaced = _with_userinfo(hop_headers, userinfo, secret, url)
        response = await network(
            session.request(
                method,
                target,
                headers=hop_headers or None,
                timeout=aiohttp.ClientTimeout(total=remaining, sock_read=sock_read),
                **REQUEST_OPTIONS,
            ),
            url,
        )
        location = response.headers.get("Location")
        if response.status not in _REDIRECT_STATUSES or location is None:
            carried = Carried(
                params=bool(params)
                and (
                    not history  # the first hop: sent with the URL
                    or all(
                        value in target.query.getall(name, ())
                        for name, value in params.items()
                    )
                ),
                headers=frozenset(
                    name.lower()
                    for name in sent
                    if not (replaced and name.lower() == "authorization")
                ),
                userinfo=own_userinfo,
            )
            try:
                yield response, history, carried
            finally:
                response.release()
            return
        response.release()
        history.append(response)
        if len(history) >= _MAX_REDIRECTS:
            raise SourceConnectionError("Too many redirects", url=redact(url))
        following = _resolve(response.url, location, session, url)
        origin = _origin(following)
        if origin != _origin(response.url):
            sent = {k: v for k, v in sent.items() if k.lower() not in withheld}
            userinfo = None
            own_userinfo = False
        if has_credentials(following):
            # Credentials the Location gives are addressed to its origin.
            userinfo = (following.user, following.password)
            own_userinfo = False
        if response.status == HTTPStatus.SEE_OTHER and method != "HEAD":
            method = "GET"
        target = _resource(following)
