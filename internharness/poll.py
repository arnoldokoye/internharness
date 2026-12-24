"""Poll public ATS boards and normalize their internship and co-op postings."""

import asyncio
import hashlib
import json
import math
import random
import re
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx

from .classifiers import classify_geography, geography, is_internship, is_placeholder_location, role, term_values
from .registry import Board, extract_workday_req_key
from .tags import MAX_DESCRIPTION_CHARS, html_to_text
from .workday_sitemap import (
    SITEMAP_MAX_BYTES,
    SITEMAP_MAX_URLS,
    SitemapParseError,
    WorkdaySitemapParser,
    is_xml_content_type,
    provisional_posting_from_sitemap_url,
)

WORKDAY_LIMIT = 20
WORKDAY_MAX_PAGES = 5
WORKDAY_DEEP_PAGES_PER_RUN = 10
WORKDAY_SITEMAP_CAP = 100
WORKDAY_CAPPED_SEARCH_SLOTS = 12
WORKDAY_CAPPED_SEARCH_SLOT_SECONDS = 1800
_WORKDAY_CAPPED_SLOT_SALT = "workday-capped-search:"
SMARTRECRUITERS_LIMIT = 100
SMARTRECRUITERS_MAX_PAGES = 50
WORKABLE_MAX_PAGES = 50
ORACLE_LIMIT = 25
ORACLE_MAX_PAGES = 10
UKG_LIMIT = 50
UKG_MAX_PAGES = 10
EIGHTFOLD_MAX_PAGES = 20
AMAZON_LIMIT = 100
AMAZON_MAX_PAGES = 10
TIKTOK_LIMIT = 100
TIKTOK_MAX_PAGES = 10
KEYWORD_SEARCH_ATS = frozenset({"oracle", "ukg", "eightfold", "amazon", "tiktok"})
INLINE_DESCRIPTION_ATS = frozenset({"amazon", "tiktok"})
RETRIES = 2
MAX_RETRY_WAIT = 90
COOLDOWN_HOST = "apply.workable.com"
PLATFORM_BOARD_SLOTS = {
    "workday": 64,
    "workable": 4,
    "oracle": 16,
    "ukg": 16,
    "eightfold": 8,
    "amazon": 4,
    "tiktok": 4,
}
DEFAULT_PLATFORM_BOARD_SLOTS = 16
TRACKING_KEYS = {"gh_src", "source", "ref", "referrer", "lever-source", "fbclid", "gclid"}
IDENTITY_KEYS = {"gh_jid", "gh_job_id"}

_POSTED_DAYS_AGO_RE = re.compile(r"^posted\s+(\d+)\s+days?\s+ago$", re.I)
_WORKDAY_FACET_INTERN_RE = re.compile(r"\b(?:intern(?:s|ship(?:s)?)?|co[\s–-]?op|student(?:s)?)\b", re.I)
_WORKDAY_CLUSTER_HOST_RE = re.compile(r"^[^.]+\.(wd[0-9]+\.myworkdayjobs\.com)$", re.I)


def host_cluster_key(host: str | None) -> str:
    """Group Workday tenant hostnames by cluster (e.g. wd5.myworkdayjobs.com)."""
    if not host:
        return ""
    low = host.lower()
    m = _WORKDAY_CLUSTER_HOST_RE.match(low)
    return m.group(1) if m else low


def workday_capped_search_slot(board: Board, slots: int = WORKDAY_CAPPED_SEARCH_SLOTS) -> int:
    """Assign a Workday tenant to a salted search slot independent of shard_index."""
    if slots < 1:
        raise ValueError("slot count must be positive")
    digest = hashlib.sha256(f"{_WORKDAY_CAPPED_SLOT_SALT}{board.token.lower()}".encode()).digest()
    return int.from_bytes(digest, "big") % slots


def is_workday_capped_search_slot(
    board: Board,
    observed_at: datetime,
    slots: int = WORKDAY_CAPPED_SEARCH_SLOTS,
) -> bool:
    """Return True when observed_at falls in this Workday tenant's capped-sitemap search slot."""
    obs = observed_at if observed_at.tzinfo is not None else observed_at.replace(tzinfo=timezone.utc)
    current_slot = int(obs.timestamp() // WORKDAY_CAPPED_SEARCH_SLOT_SECONDS) % slots
    return workday_capped_search_slot(board, slots) == current_slot


class PollError(ValueError):
    """The board did not yield a usable search window."""


class CookieFreeTransport(httpx.AsyncHTTPTransport):
    async def handle_async_request(self, request):
        response = await super().handle_async_request(request)
        response.headers.pop("set-cookie", None)
        return response


def retry_delay(value, attempt):
    if value:
        try:
            delay = float(value)
        except ValueError:
            try:
                parsed = parsedate_to_datetime(value)
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                delay = parsed.timestamp() - datetime.now(timezone.utc).timestamp()
            except (ValueError, TypeError, OverflowError):
                delay = None
            if delay is not None and math.isfinite(delay) and delay > 0:
                return delay
        else:
            if math.isfinite(delay) and delay >= 0:
                return delay
    return 2 ** attempt + random.uniform(0, 1)


class Network:
    def __init__(self, client):
        self.client = client
        self.global_limit = asyncio.Semaphore(48)
        self.limits = defaultdict(lambda: asyncio.Semaphore(4))
        self.cluster_limits = defaultdict(lambda: asyncio.Semaphore(12))
        # Deep-sweep Workday pages stay at concurrency 1 per host to respect rate limits.
        self.deep_limits = defaultdict(lambda: asyncio.Semaphore(1))
        # Workable enforces a host-wide cooldown under cursor traffic.
        self.limits[COOLDOWN_HOST] = asyncio.Semaphore(1)
        self.ready_at = defaultdict(float)

    async def request_response(
        self,
        method,
        url,
        body,
        statuses,
        *,
        deep: bool = False,
        max_429=None,
        headers: dict[str, str] | None = None,
    ):
        host = urlsplit(url).hostname
        loop = asyncio.get_running_loop()
        for attempt in range(RETRIES + 1):
            if deep:
                async with self.deep_limits[host]:
                    response, status, delay, should_return, err_label = await self._attempt_request(
                        host, loop, method, url, body, statuses, attempt, headers=headers
                    )
            else:
                response, status, delay, should_return, err_label = await self._attempt_request(
                    host, loop, method, url, body, statuses, attempt, headers=headers
                )
            if should_return:
                return response
            label = err_label or f"HTTP {status}"
            if max_429 is not None and status == 429 and statuses.count(429) >= max_429:
                raise PollError(f"{label}, rate limit budget exhausted")
            if delay > MAX_RETRY_WAIT:
                raise PollError(f"{label}, retry deferred ({math.ceil(delay)}s)")
            if attempt == RETRIES:
                raise PollError(f"{label}, retry budget exhausted")
            await asyncio.sleep(delay)

    async def _attempt_request(
        self, host, loop, method, url, body, statuses, attempt, *, headers: dict[str, str] | None = None
    ):
        cluster = host_cluster_key(host)
        async with self.limits[host]:
            while (wait := max(self.ready_at[host], self.ready_at[cluster]) - loop.time()) > 0:
                if wait > MAX_RETRY_WAIT:
                    raise PollError(f"host cooldown deferred ({math.ceil(wait)}s)")
                await asyncio.sleep(wait)
            try:
                if cluster and cluster != (host or "").lower():
                    async with self.cluster_limits[cluster], self.global_limit:
                        response = await self.client.request(method, url, json=body, headers=headers)
                else:
                    async with self.global_limit:
                        response = await self.client.request(method, url, json=body, headers=headers)
            except httpx.HTTPError as error:
                statuses.append(0)
                return None, 0, retry_delay(None, attempt), False, type(error).__name__
            finally:
                if host == COOLDOWN_HOST:
                    self.ready_at[host] = loop.time() + 1
            status = response.status_code
            statuses.append(status)
            if status != 429 and not 500 <= status < 600:
                return response, status, 0.0, True, None
            header = response.headers.get("Retry-After")
            delay = retry_delay(header, attempt)
            if status == 429 or header:
                self.ready_at[host] = max(self.ready_at[host], loop.time() + delay)
            return response, status, delay, False, None

    async def request(
        self, method, url, body, statuses, *, deep: bool = False, headers: dict[str, str] | None = None
    ):
        response = await self.request_response(method, url, body, statuses, deep=deep, headers=headers)
        if response.status_code != 200:
            raise PollError(f"HTTP {response.status_code}")
        try:
            return response.json()
        except ValueError as error:
            raise PollError("invalid JSON (HTTP 200)") from error

    async def request_sitemap(
        self,
        url,
        statuses,
        *,
        max_bytes: int = SITEMAP_MAX_BYTES,
        max_urls: int = SITEMAP_MAX_URLS,
    ) -> list[str]:
        """Stream and safely parse a Workday siteMap.xml under the same host/cluster pacing."""
        host = urlsplit(url).hostname
        cluster = host_cluster_key(host)
        loop = asyncio.get_running_loop()
        headers = {"Accept": "application/xml, text/xml;q=0.9"}

        async def _stream() -> list[str]:
            async with self.client.stream("GET", url, headers=headers) as response:
                status = response.status_code
                statuses.append(status)
                if status == 429 or 500 <= status < 600:
                    header = response.headers.get("Retry-After")
                    delay = retry_delay(header, 0)
                    if status == 429 or header:
                        self.ready_at[host] = max(self.ready_at[host], loop.time() + delay)
                    if delay > MAX_RETRY_WAIT:
                        raise PollError(f"HTTP {status}, retry deferred ({math.ceil(delay)}s)")
                    raise PollError(f"sitemap HTTP {status}")
                if status != 200:
                    raise PollError(f"sitemap HTTP {status}")
                if not is_xml_content_type(response.headers.get("content-type")):
                    raise PollError("sitemap non-XML content type")
                parser = WorkdaySitemapParser(max_bytes=max_bytes, max_urls=max_urls)
                try:
                    async for chunk in response.aiter_bytes(chunk_size=65536):
                        parser.feed(chunk)
                    return parser.close()
                except SitemapParseError as error:
                    raise PollError(f"sitemap parse error: {error}") from error

        async with self.limits[host]:
            while (wait := max(self.ready_at[host], self.ready_at[cluster]) - loop.time()) > 0:
                if wait > MAX_RETRY_WAIT:
                    raise PollError(f"host cooldown deferred ({math.ceil(wait)}s)")
                await asyncio.sleep(wait)
            try:
                if cluster and cluster != (host or "").lower():
                    async with self.cluster_limits[cluster], self.global_limit:
                        return await _stream()
                async with self.global_limit:
                    return await _stream()
            except httpx.HTTPError as error:
                statuses.append(0)
                raise PollError(f"sitemap {type(error).__name__}") from error


def as_object(value):
    return value if isinstance(value, dict) else {}


def as_list(value):
    return value if isinstance(value, list) else []


def identifier(value):
    if isinstance(value, str):
        return value.strip()
    return str(value) if type(value) is int else ""


def timestamp(value):
    """Convert Lever milliseconds and explicit provider timestamps to UTC ISO 8601."""
    try:
        if type(value) in (int, float):
            parsed = datetime.fromtimestamp(value / 1000, timezone.utc)
        elif isinstance(value, str):
            parsed = datetime.fromisoformat(value)
            if parsed.tzinfo is None:
                return value if len(value) == 10 else None
        else:
            return None
    except (ValueError, OSError, OverflowError):
        return None
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def canonical_url(url):
    """Keep the apply destination and identity parameters while removing tracking."""
    if not isinstance(url, str):
        return None
    try:
        parts = urlsplit(url.strip())
        port = parts.port
    except ValueError:
        return None
    if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username is not None:
        return None
    host = parts.netloc.lower() if port else parts.hostname
    path = parts.path.rstrip("/") or "/"
    if host in {"jobs.lever.co", "jobs.eu.lever.co", "jobs.ashbyhq.com"}:
        path = path.removesuffix("/apply")
    parameters = []
    for name, value in parse_qsl(parts.query, keep_blank_values=True):
        key = name.lower()
        if key.startswith("utm_") or key in TRACKING_KEYS:
            continue
        if key in IDENTITY_KEYS and path.endswith(f"/jobs/{value}"):
            continue
        parameters.append((name, value))
    return urlunsplit((parts.scheme, host, path, urlencode(sorted(parameters)), ""))


def parse_workday_posted_on(value, observed_at: datetime | None = None) -> str | None:
    """Parse Workday relative postedOn text into YYYY-MM-DD relative to observed_at.

    Returns None for 'Posted 30+ Days Ago' or unrecognized text so we never invent a date.
    """
    if not isinstance(value, str):
        return None
    text = " ".join(value.strip().split())
    if not text or "+" in text:
        return None
    ref_dt = observed_at if observed_at is not None else datetime.now(timezone.utc)
    if ref_dt.tzinfo is None:
        ref_dt = ref_dt.replace(tzinfo=timezone.utc)
    ref_date = ref_dt.astimezone(timezone.utc).date()
    low = text.lower()
    if low in {"posted today", "today"}:
        return ref_date.isoformat()
    if low in {"posted yesterday", "yesterday"}:
        return (ref_date - timedelta(days=1)).isoformat()
    match = _POSTED_DAYS_AGO_RE.fullmatch(text)
    if match:
        days = int(match.group(1))
        if 0 <= days <= 365:
            return (ref_date - timedelta(days=days)).isoformat()
    return None


def _iter_workday_facets(facets):
    for item in as_list(facets):
        if not isinstance(item, dict):
            continue
        param = item.get("facetParameter")
        values = as_list(item.get("values"))
        if values and isinstance(values[0], dict) and "facetParameter" in values[0]:
            yield from _iter_workday_facets(values)
        elif isinstance(param, str) and values:
            yield param, values


def detect_workday_intern_facets(payload, total: int) -> dict[str, list[str]]:
    """Return a single server-side appliedFacets filter if Workday exposes an explicit intern/co-op/student workerSubType."""
    if not isinstance(payload, dict) or total <= 0:
        return {}
    by_param: dict[str, list[dict]] = {}
    for param, values in _iter_workday_facets(payload.get("facets")):
        by_param.setdefault(param, []).extend(values)

    # Restrict automatic facet narrowing to workerSubType (employment contract subtype);
    # never narrow on jobFamily/jobFamilyGroup where technical internships sit under Engineering/IT.
    candidates = (("workerSubType", _WORKDAY_FACET_INTERN_RE),)
    for param, pattern in candidates:
        values = by_param.get(param)
        if not values:
            continue
        ids: list[str] = []
        matched_count = 0
        for entry in values:
            if not isinstance(entry, dict):
                continue
            desc = entry.get("descriptor")
            fid = entry.get("id")
            count = entry.get("count")
            if (
                isinstance(desc, str)
                and isinstance(fid, str)
                and fid.strip()
                and pattern.search(desc)
                and (count is None or (isinstance(count, int) and count > 0))
            ):
                ids.append(fid.strip())
                if isinstance(count, int):
                    matched_count += count
        if ids and (matched_count == 0 or matched_count < total):
            return {param: ids}
    return {}


def _parse_month_day_year(value) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return datetime.strptime(value.strip(), "%B %d, %Y").date().isoformat()
    except ValueError:
        return None


def _unix_seconds_to_ms(value):
    if type(value) in (int, float) and value > 0:
        return value * 1000 if value < 10**11 else value
    return None


def _tiktok_created_ms(job_id) -> int | None:
    """TikTok gives no posting date, but its 64-bit job IDs start with the creation time in Unix seconds."""
    if not isinstance(job_id, str) or not re.fullmatch(r"[0-9]{19}", job_id):
        return None
    seconds = int(job_id) >> 32
    return seconds * 1000 if 1_500_000_000 <= seconds <= time.time() + 86_400 else None


def _location_with_country(name: str, country_code: str) -> str:
    clean = name.strip()
    cc = country_code.strip()
    if not clean or not cc:
        return clean
    if classify_geography([clean]).flag != classify_geography([clean], cc).flag:
        return f"{clean}, {cc}"
    return clean


def _tiktok_city_chain(city_info) -> tuple[str, str]:
    parts: list[str] = []
    country = ""
    node = city_info
    depth = 0
    while isinstance(node, dict) and depth < 6:
        label = (node.get("en_name") or node.get("i18n_name") or node.get("name") or "").strip()
        if label and label not in parts:
            parts.append(label)
        parent = node.get("parent")
        if node.get("location_type") == 1 or not isinstance(parent, dict):
            if label:
                country = label
            break
        node = parent
        depth += 1
    return ", ".join(parts), country


def extract_listing_description(ats: str, row: dict) -> str | None:
    """Extract plain-text description from listing responses that include full job text."""
    if not isinstance(row, dict):
        return None
    parts: list[str] = []
    if ats == "amazon":
        for heading, field in (
            (None, "description"),
            ("Basic Qualifications", "basic_qualifications"),
            ("Preferred Qualifications", "preferred_qualifications"),
        ):
            raw = row.get(field)
            if isinstance(raw, str) and raw.strip():
                chunk = html_to_text(raw, max_chars=MAX_DESCRIPTION_CHARS)
                if chunk:
                    parts.append(f"{heading}\n{chunk}" if heading else chunk)
    elif ats == "tiktok":
        for heading, field in (
            (None, "description"),
            ("Requirements", "requirement"),
        ):
            raw = row.get(field)
            if isinstance(raw, str) and raw.strip():
                chunk = html_to_text(raw, max_chars=MAX_DESCRIPTION_CHARS)
                if chunk:
                    parts.append(f"{heading}\n{chunk}" if heading else chunk)
    else:
        return None
    combined = "\n\n".join(parts).strip()
    return combined[:MAX_DESCRIPTION_CHARS] if combined else None


def normalize(board: Board, row, *, observed_at: datetime | None = None):
    """Build one normalized posting, or return None for a filtered listing."""
    ats = board.ats
    title = row.get("title") or row.get("Title") or row.get("text") or row.get("name")
    if not isinstance(title, str) or not title.strip():
        raise PollError("listing without a title")
    title = title.strip()
    categories = as_object(row.get("categories"))
    employment = (
        categories.get("commitment"),
        *(
            row.get(key)
            for key in (
                "employmentType",
                "typeOfEmployment",
                "employment_type",
                "type",
                "WorkerType",
                "ContractType",
                "JobType",
                "JobSchedule",
            )
        ),
        as_object(row.get("recruit_type")).get("en_name"),
        as_object(row.get("job_subject")).get("en_name"),
    )
    if not is_internship(title, employment) or row.get("isListed") is False:
        return None

    place = as_object(row.get("location"))
    country = ""
    key = identifier(row.get("id"))
    updated = row.get("updated_at") or row.get("updatedAt")
    team = " ".join(str(categories.get(name) or "") for name in ("team", "department"))

    if ats == "greenhouse":
        locations = [place.get("name")]
        published, url = row.get("first_published"), row.get("absolute_url")
    elif ats == "lever":
        locations = as_list(categories.get("allLocations")) or [categories.get("location")]
        published, url = row.get("createdAt"), row.get("hostedUrl")
    elif ats == "ashby":
        locations = [row.get("location"), *(as_object(loc).get("location") for loc in as_list(row.get("secondaryLocations")))]
        country = as_object(as_object(row.get("address")).get("postalAddress")).get("addressCountry")
        published, url = row.get("publishedAt"), row.get("jobUrl")
        if not key and isinstance(url, str):
            ashby_url = canonical_url(url)
            if ashby_url:
                key = urlsplit(ashby_url).path.rsplit("/", 1)[-1]
    elif ats == "smartrecruiters":
        country = place.get("country")
        locations = [place.get("city"), place.get("region"), country]
        published = row.get("releasedDate")
        key = key or identifier(row.get("uuid"))
        url = row.get("jobAdUrl") or (f"https://jobs.smartrecruiters.com/{board.token}/{key}" if key else None)
    elif ats == "workable":
        country = place.get("countryCode") or place.get("country_code")
        locations = [place.get("location_str") or row.get("location")] if not place.get("city") else [
            place.get("city"), place.get("region"), place.get("country")
        ]
        published = row.get("published")
        key = identifier(row.get("shortcode")) or key
        url = row.get("url") or (f"https://apply.workable.com/{board.token}/j/{key}/" if key else None)
    elif ats == "oracle":
        key = identifier(row.get("Id"))
        url = f"https://{board.token}/hcmUI/CandidateExperience/en/sites/{board.site}/job/{key}" if key else None
        published = row.get("PostedDate")
        team = " ".join(str(row.get(k) or "") for k in ("JobFamily", "JobFunction", "Department"))
        loc_pairs: list[tuple[str, str]] = []
        primary_loc = row.get("PrimaryLocation")
        primary_cc = str(row.get("PrimaryLocationCountry") or "").strip()
        if isinstance(primary_loc, str) and primary_loc.strip():
            loc_pairs.append((primary_loc.strip(), primary_cc))
        for sec in as_list(row.get("secondaryLocations")):
            if not isinstance(sec, dict):
                continue
            sec_name = sec.get("Name")
            if isinstance(sec_name, str) and sec_name.strip():
                loc_pairs.append((sec_name.strip(), str(sec.get("CountryCode") or "").strip()))
        locations = [_location_with_country(name, cc) for name, cc in loc_pairs]
        distinct_ccs = {cc.upper() for _, cc in loc_pairs if cc}
        country = next(iter(distinct_ccs)) if len(distinct_ccs) == 1 else ""
        if not locations and primary_cc:
            workplace = str(row.get("WorkplaceType") or "").strip()
            locations = [f"{workplace}, {primary_cc}" if workplace else primary_cc]
            country = primary_cc
    elif ats == "ukg":
        key = identifier(row.get("Id"))
        url = (
            f"https://{board.token}/{board.wd}/JobBoard/{board.site}/OpportunityDetail?opportunityId={key}"
            if key
            else None
        )
        published = row.get("PostedDate")
        team = str(row.get("JobCategoryName") or "")
        locations = []
        ukg_countries: set[str] = set()
        for loc in as_list(row.get("Locations")):
            if not isinstance(loc, dict):
                continue
            addr = as_object(loc.get("Address"))
            city = str(addr.get("City") or "").strip()
            state_obj = as_object(addr.get("State"))
            state = str(state_obj.get("Code") or state_obj.get("Name") or "").strip()
            country_obj = as_object(addr.get("Country"))
            c_name = str(country_obj.get("Name") or "").strip()
            c_code = str(country_obj.get("Code") or "").strip()
            loc_name = str(loc.get("LocalizedName") or "").strip()
            c_display = c_name or c_code
            parts = [p for p in ((city or loc_name), state, c_display) if p]
            if parts:
                locations.append(", ".join(parts))
            if c_code or c_name:
                ukg_countries.add((c_code or c_name).upper())
        country = next(iter(ukg_countries)) if len(ukg_countries) == 1 else ""
    elif ats == "eightfold":
        pos_url = row.get("positionUrl")
        if not isinstance(pos_url, str) or not pos_url.startswith("/") or pos_url.startswith("//"):
            raise PollError("Eightfold listing without positionUrl")
        url = f"https://{board.token}{pos_url}"
        published = _unix_seconds_to_ms(row.get("postedTs") or row.get("creationTs"))
        team = str(row.get("department") or "")
        raw_locs = [
            loc.strip()
            for loc in (as_list(row.get("standardizedLocations")) or as_list(row.get("locations")))
            if isinstance(loc, str) and loc.strip()
        ]
        if str(row.get("workLocationOption") or "").strip().lower() == "remote":
            if not raw_locs:
                raw_locs = ["Remote"]
            elif all("remote" not in loc.lower() for loc in raw_locs):
                raw_locs = [
                    f"Remote, {loc}" if loc.lower() in {"us", "usa", "united states", "united states of america"} else loc
                    for loc in raw_locs
                ]
        locations = raw_locs
    elif ats == "amazon":
        key = identifier(row.get("id_icims")) or key
        job_path = row.get("job_path")
        if not isinstance(job_path, str) or not job_path.startswith("/") or job_path.startswith("//"):
            raise PollError("Amazon listing without job_path")
        url = f"https://www.amazon.jobs{job_path}"
        published = _parse_month_day_year(row.get("posted_date")) or row.get("posted_date")
        team = " ".join(str(x) for x in (row.get("job_category"), row.get("job_family")) if x)
        parsed_locs: list[str] = []
        amz_countries: set[str] = set()
        for entry in as_list(row.get("locations")):
            if isinstance(entry, str) and entry.strip().startswith("{"):
                try:
                    loc_obj = json.loads(entry)
                except ValueError:
                    continue
                if isinstance(loc_obj, dict):
                    norm = str(loc_obj.get("normalizedLocation") or loc_obj.get("location") or "").strip()
                    if norm:
                        parsed_locs.append(norm)
                    cc = str(loc_obj.get("normalizedCountryCode") or loc_obj.get("countryIso3a") or "").strip()
                    if cc:
                        amz_countries.add(cc.upper())
        if parsed_locs:
            locations = parsed_locs
        else:
            locations = [row.get("normalized_location") or row.get("location")]
        top_cc = str(row.get("country_code") or "").strip().upper()
        if top_cc:
            amz_countries.add(top_cc)
        country = next(iter(amz_countries)) if len(amz_countries) == 1 else ""
    elif ats == "tiktok":
        url = f"https://lifeattiktok.com/search/{key}" if key else None
        published = _unix_seconds_to_ms(row.get("publish_time")) or _tiktok_created_ms(key)
        team = str(as_object(row.get("job_category")).get("en_name") or "")
        locations = []
        tt_countries: set[str] = set()
        city_nodes = [row.get("city_info"), *as_list(row.get("city_list"))]
        for node in city_nodes:
            if not isinstance(node, dict):
                continue
            loc_str, c_name = _tiktok_city_chain(node)
            if loc_str:
                locations.append(loc_str)
            if c_name:
                tt_countries.add(c_name)
        country = next(iter(tt_countries)) if len(tt_countries) == 1 else ""
    else:
        loc_text = row.get("locationsText")
        extra_locs = [loc for loc in as_list(row.get("additionalLocations")) if isinstance(loc, str) and loc.strip()]
        if extra_locs:
            locations = ([loc_text] if isinstance(loc_text, str) and not is_placeholder_location(loc_text) else []) + extra_locs
        else:
            locations = [loc_text]
        published = row.get("postedDate") or parse_workday_posted_on(row.get("postedOn"), observed_at=observed_at)
        path = row.get("externalPath")
        if not isinstance(path, str) or not path.startswith("/job/"):
            raise PollError("Workday listing without externalPath")
        url = f"https://{board.host}/{board.site}{path}"
        slug = path.rstrip("/").rsplit("/", 1)[-1]
        key = extract_workday_req_key(slug, path.removeprefix("/job/"))

    url = canonical_url(url)
    if not key or url is None:
        raise PollError("internship listing without a usable ID or URL")
    locations = list(dict.fromkeys(part.strip() for part in locations if isinstance(part, str) and part.strip()))
    terms = term_values(title)
    return {
        "id": f"{board.key}:{key}",
        "company": board.company,
        "title": title,
        "location": "; ".join(locations),
        "url": url,
        "ats": ats,
        "ats_published_at": timestamp(published),
        "ats_updated_at": timestamp(updated),
        "term_guess": terms[0] if len(terms) == 1 else None,
        "role_family": role(title, team),
        "us_flag": geography(locations, country if isinstance(country, str) else ""),
    }


ROW_KEYS = {
    "greenhouse": "jobs",
    "ashby": "jobs",
    "smartrecruiters": "content",
    "workable": "results",
    "workday": "jobPostings",
    "ukg": "opportunities",
    "amazon": "jobs",
}


def rows_from(ats, payload):
    if ats == "lever":
        rows = payload
    elif ats == "oracle":
        items = as_object(payload).get("items")
        if not isinstance(items, list):
            raise PollError("invalid oracle jobs array")
        if not items:
            return []
        first = items[0]
        if not isinstance(first, dict):
            raise PollError("invalid oracle jobs array")
        rows = first.get("requisitionList")
        if rows is None and first.get("TotalJobsCount") == 0:
            return []
    elif ats == "eightfold":
        rows = as_object(as_object(payload).get("data")).get("positions")
    elif ats == "tiktok":
        obj = as_object(payload)
        if obj.get("code") not in (None, 0):
            raise PollError(f"TikTok error code {obj.get('code')}")
        rows = as_object(obj.get("data")).get("job_post_list")
    else:
        rows = as_object(payload).get(ROW_KEYS[ats])
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise PollError(f"invalid {ats} jobs array")
    return rows


def read_total(payload, key, *, required=True):
    total = payload.get(key)
    if total is None and not required:
        return None
    if type(total) is not int or total < 0:
        raise PollError(f"invalid pagination total ({key})")
    return total


def _keyword_total(ats: str, payload) -> int:
    obj = as_object(payload)
    if ats == "oracle":
        items = as_list(obj.get("items"))
        if not items:
            return 0
        return read_total(as_object(items[0]), "TotalJobsCount")
    if ats == "ukg":
        return read_total(obj, "totalCount")
    if ats == "eightfold":
        return read_total(as_object(obj.get("data")), "count")
    if ats == "amazon":
        return read_total(obj, "hits")
    if ats == "tiktok":
        return read_total(as_object(obj.get("data")), "count")
    raise PollError(f"unsupported pagination ATS {ats}")


def check_page(rows, expected):
    if len(rows) != expected:
        raise PollError(f"incomplete page ({len(rows)} rows, expected {expected})")


async def fetch_rows(board, fetch, *, deep_cursors: dict[str, int] | None = None):
    if board.ats == "workday":
        rows = []
        complete = True
        next_cursors: dict[str, int] = {}
        deep_start = WORKDAY_MAX_PAGES * WORKDAY_LIMIT
        deep_queue: list[tuple[str, dict[str, list[str]], int, int]] = []
        # Phase 1: read the first WORKDAY_MAX_PAGES pages for both searches before any deep sweep,
        # so a rate-limit cooldown during deep sweep can never abort the base window of the second search.
        for search in ("intern", "co-op"):
            applied_facets: dict[str, list[str]] = {}
            unfiltered_truncated = False
            first, page = await fetch(search=search)
            first_total = read_total(page, "total")
            check_page(first, min(first_total, WORKDAY_LIMIT))

            # If Workday truncates results and exposes an explicit intern/student facet, narrow server-side.
            if first_total > deep_start:
                facet_filter = detect_workday_intern_facets(page, first_total)
                if facet_filter:
                    narrowed_first, narrowed_page = await fetch(search=search, applied_facets=facet_filter)
                    narrowed_total = read_total(narrowed_page, "total")
                    check_page(narrowed_first, min(narrowed_total, WORKDAY_LIMIT))
                    if narrowed_total > 0:
                        rows.extend(first)
                        applied_facets = facet_filter
                        first, page = narrowed_first, narrowed_page
                        first_total = narrowed_total
                        unfiltered_truncated = True

            rows.extend(first)
            fetched = len(first)
            reported_total = first_total
            max_total = first_total
            pages = 1
            while fetched < reported_total and pages < WORKDAY_MAX_PAGES:
                offset = pages * WORKDAY_LIMIT
                next_rows, next_payload = await fetch(
                    search=search, offset=offset, applied_facets=applied_facets
                )
                next_total = read_total(next_payload, "total")
                if next_total > 0 and next_total != first_total:
                    complete = False
                    max_total = max(max_total, next_total)
                # Workday totals can change between offsets (or report 0 on offset > 0).
                # A full page covers the window; a shorter page must agree with a reported total.
                expected_sizes = {min(reported_total - offset, WORKDAY_LIMIT)}
                if next_total > 0:
                    expected_sizes.add(min(next_total - offset, WORKDAY_LIMIT))
                    if next_total != reported_total:
                        expected_sizes.add(WORKDAY_LIMIT)
                if not next_rows or len(next_rows) not in expected_sizes:
                    raise PollError(f"incomplete Workday page at offset {offset}")
                rows.extend(next_rows)
                fetched += len(next_rows)
                pages += 1
                if next_total > 0 and next_total != reported_total:
                    reported_total = next_total
                if len(next_rows) < WORKDAY_LIMIT:
                    break

            search_truncated = fetched < max_total or fetched < reported_total
            if search_truncated or unfiltered_truncated:
                complete = False

            if search_truncated and deep_cursors is not None:
                deep_queue.append((search, applied_facets, reported_total, max_total))

        # Phase 2: bounded rotating deep sweep for incomplete boards (concurrency 1 per host).
        for search, applied_facets, reported_total, max_total in deep_queue:
            total_bound = max(reported_total, max_total)
            cur = deep_cursors.get(search) if deep_cursors is not None else None
            if type(cur) is not int or cur < deep_start or cur >= total_bound:
                cur = deep_start
            offset = cur
            deep_pages = 0
            wrapped = False
            while deep_pages < WORKDAY_DEEP_PAGES_PER_RUN and offset < reported_total:
                try:
                    next_rows, next_payload = await fetch(
                        search=search, offset=offset, applied_facets=applied_facets, deep=True
                    )
                except PollError:
                    # Preserve base-window results and resume from this offset next run.
                    break
                next_total = read_total(next_payload, "total")
                if next_total > 0 and next_total != reported_total:
                    reported_total = next_total
                    max_total = max(max_total, next_total)
                if not next_rows:
                    wrapped = True
                    break
                rows.extend(next_rows)
                offset += len(next_rows)
                deep_pages += 1
                if len(next_rows) < WORKDAY_LIMIT or offset >= reported_total:
                    wrapped = True
                    break
            next_cursors[search] = deep_start if (wrapped or offset >= reported_total) else offset

        return rows, complete, next_cursors

    rows, payload = await fetch()
    rows = list(rows)
    complete = True
    if board.ats == "smartrecruiters":
        total = read_total(payload, "totalFound")
        check_page(rows, min(total, SMARTRECRUITERS_LIMIT))
        pages = 1
        for offset in range(SMARTRECRUITERS_LIMIT, total, SMARTRECRUITERS_LIMIT):
            if pages >= SMARTRECRUITERS_MAX_PAGES:
                complete = False
                break
            page, next_payload = await fetch(offset=offset)
            if read_total(next_payload, "totalFound") != total:
                raise PollError("SmartRecruiters pagination total changed")
            check_page(page, min(total - offset, SMARTRECRUITERS_LIMIT))
            rows.extend(page)
            pages += 1
        if len(rows) < total:
            complete = False
    elif board.ats == "workable":
        total = read_total(payload, "total", required=False)
        seen = set()
        pages = 1
        while (cursor := payload.get("nextPage")):
            if pages >= WORKABLE_MAX_PAGES:
                complete = False
                break
            if not isinstance(cursor, str) or cursor in seen:
                raise PollError("invalid or repeated Workable cursor")
            seen.add(cursor)
            page, payload = await fetch(cursor=cursor)
            if not page:
                raise PollError("empty Workable cursor page")
            rows.extend(page)
            pages += 1
        if complete and total is not None:
            check_page(rows, total)
    elif board.ats in {"oracle", "ukg", "amazon", "tiktok"}:
        limits = {
            "oracle": (ORACLE_LIMIT, ORACLE_MAX_PAGES),
            "ukg": (UKG_LIMIT, UKG_MAX_PAGES),
            "amazon": (AMAZON_LIMIT, AMAZON_MAX_PAGES),
            "tiktok": (TIKTOK_LIMIT, TIKTOK_MAX_PAGES),
        }
        limit, max_pages = limits[board.ats]
        total = _keyword_total(board.ats, payload)
        if total and not rows:
            raise PollError(f"incomplete {board.ats} page (0 rows)")
        pages = 1
        for offset in range(limit, total, limit):
            if pages >= max_pages:
                break
            page, _ = await fetch(offset=offset)
            # These searches never close postings, and live totals drift or run one high,
            # so keep what each page returned instead of failing the board.
            rows.extend(page)
            pages += 1
        complete = False
    elif board.ats == "eightfold":
        total = _keyword_total("eightfold", payload)
        if total == 0:
            check_page(rows, 0)
        else:
            if not rows:
                raise PollError("incomplete eightfold page (0 rows)")
            page_size = len(rows)
            offset = page_size
            pages = 1
            while offset < total:
                if pages >= EIGHTFOLD_MAX_PAGES:
                    break
                page, _ = await fetch(offset=offset)
                if not page:
                    break
                rows.extend(page)
                offset += len(page)
                pages += 1
        complete = False
    return rows, complete, {}


async def _poll_workday_sitemap(
    network,
    board: Board,
    statuses: list[int],
    *,
    has_open_postings: bool = False,
) -> tuple[dict[str, dict], int, int]:
    locs = await network.request_sitemap(board.sitemap_url, statuses)
    valid_jobs = 0
    postings: dict[str, dict] = {}
    for loc in locs:
        is_job, posting = provisional_posting_from_sitemap_url(
            board, loc, canonicalize_url=canonical_url
        )
        if is_job:
            valid_jobs += 1
            if posting is not None:
                postings.setdefault(posting["id"], posting)
    if valid_jobs == 0 and has_open_postings:
        raise PollError("empty sitemap for board with open postings")
    return postings, len(locs), len(postings)


async def poll_board(
    network,
    board,
    *,
    deep_cursors: dict[str, int] | None = None,
    observed_at: datetime | None = None,
    has_open_postings: bool = False,
):
    statuses = []
    obs_time = observed_at or datetime.now(timezone.utc)

    async def fetch(*, deep: bool = False, **options):
        payload = await network.request(
            *board.request(**options),
            statuses=statuses,
            deep=deep,
            headers=board.request_headers(),
        )
        return rows_from(board.ats, payload), payload

    postings = {}
    descriptions: dict[str, str] = {}
    error = None
    complete = False
    next_cursors: dict[str, int] = {}
    discovery_path: str | None = None
    sitemap_urls: int | None = None
    sitemap_candidates: int | None = None
    capped_search: str | None = None

    if board.ats == "workday":
        try:
            postings, sitemap_urls, sitemap_candidates = await _poll_workday_sitemap(
                network, board, statuses, has_open_postings=has_open_postings
            )
            complete = True
            discovery_path = "sitemap"
        except PollError:
            postings.clear()
            sitemap_urls = None
            sitemap_candidates = None
            try:
                raw_rows, complete, next_cursors = await fetch_rows(
                    board, fetch, deep_cursors=deep_cursors
                )
                for row in raw_rows:
                    posting = normalize(board, row, observed_at=obs_time)
                    if posting is not None:
                        postings.setdefault(posting["id"], posting)
                discovery_path = "list"
            except PollError as failure:
                postings.clear()
                complete = False
                next_cursors = {}
                error = str(failure)
                discovery_path = "failed"
        else:
            if sitemap_urls == WORKDAY_SITEMAP_CAP and is_workday_capped_search_slot(board, obs_time):
                try:
                    raw_rows, _, next_cursors = await fetch_rows(
                        board, fetch, deep_cursors=deep_cursors
                    )
                    list_postings = {}
                    for row in raw_rows:
                        posting = normalize(board, row, observed_at=obs_time)
                        if posting is not None:
                            list_postings.setdefault(posting["id"], posting)
                    postings = list_postings
                    complete = False
                    discovery_path = "list"
                    capped_search = "ok"
                except PollError:
                    next_cursors = {}
                    capped_search = "failed"
    else:
        try:
            raw_rows, complete, next_cursors = await fetch_rows(board, fetch, deep_cursors=deep_cursors)
            for row in raw_rows:
                posting = normalize(board, row, observed_at=obs_time)
                if posting is not None:
                    pid = posting["id"]
                    if pid not in postings:
                        postings[pid] = posting
                        if board.ats in INLINE_DESCRIPTION_ATS:
                            desc = extract_listing_description(board.ats, row)
                            if desc:
                                descriptions[pid] = desc
        except PollError as failure:
            postings.clear()
            descriptions.clear()
            complete = False
            next_cursors = {}
            error = str(failure)
    result = {
        "board": board.key,
        "ats": board.ats,
        "ok": error is None,
        "complete": bool(complete and error is None),
        "postings": list(postings.values()),
        "error": error,
        "requests": len(statuses),
        "statuses": statuses,
    }
    if descriptions:
        result["descriptions"] = descriptions
    if next_cursors:
        result["deep_cursors"] = next_cursors
    if discovery_path is not None:
        result["discovery_path"] = discovery_path
    if sitemap_urls is not None:
        result["sitemap_urls"] = sitemap_urls
        result["sitemap_candidates"] = sitemap_candidates or 0
    if capped_search is not None:
        result["capped_search"] = capped_search
    return result


DEFAULT_HTTP_HEADERS = {
    "User-Agent": "InternHarness/0.1",
    "Accept": "application/json, text/plain;q=0.9",
    "Accept-Encoding": "gzip",
}


def make_http_client(*, transport=None) -> httpx.AsyncClient:
    if transport is None:
        transport = CookieFreeTransport(
            trust_env=False,
            limits=httpx.Limits(max_connections=64, max_keepalive_connections=32),
        )
    return httpx.AsyncClient(
        transport=transport,
        headers=dict(DEFAULT_HTTP_HEADERS),
        timeout=httpx.Timeout(18, connect=8),
        trust_env=False,
    )


async def poll_boards(
    boards,
    *,
    transport=None,
    client: httpx.AsyncClient | None = None,
    deep_cursors: dict[str, dict[str, int]] | None = None,
    observed_at: datetime | None = None,
    remaining_poll_seconds=None,
    open_boards: set[str] | None = None,
):
    obs_time = observed_at or datetime.now(timezone.utc)
    cursors_by_board = deep_cursors or {}
    open_set = open_boards or set()

    async def _run(active_client: httpx.AsyncClient):
        network = Network(active_client)

        async def poll_one(board):
            return await poll_board(
                network,
                board,
                deep_cursors=cursors_by_board.get(board.key),
                observed_at=obs_time,
                has_open_postings=board.key in open_set,
            )

        if remaining_poll_seconds is None:
            return await asyncio.gather(*(poll_one(board) for board in boards))

        timeout = remaining_poll_seconds()
        if not boards or timeout <= 0:
            return []

        # Start every-run boards before rotating ones while preserving order within each tier.
        ordered = sorted(boards, key=lambda board: getattr(board, "poll", "every") == "rotate")
        # Give each platform its own slots so one slow host cannot starve other platforms.
        platform_slots: dict[str, asyncio.Semaphore] = {}

        def slots_for(ats: str) -> asyncio.Semaphore:
            sem = platform_slots.get(ats)
            if sem is None:
                sem = asyncio.Semaphore(PLATFORM_BOARD_SLOTS.get(ats, DEFAULT_PLATFORM_BOARD_SLOTS))
                platform_slots[ats] = sem
            return sem

        async def poll_if_time(board):
            async with slots_for(getattr(board, "ats", "workday")):
                if remaining_poll_seconds() > 0:
                    return await poll_one(board)
                return None

        tasks = [asyncio.create_task(poll_if_time(board)) for board in ordered]
        try:
            done, _ = await asyncio.wait(tasks, timeout=timeout)
            return [result for task in tasks if task in done and (result := task.result()) is not None]
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    if client is not None:
        return await _run(client)
    async with make_http_client(transport=transport) as owned_client:
        return await _run(owned_client)
