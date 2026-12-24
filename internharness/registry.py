"""Load verified boards and one ranked Workday site per discovered tenant."""

import csv
import hashlib
import re
import time
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path

ATS = (
    "greenhouse",
    "lever",
    "ashby",
    "smartrecruiters",
    "workable",
    "workday",
    "oracle",
    "ukg",
    "eightfold",
    "amazon",
    "tiktok",
)
POLL_TIERS = ("every", "rotate")
ROTATE_SLOTS = 6
ROTATE_SLOT_SECONDS = 1800
BOARD_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
WORKDAY_TENANT = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]*")
WORKDAY_CLUSTER = re.compile(r"wd[0-9]+")
_DNS_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
ORACLE_HOST = re.compile(rf"(?:{_DNS_LABEL}\.)+oraclecloud\.com")
UKG_HOST = re.compile(rf"(?:recruiting[a-z0-9-]*\.ultipro\.com|{_DNS_LABEL}\.rec\.pro\.ukg\.net)")
UKG_GUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
EIGHTFOLD_HOST = re.compile(rf"(?:{_DNS_LABEL}\.)+eightfold\.ai")
EIGHTFOLD_CUSTOM_HOSTS = frozenset({
    "apply.careers.microsoft.com",
    "explore.jobs.netflix.net",
})
AMAZON_TOKEN = "amazon.jobs"
TIKTOK_TOKEN = "lifeattiktok.com"
_WORKDAY_SHORT_SUFFIX_RE = re.compile(r"^(?:\d+|[A-Za-z]\d?)$")
CSV_FIELDS = {"company", "ats", "token/tenant+site", "source", "verified_ok"}


def extract_workday_req_key(slug: str, fallback: str) -> str:
    """Extract a stable requisition key from a Workday externalPath slug without collapsing _1 suffixes."""
    if "_" not in slug:
        return fallback
    parts = slug.split("_")
    last = parts[-1]
    if (
        len(parts) >= 3
        and len(last) <= 3
        and _WORKDAY_SHORT_SUFFIX_RE.fullmatch(last)
        and re.search(r"\d", parts[-2])
    ):
        return f"{parts[-2]}_{last}"
    return last

# All 32 tenants tied for the highest observed internship count (20) in the spike.
# That count was bounded by the spike's single Workday results page.
PRIORITY_WORKDAY = frozenset("""
    adobe alliance amat analogdevices avav axos bloomenergy cadence copart
    entegris eversource gaig generalmotors globalfoundries hitachi hntb hpe
    intel interdigital kla menasha nvidia parsons pg philips plexus rb
    rockwellautomation selinc thales valeo wattswater
""".split())


@dataclass(frozen=True)
class Board:
    company: str
    ats: str
    token: str
    wd: str = ""
    site: str = ""
    priority: bool = False
    poll: str = "every"
    extra_site: bool = False

    @property
    def key(self) -> str:
        parts = (part.lower() for part in (self.token, self.wd, self.site) if part)
        return f"{self.ats}:{'/'.join(parts)}"

    @property
    def host(self) -> str:
        return f"{self.token}.{self.wd}.myworkdayjobs.com"

    @property
    def cxs(self) -> str:
        return f"https://{self.host}/wday/cxs/{self.token}/{self.site}"

    @property
    def sitemap_url(self) -> str:
        return f"https://{self.host}/{self.site}/siteMap.xml"

    def request_headers(self) -> dict[str, str] | None:
        if self.ats == "tiktok":
            return {"website-path": "tiktok"}
        return None

    def request(
        self,
        offset: int = 0,
        search: str = "intern",
        cursor: str | None = None,
        applied_facets: dict | None = None,
    ):
        token = self.token
        if self.ats == "workday":
            return "POST", f"{self.cxs}/jobs", {
                "appliedFacets": dict(applied_facets) if applied_facets else {},
                "limit": 20,
                "offset": offset,
                "searchText": search,
            }
        if self.ats == "workable":
            body = {"query": ""}
            if cursor is not None:
                body["token"] = cursor
            return "POST", f"https://apply.workable.com/api/v3/accounts/{token}/jobs", body
        if self.ats == "oracle":
            url = (
                f"https://{token}/hcmRestApi/resources/latest/recruitingCEJobRequisitions"
                f"?onlyData=true&expand=requisitionList.secondaryLocations"
                f"&finder=findReqs;siteNumber={self.site},limit=25,offset={offset},"
                f'keyword="intern",sortBy=POSTING_DATES_DESC'
            )
            return "GET", url, None
        if self.ats == "ukg":
            url = f"https://{token}/{self.wd}/JobBoard/{self.site}/JobBoardView/LoadSearchResults"
            body = {
                "opportunitySearch": {
                    "Top": 50,
                    "Skip": offset,
                    "QueryString": "intern",
                    "OrderBy": [
                        {
                            "Value": "postedDateDesc",
                            "PropertyName": "PostedDate",
                            "Ascending": False,
                        }
                    ],
                    "Filters": [],
                }
            }
            return "POST", url, body
        if self.ats == "eightfold":
            url = (
                f"https://{token}/api/pcsx/search"
                f"?domain={self.site}&query=intern&location=United%20States&start={offset}"
            )
            return "GET", url, None
        if self.ats == "amazon":
            url = (
                "https://www.amazon.jobs/en/search.json"
                f"?base_query=intern&country=USA&result_limit=100&offset={offset}&sort=recent"
            )
            return "GET", url, None
        if self.ats == "tiktok":
            url = "https://api.lifeattiktok.com/api/v1/public/supplier/search/job/posts"
            body = {
                "recruitment_id_list": ["202"],
                "job_category_id_list": [],
                "subject_id_list": [],
                "location_code_list": [],
                "keyword": "intern",
                "limit": 100,
                "offset": offset,
            }
            return "POST", url, body

        lever_host = "api.eu.lever.co" if self.wd == "eu" else "api.lever.co"
        urls = {
            "greenhouse": f"https://boards-api.greenhouse.io/v1/boards/{token}/jobs",
            "lever": f"https://{lever_host}/v0/postings/{token}?mode=json",
            "ashby": f"https://api.ashbyhq.com/posting-api/job-board/{token}",
            "smartrecruiters": (
                f"https://api.smartrecruiters.com/v1/companies/{token}/postings"
                f"?limit=100&offset={offset}"
            ),
        }
        return "GET", urls[self.ats], None


def parse_board(
    company: str,
    ats: str,
    identifier: str,
    *,
    poll: str = "every",
    extra_site: bool = False,
) -> Board:
    if ats not in ATS:
        raise ValueError(f"unsupported ATS {ats!r}")
    parts = identifier.split("/")
    if ats == "workday":
        if (len(parts) != 3 or not WORKDAY_TENANT.fullmatch(parts[0])
                or not WORKDAY_CLUSTER.fullmatch(parts[1]) or not BOARD_TOKEN.fullmatch(parts[2])):
            raise ValueError(f"invalid Workday endpoint {identifier!r}")
        token, cluster, site = parts
        return Board(
            company, ats, token, cluster, site,
            token.lower() in PRIORITY_WORKDAY,
            extra_site=extra_site,
        )
    if poll not in POLL_TIERS:
        raise ValueError(f"invalid poll tier {poll!r}")
    if ats == "oracle":
        if len(parts) != 2:
            raise ValueError(f"invalid oracle endpoint {identifier!r}")
        host, site = parts[0].lower(), parts[1]
        if not ORACLE_HOST.fullmatch(host) or not BOARD_TOKEN.fullmatch(site):
            raise ValueError(f"invalid oracle endpoint {identifier!r}")
        return Board(company, ats, host, "", site, poll=poll)
    if ats == "ukg":
        if len(parts) != 3:
            raise ValueError(f"invalid ukg endpoint {identifier!r}")
        host, tenant, guid = parts[0].lower(), parts[1], parts[2]
        if (
            not UKG_HOST.fullmatch(host)
            or not BOARD_TOKEN.fullmatch(tenant)
            or not UKG_GUID.fullmatch(guid)
        ):
            raise ValueError(f"invalid ukg endpoint {identifier!r}")
        return Board(company, ats, host, tenant, guid.lower(), poll=poll)
    if ats == "eightfold":
        if len(parts) != 2:
            raise ValueError(f"invalid eightfold endpoint {identifier!r}")
        host, domain = parts[0].lower(), parts[1]
        host_ok = host in EIGHTFOLD_CUSTOM_HOSTS or bool(EIGHTFOLD_HOST.fullmatch(host))
        if not host_ok or not BOARD_TOKEN.fullmatch(domain) or ".." in domain:
            raise ValueError(f"invalid eightfold endpoint {identifier!r}")
        return Board(company, ats, host, "", domain, poll=poll)
    if ats == "amazon":
        if identifier != AMAZON_TOKEN:
            raise ValueError(f"invalid amazon endpoint {identifier!r}")
        return Board(company, ats, AMAZON_TOKEN, poll=poll)
    if ats == "tiktok":
        if identifier != TIKTOK_TOKEN:
            raise ValueError(f"invalid tiktok endpoint {identifier!r}")
        return Board(company, ats, TIKTOK_TOKEN, poll=poll)
    if not BOARD_TOKEN.fullmatch(parts[0]) or not (
        len(parts) == 1 or ats == "lever" and len(parts) == 2 and parts[1] == "eu"
    ):
        raise ValueError(f"invalid {ats} endpoint {identifier!r}")
    return Board(company, ats, *parts, poll=poll)


def load_registry(path: str | Path | None = None) -> list[Board]:
    """Use the bundled CSV by default, with support for a custom local registry."""
    source = files("internharness").joinpath("boards.csv") if path is None else Path(path)
    boards: dict[str, Board] = {}
    workday: dict[str, tuple[tuple, Board]] = {}
    extra_workday: dict[str, Board] = {}
    with source.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.DictReader(stream)
        fieldnames = rows.fieldnames or ()
        if not CSV_FIELDS.issubset(fieldnames):
            raise ValueError("invalid board registry columns")
        has_poll = "poll" in fieldnames
        for row in rows:
            if None in row or any(row[key] is None for key in CSV_FIELDS) or (has_poll and row["poll"] is None):
                raise ValueError(f"invalid board registry row {rows.line_num}")
            company, ats = row["company"].strip(), row["ats"].strip().lower()
            verified = row["verified_ok"].strip().lower()
            raw_poll = row["poll"].strip().lower() if has_poll else ""
            if (
                not company
                or ats not in ATS
                or verified not in {"", "true", "false"}
                or raw_poll not in {"", *POLL_TIERS}
            ):
                raise ValueError(f"invalid board registry row {rows.line_num}")
            poll_tier = "every" if ats == "workday" or not raw_poll else raw_poll
            sources = set(filter(None, (tag.strip() for tag in row["source"].split("|"))))
            is_extra = ats == "workday" and "extra_site" in sources
            board = parse_board(
                company, ats, row["token/tenant+site"].strip(), poll=poll_tier, extra_site=is_extra
            )
            if ats != "workday":
                if verified == "true":
                    boards.setdefault(board.key, board)
                continue

            if is_extra:
                if verified == "true":
                    extra_workday.setdefault(board.key, board)
                continue

            # Match the spike's source preference when the tenant has no verified site.
            public_listing = any(source not in {"boards_full", "harvested", "curated"} for source in sources)
            rank = ({"true": 0, "": 1, "false": 2}[verified],
                    not public_listing, "curated" not in sources, -len(sources), board.key)
            tenant = board.token.lower()
            if tenant not in workday or rank < workday[tenant][0]:
                workday[tenant] = rank, board
    boards.update((board.key, board) for _, board in workday.values())
    for key, extra_board in extra_workday.items():
        boards.setdefault(key, extra_board)
    return sorted(boards.values(), key=lambda board: (not board.priority, board.key))


def shard_index(board: Board, total: int) -> int:
    """Assign by SHA-256, so moving a Workday tenant to a new site preserves its shard."""
    if total < 1:
        raise ValueError("shard count must be positive")
    identity = board.token.lower() if board.ats == "workday" else board.key
    return int.from_bytes(hashlib.sha256(identity.encode()).digest(), "big") % total


def rotate_slot(board: Board, slots: int = ROTATE_SLOTS) -> int:
    """Assign rotating boards deterministically across slots by SHA-256 of Board.key."""
    if slots < 1:
        raise ValueError("rotate slot count must be positive")
    return int.from_bytes(hashlib.sha256(board.key.encode()).digest(), "big") % slots


def select_boards(
    boards: list[Board],
    *,
    providers: list[str] | None = None,
    shard: int = 0,
    total: int = 1,
    rotate: bool = False,
    now_epoch: float | None = None,
) -> list[Board]:
    if not 0 <= shard < total:
        raise ValueError("shards are zero-based and require 0 <= --shard < --of")
    slot = None
    if rotate:
        epoch = time.time() if now_epoch is None else now_epoch
        slot = int(epoch // ROTATE_SLOT_SECONDS) % ROTATE_SLOTS
    return [
        board for board in boards
        if (providers is None or board.ats in providers)
        and shard_index(board, total) == shard
        and (
            not rotate
            or board.ats == "workday"
            or board.poll != "rotate"
            or rotate_slot(board, ROTATE_SLOTS) == slot
        )
    ]
