from __future__ import annotations

import base64
import json
import re
from datetime import date
from typing import Any
from urllib.parse import urlencode

from bs4 import BeautifulSoup

from etf_universe.contracts import EtfProfile, EtfSpec, FetchResult, SourceHoldingRow
from etf_universe.normalization import clean_text, parse_date, parse_float, parse_percent_ratio
from etf_universe.profile import merge_profiles, parse_compact_number, parse_profile_date
from etf_universe.providers.base import HTTP_TIMEOUT, build_source_row, request_with_logging


HOLDINGS_PAGE_URL = (
    "https://www.schwab.wallst.com/schwab/Prospect/research/etfs/schwabETF/index.asp"
    "?type=holdings&symbol={symbol}"
)
SUMMARY_PAGE_URL = "https://www.schwab.wallst.com/Prospect/Research/etfs/summary.asp?symbol={symbol}"
MODULE_API_URL = (
    "https://www.schwab.wallst.com/schwab/Prospect/research/resources/server/Module/"
    "SchwabETF.ModuleAPI.asp"
)
MODULE_NAME = "schwabETFHoldingsTable"
PAGE_SIZE = 500
MAX_PAGES = 20

_WSOD_ISSUE = re.compile(r"gSymbolWSODIssue\s*=\s*'([^']+)'")
_HOLDINGS_AS_OF = re.compile(r"gHoldingsAsOfDate\s*=\s*'([^']+)'")
_API_RETURN = re.compile(r"this\.apiReturn\s*=\s*(\{.*\})\s*;?\s*\Z", re.DOTALL)


def holdings_page_url(symbol: str) -> str:
    return HOLDINGS_PAGE_URL.format(symbol=symbol)


def summary_page_url(symbol: str) -> str:
    return SUMMARY_PAGE_URL.format(symbol=symbol)


def parse_holdings_page(html_text: str) -> tuple[str, date, str | None]:
    wsod_match = _WSOD_ISSUE.search(html_text)
    as_of_match = _HOLDINGS_AS_OF.search(html_text)
    if wsod_match is None or as_of_match is None:
        raise ValueError("Schwab holdings page is missing the issue id or as-of date")

    soup = BeautifulSoup(html_text, "html.parser")
    return wsod_match.group(1), parse_date(as_of_match.group(1)), _heading_name(soup.find("h2"))


def module_request_body(symbol: str, wsod_issue: str, *, page: int, num_rows: int) -> str:
    payload = {
        "module": MODULE_NAME,
        "moduleArgs": {
            "symbol": symbol,
            "wsodissue": wsod_issue,
            "sortDir": "desc",
            "sortBy": "PctNetAssets",
            "page": page,
            "numRows": num_rows,
        },
    }
    raw = json.dumps(payload, separators=(",", ":"))
    encoded = "B64ENC" + base64.b64encode(raw.encode()).decode()
    return urlencode(
        {
            "inputs": encoded,
            "..contenttype..": "text/javascript",
            "..requester..": "ContentBuffer",
        }
    )


def parse_holdings_module(text: str) -> tuple[list[SourceHoldingRow], int | None]:
    match = _API_RETURN.search(text.strip())
    if match is None:
        raise ValueError("Schwab holdings module returned an unexpected payload")

    payload = json.loads(match.group(1))
    module = payload.get("module")
    if not isinstance(module, dict):
        raise ValueError("Schwab holdings module returned no module")

    if _has_unavailable_notice(module):
        raise ValueError("Schwab holdings module has no holdings table")

    body = _find_tbody(module)
    if body is None:
        raise ValueError("Schwab holdings module has no holdings table")

    records: list[SourceHoldingRow] = []
    for node in body:
        if not isinstance(node, dict) or node.get("t") != "tr":
            continue
        symbol, name, weight = _row_fields(node)
        if clean_text(symbol) is None and clean_text(name) is None:
            continue
        records.append(
            build_source_row(
                constituent_symbol=symbol,
                constituent_name=name,
                weight=weight,
                asset_class="Equity",
            )
        )

    if not records:
        raise ValueError("Schwab holdings module returned no holding rows")

    return records, _find_total(module)


def parse_summary_profile(html_text: str, source_url: str) -> EtfProfile:
    soup = BeautifulSoup(html_text, "html.parser")
    facts = _summary_facts(soup)
    heading = soup.find("h2")
    fund_name = _heading_name(heading)
    exchange = None
    if heading is not None:
        exchange_node = heading.select_one(".exchange")
        if exchange_node is not None:
            exchange = clean_text(exchange_node.get_text(" ", strip=True))

    profile_as_of = None
    profile_table = soup.find(id="FundProfileTable")
    if profile_table is not None:
        label = profile_table.select_one(".subLabel")
        if label is not None:
            profile_as_of = parse_profile_date(label.get_text(" ", strip=True))

    return EtfProfile(
        fundName=fund_name,
        exchange=exchange,
        assetClass="Equity",
        fundType=clean_text(facts.get("Fund Type")),
        inceptionDate=parse_profile_date(facts.get("Inception")),
        expenseRatio=parse_float(facts.get("Gross Expense Ratio")),
        netExpenseRatio=parse_float(facts.get("Net Expense Ratio")),
        assetsUnderManagement=parse_compact_number(facts.get("Total Assets")),
        distributionYield=parse_percent_ratio(facts.get("Distribution Yield")),
        secYield30Day=parse_float(facts.get("SEC Yield")),
        profileAsOfDate=profile_as_of,
        profileSourceUrl=source_url,
    )


def fetch_schwab(spec: EtfSpec, session) -> FetchResult:  # noqa: ANN001
    page_url = holdings_page_url(spec.symbol)
    page_response = request_with_logging(session, "GET", page_url, timeout=HTTP_TIMEOUT)
    page_response.raise_for_status()
    wsod_issue, as_of_date, fund_name = parse_holdings_page(page_response.text)
    rows = _fetch_all_rows(session, spec.symbol, wsod_issue, referer=page_url)

    result = FetchResult(
        as_of_date=as_of_date,
        source_url=page_url,
        source_format="json",
        rows=rows,
        profile=EtfProfile(
            fundName=fund_name,
            assetClass="Equity",
            fundType="ETF",
            profileAsOfDate=as_of_date.isoformat(),
            profileSourceUrl=page_url,
        ),
    )

    try:
        profile_url = summary_page_url(spec.symbol)
        profile_response = request_with_logging(session, "GET", profile_url, timeout=HTTP_TIMEOUT)
        profile_response.raise_for_status()
        profile = parse_summary_profile(profile_response.text, profile_url)
    except Exception:
        return result

    return FetchResult(
        as_of_date=result.as_of_date,
        source_url=result.source_url,
        source_format=result.source_format,
        rows=result.rows,
        profile=merge_profiles(profile, result.profile),
    )


def _fetch_all_rows(session, symbol: str, wsod_issue: str, *, referer: str) -> list[SourceHoldingRow]:
    rows: list[SourceHoldingRow] = []
    seen: set[tuple[str | None, str | None]] = set()
    total: int | None = None

    for page in range(1, MAX_PAGES + 1):
        response = request_with_logging(
            session,
            "POST",
            MODULE_API_URL,
            timeout=HTTP_TIMEOUT,
            data=module_request_body(symbol, wsod_issue, page=page, num_rows=PAGE_SIZE),
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Referer": referer,
            },
        )
        response.raise_for_status()
        page_rows, page_total = parse_holdings_module(response.text)
        if page_total is not None:
            total = page_total

        fresh = [row for row in page_rows if _row_key(row) not in seen]
        if not fresh:
            break
        seen.update(_row_key(row) for row in fresh)
        rows.extend(fresh)
        if total is not None and len(rows) >= total:
            break
        if len(page_rows) < PAGE_SIZE:
            break
    else:
        raise ValueError(f"Schwab holdings for {symbol} exceeded {MAX_PAGES} pages")

    if not rows:
        raise ValueError(f"Schwab holdings for {symbol} returned no rows")
    return rows


def _row_key(row: SourceHoldingRow) -> tuple[str | None, str | None]:
    return (row.constituent_symbol, row.constituent_name)


def _heading_name(heading) -> str | None:  # noqa: ANN001
    if heading is None:
        return None
    for child in heading.contents:
        if getattr(child, "name", None):
            continue
        text = clean_text(child)
        if text:
            return text
    return None


def _summary_facts(soup: BeautifulSoup) -> dict[str, str]:
    facts: dict[str, str] = {}
    for row in soup.find_all("tr"):
        cells = [cell for cell in row.find_all(["th", "td"], recursive=False)]
        index = 0
        while index + 1 < len(cells):
            header, value_cell = cells[index], cells[index + 1]
            if header.name != "th" or value_cell.name != "td":
                index += 1
                continue
            label = _header_label(header)
            value = clean_text(value_cell.get_text(" ", strip=True))
            if label and value and label not in facts:
                facts[label] = value
            index += 2
    return facts


def _header_label(header) -> str | None:  # noqa: ANN001
    for hopup in header.select(".generalHopup, .sprHelp"):
        hopup.decompose()
    text = clean_text(header.get_text(" ", strip=True))
    if text is None:
        return None
    for suffix in (" TTM", " (30 Day)"):
        if text.endswith(suffix):
            return text[: -len(suffix)]
    return text


def _row_fields(row: dict[str, Any]) -> tuple[Any, Any, Any]:
    symbol = None
    name = None
    weight = None
    for cell in row.get("c") or []:
        if not isinstance(cell, dict) or cell.get("t") != "td":
            continue
        classes = str((cell.get("a") or {}).get("class") or "").split()
        raw = (cell.get("a") or {}).get("tsraw")
        if "symbol" in classes:
            symbol = raw
        elif "description" in classes:
            name = raw
        elif weight is None and "data" in classes:
            weight = raw
    return symbol, name, weight


def _find_tbody(node: Any) -> list[Any] | None:
    if isinstance(node, dict):
        attrs = node.get("a") or {}
        if node.get("t") == "tbody" and attrs.get("id") == "tthHoldingsTbody":
            children = node.get("c")
            return children if isinstance(children, list) else []
        return _find_tbody(node.get("c"))
    if isinstance(node, list):
        for child in node:
            found = _find_tbody(child)
            if found is not None:
                return found
    return None


def _find_total(node: Any) -> int | None:
    if isinstance(node, list):
        for index, item in enumerate(node):
            if item == "of":
                for candidate in node[index + 1 :]:
                    if candidate == "&nbsp;":
                        continue
                    if isinstance(candidate, int):
                        return candidate
                    if isinstance(candidate, str) and candidate.isdigit():
                        return int(candidate)
                    break
            found = _find_total(item)
            if found is not None:
                return found
    elif isinstance(node, dict):
        return _find_total(node.get("c"))
    return None


def _has_unavailable_notice(node: Any) -> bool:
    if isinstance(node, dict):
        attrs = node.get("a") or {}
        if attrs.get("class") == "noInfoAvail":
            return True
        return _has_unavailable_notice(node.get("c"))
    if isinstance(node, list):
        return any(_has_unavailable_notice(child) for child in node)
    return False
