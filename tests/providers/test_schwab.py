from __future__ import annotations

import json
from typing import Any

import pytest

from etf_universe.contracts import EtfSpec
from etf_universe.providers.schwab import (
    fetch_schwab,
    holdings_page_url,
    parse_holdings_module,
    parse_holdings_page,
    parse_summary_profile,
    summary_page_url,
)


class FakeResponse:
    def __init__(self, text: str, url: str) -> None:
        self.text = text
        self.content = text.encode()
        self.status_code = 200
        self.url = url

    def raise_for_status(self) -> None:
        return None


class FakeSession:
    def __init__(self, responses: list[FakeResponse]) -> None:
        self.responses = responses
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({"method": method, "url": url, **kwargs})
        return self.responses.pop(0)


HOLDINGS_HTML = """
<h2>Schwab U.S. Large-Cap Growth ETF <span class="ticker">SCHG</span></h2>
<script>
var gSymbolWSODIssue = '21663702';
var gHoldingsAsOfDate = '11/25/2026';
</script>
"""

SUMMARY_HTML = """
<h2>Schwab U.S. Large-Cap Growth ETF <span class="ticker">SCHG</span>:<span class="exchange">NYSE Arca </span></h2>
<table>
  <tr>
    <th>Distribution Yield <span>TTM</span><div class="generalHopup">x 100%</div></th>
    <td>0.40%</td>
  </tr>
  <tr><th>SEC Yield <span>(30 Day)</span></th><td>0.35%</td></tr>
</table>
<div id="FundProfileTable">
  <table>
    <thead><tr><td>Fund Profile<span class="subLabel"> as of 10/31/2026</span></td></tr></thead>
    <tbody>
      <tr><th>Fund Type</th><td>Exchange Traded Fund</td><th>Total Assets</th><td>$61.7B</td></tr>
      <tr><th>Inception</th><td>12/11/2009</td><th>Gross Expense Ratio</th><td>0.04%</td></tr>
      <tr><th>Net Expense Ratio</th><td>0.04%</td></tr>
    </tbody>
  </table>
</div>
"""


def _module_payload(rows: list[dict[str, Any]], total: int) -> str:
    body = []
    for row in rows:
        body.append(
            {
                "t": "tr",
                "a": {},
                "c": [
                    {"t": "td", "a": {"class": "symbol firstColumn", "tsraw": row["symbol"]}, "c": [row["symbol"]]},
                    {"t": "td", "a": {"class": "description", "tsraw": row["name"]}, "c": [row["name"]]},
                    {"t": "td", "a": {"class": "data", "tsraw": row["weight"]}, "c": [f"{row['weight']}%"]},
                ],
            }
        )
    payload = {
        "module": {
            "t": "div",
            "c": [
                {
                    "t": "table",
                    "c": [
                        {"t": "thead", "c": []},
                        {"t": "tbody", "a": {"id": "tthHoldingsTbody"}, "c": body},
                    ],
                },
                {"t": "div", "c": ["of", "&nbsp;", total, "&nbsp;", "matches"]},
            ],
        },
        "multiviewArgs": False,
    }
    return f"this.apiReturn = {json.dumps(payload)};"


def test_parse_holdings_page_reads_issue_and_as_of_date() -> None:
    issue, as_of, fund_name = parse_holdings_page(HOLDINGS_HTML)

    assert issue == "21663702"
    assert as_of.isoformat() == "2026-11-25"
    assert fund_name == "Schwab U.S. Large-Cap Growth ETF"


def test_parse_holdings_module_reads_weight_from_the_first_data_cell() -> None:
    text = _module_payload(
        [
            {"symbol": "AAPL", "name": "Apple Inc", "weight": 13.26},
            {"symbol": "BRK/B", "name": "Berkshire Hathaway Inc", "weight": 0},
        ],
        total=2,
    )

    rows, total = parse_holdings_module(text)

    assert total == 2
    assert [(row.constituent_symbol, row.constituent_name, row.weight) for row in rows] == [
        ("AAPL", "Apple Inc", 13.26),
        ("BRK/B", "Berkshire Hathaway Inc", 0.0),
    ]


def test_parse_holdings_module_rejects_an_unavailable_fund() -> None:
    payload = {
        "module": {
            "t": "div",
            "c": [{"t": "p", "a": {"class": "noInfoAvail"}, "c": ["Holdings information is not available"]}],
        }
    }

    with pytest.raises(ValueError, match="no holdings table"):
        parse_holdings_module(f"this.apiReturn = {json.dumps(payload)};")


def test_parse_summary_profile_keeps_distribution_yield_out_of_the_tooltip() -> None:
    profile = parse_summary_profile(SUMMARY_HTML, summary_page_url("SCHG"))

    assert profile.fundName == "Schwab U.S. Large-Cap Growth ETF"
    assert profile.exchange == "NYSE Arca"
    assert profile.assetClass == "Equity"
    assert profile.inceptionDate == "2009-12-11"
    assert profile.expenseRatio == 0.04
    assert profile.netExpenseRatio == 0.04
    assert profile.assetsUnderManagement == 61_700_000_000
    assert profile.distributionYield == 0.004
    assert profile.secYield30Day == 0.35
    assert profile.profileAsOfDate == "2026-10-31"


def test_fetch_schwab_merges_holdings_and_summary() -> None:
    symbol = "SCHG"
    session = FakeSession(
        [
            FakeResponse(HOLDINGS_HTML, holdings_page_url(symbol)),
            FakeResponse(
                _module_payload([{"symbol": "AAPL", "name": "Apple Inc", "weight": 13.26}], total=1),
                "https://www.schwab.wallst.com/module",
            ),
            FakeResponse(SUMMARY_HTML, summary_page_url(symbol)),
        ]
    )
    spec = EtfSpec(symbol, "Layer 0", "Schwab", "schwab", holdings_page_url(symbol))

    result = fetch_schwab(spec, session)

    assert [call["method"] for call in session.calls] == ["GET", "POST", "GET"]
    assert session.calls[1]["url"].endswith("SchwabETF.ModuleAPI.asp")
    assert result.as_of_date.isoformat() == "2026-11-25"
    assert result.source_url == holdings_page_url(symbol)
    assert [row.constituent_symbol for row in result.rows] == ["AAPL"]
    assert result.profile.fundName == "Schwab U.S. Large-Cap Growth ETF"
    assert result.profile.distributionYield == 0.004
    assert result.profile.expenseRatio == 0.04
    assert result.profile.profileSourceUrl == summary_page_url(symbol)
