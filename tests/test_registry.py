from etf_universe.registry import ETF_SPECS, list_supported_symbols, parse_symbols_arg


def test_list_supported_symbols_is_sorted() -> None:
    assert list_supported_symbols() == sorted(ETF_SPECS)


def test_parse_symbols_arg_normalizes_order_and_dedupes() -> None:
    assert parse_symbols_arg(" qqq , spy, qqq ") == ["QQQ", "SPY"]


def test_soxx_is_registered_as_ishares_layer_2_etf() -> None:
    spec = ETF_SPECS["SOXX"]
    assert spec.group == "Layer 2"
    assert spec.issuer == "iShares"
    assert spec.provider == "ishares"
    assert spec.source_url.startswith("https://")


def test_vti_and_iwc_are_registered_as_layer_0_etfs() -> None:
    vti = ETF_SPECS["VTI"]
    assert vti.group == "Layer 0"
    assert vti.issuer == "Vanguard"
    assert vti.provider == "vanguard"
    assert vti.source_url == "https://investor.vanguard.com/investment-products/etfs/profile/vti"

    iwc = ETF_SPECS["IWC"]
    assert iwc.group == "Layer 0"
    assert iwc.issuer == "iShares"
    assert iwc.provider == "ishares"
    assert iwc.source_url == (
        "https://www.ishares.com/us/products/239716/ishares-microcap-etf/"
        "1467271812596.ajax?fileType=csv"
    )


def test_schwab_equity_etfs_are_registered() -> None:
    for symbol in ("SCHD", "SCHG"):
        spec = ETF_SPECS[symbol]
        assert spec.group == "Layer 0"
        assert spec.issuer == "Schwab"
        assert spec.provider == "schwab"
        assert spec.source_url == (
            "https://www.schwab.wallst.com/schwab/Prospect/research/etfs/"
            f"schwabETF/index.asp?type=holdings&symbol={symbol}"
        )


def test_spmo_is_registered_as_invesco_breadth_etf() -> None:
    spec = ETF_SPECS["SPMO"]
    assert spec.group == "Breadth"
    assert spec.issuer == "Invesco"
    assert spec.provider == "invesco"
    assert spec.source_url == (
        "https://www.invesco.com/us/en/financial-products/etfs/invesco-sp-500-momentum-etf.html"
    )
