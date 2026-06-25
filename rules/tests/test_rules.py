import json
from pathlib import Path
from unittest.mock import MagicMock, patch, call

import pytest
import zen

RULES_DIR = Path(__file__).parent.parent


def _load_jdm(filename: str) -> str:
    return (RULES_DIR / filename).read_text()


def _eval(filename: str, ctx: dict) -> dict:
    engine = zen.ZenEngine()
    decision = engine.create_decision(_load_jdm(filename))
    result = decision.evaluate(ctx)
    return result.get("result", {})


# ── R001: High Activity Saver ─────────────────────────────────────────────────

class TestR001:
    def test_match_both_conditions_met(self):
        result = _eval("R001_high_activity_saver.json", {
            "txn_count_24h": 5,
            "sum_amount_24h": 600_000_000,
        })
        assert result["offer_code"] == "TIET_KIEM_LINH_HOAT"
        assert result["rule_id"] == "R001"

    def test_match_counts_above_threshold(self):
        result = _eval("R001_high_activity_saver.json", {
            "txn_count_24h": 10,
            "sum_amount_24h": 999_000_000,
        })
        assert result["offer_code"] == "TIET_KIEM_LINH_HOAT"

    def test_no_match_count_below(self):
        result = _eval("R001_high_activity_saver.json", {
            "txn_count_24h": 4,
            "sum_amount_24h": 600_000_000,
        })
        assert result == {}

    def test_no_match_amount_below(self):
        result = _eval("R001_high_activity_saver.json", {
            "txn_count_24h": 5,
            "sum_amount_24h": 499_999_999,
        })
        assert result == {}

    def test_no_match_both_below(self):
        result = _eval("R001_high_activity_saver.json", {
            "txn_count_24h": 3,
            "sum_amount_24h": 100_000,
        })
        assert result == {}

    def test_jdm_valid_json(self):
        content = (RULES_DIR / "R001_high_activity_saver.json").read_text()
        parsed = json.loads(content)
        assert "nodes" in parsed
        assert "edges" in parsed


# ── R002: FX Remittance ───────────────────────────────────────────────────────

class TestR002:
    def test_match_high_value_usd(self):
        result = _eval("R002_fx_remittance.json", {
            "is_high_value": True,
            "ccy": "USD",
        })
        assert result["offer_code"] == "FX_REMITTANCE"
        assert result["rule_id"] == "R002"

    def test_no_match_not_high_value(self):
        result = _eval("R002_fx_remittance.json", {
            "is_high_value": False,
            "ccy": "USD",
        })
        assert result == {}

    def test_no_match_not_usd(self):
        result = _eval("R002_fx_remittance.json", {
            "is_high_value": True,
            "ccy": "VND",
        })
        assert result == {}

    def test_no_match_eur(self):
        result = _eval("R002_fx_remittance.json", {
            "is_high_value": True,
            "ccy": "EUR",
        })
        assert result == {}

    def test_jdm_valid_json(self):
        content = (RULES_DIR / "R002_fx_remittance.json").read_text()
        parsed = json.loads(content)
        assert "nodes" in parsed


# ── R003: SME Upsell ─────────────────────────────────────────────────────────

class TestR003:
    def test_match_exactly_10(self):
        result = _eval("R003_sme_upsell.json", {"distinct_credit_customers_24h": 10})
        assert result["offer_code"] == "SME_PAYROLL"
        assert result["rule_id"] == "R003"

    def test_match_above_10(self):
        result = _eval("R003_sme_upsell.json", {"distinct_credit_customers_24h": 25})
        assert result["offer_code"] == "SME_PAYROLL"

    def test_no_match_below_10(self):
        result = _eval("R003_sme_upsell.json", {"distinct_credit_customers_24h": 9})
        assert result == {}

    def test_no_match_zero(self):
        result = _eval("R003_sme_upsell.json", {"distinct_credit_customers_24h": 0})
        assert result == {}

    def test_jdm_valid_json(self):
        content = (RULES_DIR / "R003_sme_upsell.json").read_text()
        parsed = json.loads(content)
        assert "nodes" in parsed


# ── R004: Priority Wealth ─────────────────────────────────────────────────────

class TestR004:
    def test_match_priority_high_avg(self):
        result = _eval("R004_priority_wealth.json", {
            "customer_segment": "PRIORITY",
            "avg_amount_7d": 250_000_000,
        })
        assert result["offer_code"] == "PRIORITY_WEALTH"
        assert result["rule_id"] == "R004"

    def test_no_match_mass_segment(self):
        result = _eval("R004_priority_wealth.json", {
            "customer_segment": "MASS",
            "avg_amount_7d": 250_000_000,
        })
        assert result == {}

    def test_no_match_sme_segment(self):
        result = _eval("R004_priority_wealth.json", {
            "customer_segment": "SME",
            "avg_amount_7d": 250_000_000,
        })
        assert result == {}

    def test_no_match_avg_below_threshold(self):
        result = _eval("R004_priority_wealth.json", {
            "customer_segment": "PRIORITY",
            "avg_amount_7d": 199_999_999,
        })
        assert result == {}

    def test_jdm_valid_json(self):
        content = (RULES_DIR / "R004_priority_wealth.json").read_text()
        parsed = json.loads(content)
        assert "nodes" in parsed


# ── seed_rules ────────────────────────────────────────────────────────────────

class TestSeedRules:
    def _mock_conn(self):
        cur = MagicMock()
        cur.__enter__ = lambda s: s
        cur.__exit__ = MagicMock(return_value=False)
        conn = MagicMock()
        conn.cursor.return_value = cur
        return conn, cur

    def test_seed_inserts_all_4_rules(self):
        from rules.seed_rules import seed_rules
        conn, cur = self._mock_conn()
        seed_rules(conn, RULES_DIR)
        # 2 SQL calls per rule (UPDATE + INSERT) = 8 total
        assert cur.execute.call_count == 8

    def test_seed_commits(self):
        from rules.seed_rules import seed_rules
        conn, cur = self._mock_conn()
        seed_rules(conn, RULES_DIR)
        conn.commit.assert_called_once()

    def test_get_connection_uses_env(self):
        from rules.seed_rules import get_connection
        with patch("rules.seed_rules.psycopg2.connect") as mock_connect:
            mock_connect.return_value = MagicMock()
            get_connection()
            mock_connect.assert_called_once()

    def test_rule_files_has_4_entries(self):
        from rules.seed_rules import RULE_FILES
        assert len(RULE_FILES) == 4

    def test_all_rule_files_exist(self):
        from rules.seed_rules import RULE_FILES
        for rule_set, filename in RULE_FILES.items():
            path = RULES_DIR / filename
            assert path.exists(), f"Missing: {filename}"
