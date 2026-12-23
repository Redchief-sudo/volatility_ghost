from pathlib import Path

import pytest

from ai.controller import AIController
from core.config import load_config
from core.constants import RuntimeMode
from core.exceptions import ConfigurationError


def test_ai_controller_fails_closed_without_history():
    decision = AIController().evaluate([100, 101])

    assert decision.signal == "neutral"
    assert decision.strength == 0


def test_ai_controller_exposes_observed_feature_evidence():
    prices = [100 + index for index in range(35)]
    decision = AIController(minimum_confidence=0).evaluate(prices)

    assert decision.signal == "buy"
    assert "features" in decision.metadata
    assert decision.metadata["model_predictions"][0]["evidence"]["short_return"] > 0


def test_load_config_validates_complete_paper_configuration():
    config = load_config(Path("config/settings.yaml"))

    assert config.mode is RuntimeMode.PAPER
    assert config.execution.fee_bps == 10
    assert config.strategy.name == "ai_ensemble"


def test_load_config_rejects_missing_file(tmp_path):
    with pytest.raises(ConfigurationError, match="does not exist"):
        load_config(tmp_path / "missing.yaml")
