"""The Dataproc entry point and scripts."""
import importlib.util
import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("dp_run", ROOT / "scripts" / "dataproc" / "run.py")
run = importlib.util.module_from_spec(spec)
spec.loader.exec_module(run)


def test_run_exports_locations_before_the_module_imports(monkeypatch):
    for k in ("CITYFLOW_LAKE_URI", "CITYFLOW_RAW_URI", "CITYFLOW_EXPORT_URI"):
        monkeypatch.delenv(k, raising=False)
    module, rest = run.configure(["--lake", "hdfs:///user/x/lake", "--raw", "hdfs:///user/x/raw",
                                  "--export", "hdfs:///user/x/exports", "cityflow.ml.forecast",
                                  "--horizons", "1"])
    assert module == "cityflow.ml.forecast" and rest == ["--horizons", "1"]
    assert os.environ["CITYFLOW_LAKE_URI"] == "hdfs:///user/x/lake"
    assert os.environ["CITYFLOW_EXPORT_URI"] == "hdfs:///user/x/exports"


def test_run_only_accepts_cluster_stages():
    with pytest.raises(SystemExit):
        run.configure(["--lake", "a", "--raw", "b", "--export", "c", "os"])
    assert "cityflow.analysis.congestion_did" not in run.ALLOWED  # pandas steps run locally


def test_every_allowed_module_exists():
    for mod in run.ALLOWED:
        assert (ROOT / "src" / Path(*mod.split("."))).with_suffix(".py").exists(), mod


@pytest.mark.parametrize("script", ["env.sh", "check.sh", "stage.sh", "submit.sh", "pull.sh"])
def test_shell_scripts_parse(script):
    subprocess.run(["bash", "-n", str(ROOT / "scripts" / "dataproc" / script)], check=True)


def test_submit_stages_match_entry_point():
    text = (ROOT / "scripts" / "dataproc" / "submit.sh").read_text()
    for mod in run.ALLOWED:
        assert mod in text


def test_spark_submit_detection_uses_the_launcher_gateway(monkeypatch):
    # Under spark-submit the JVM is started first and its port handed to Python;
    # SparkConf() in Python cannot see --master yet, so it must not be used.
    from cityflow import spark_utils
    monkeypatch.delenv("PYSPARK_GATEWAY_PORT", raising=False)
    assert not spark_utils.launched_by_spark_submit()
    monkeypatch.setenv("PYSPARK_GATEWAY_PORT", "45678")
    assert spark_utils.launched_by_spark_submit()
