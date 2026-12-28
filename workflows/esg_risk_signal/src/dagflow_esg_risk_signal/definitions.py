from dagflow_dagster.resources import build_resources
from dagster import Definitions

from dagflow_esg_risk_signal.topology import PIPELINE_CODE  # noqa: F401

ASSETS: list = []
JOBS: list = []
SENSORS: list = []

defs = Definitions(assets=ASSETS, jobs=JOBS, sensors=SENSORS, resources=build_resources())
