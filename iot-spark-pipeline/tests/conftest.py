import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pytest
from src.pipeline import get_spark_session


@pytest.fixture(scope="session")
def spark():
    session = get_spark_session("test-session")
    yield session
    session.stop()
