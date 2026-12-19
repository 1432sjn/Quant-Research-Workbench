from pathlib import Path
from tempfile import TemporaryDirectory
import pytest


@pytest.fixture
def tmp_path():
    # Windows sandbox TEMP has a long prefix; content hashes would exceed MAX_PATH.
    root=Path(__file__).resolve().parents[1]/'.runtime/qa'
    root.mkdir(parents=True,exist_ok=True)
    with TemporaryDirectory(prefix='q-',dir=root) as directory:
        yield Path(directory)
