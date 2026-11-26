import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.cgroup import CgroupReader  # noqa: E402
from app.config import Settings  # noqa: E402
from app.database import Database  # noqa: E402
from app.service import OomService  # noqa: E402
from scripts.cgroup_ctl import (  # noqa: E402
    create_group,
    recreate_group,
    remove_group,
    set_oom_kill,
)

REL = "ci/build-x"


@pytest.fixture
def paths(tmp_path):
    return {
        "root": str(tmp_path / "cgroups"),
        "db": str(tmp_path / "data" / "oom.db"),
        "evidence": str(tmp_path / "data" / "evidence"),
    }


@pytest.fixture
def settings(paths):
    return Settings(
        cgroup_root=paths["root"],
        db_path=paths["db"],
        evidence_dir=paths["evidence"],
        sample_interval=1.0,
        sampler_enabled=False,
    )


@pytest.fixture
def service(settings):
    db = Database(settings.db_path)
    reader = CgroupReader(settings)
    svc = OomService(settings, db, reader)
    asyncio.run(svc.start())
    try:
        yield svc
    finally:
        asyncio.run(svc.stop())


def run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def _cleanup_group(paths):
    yield
    # 每个测试结束清理样例组，避免残留（忽略已被测试自行删除的情况）
    import shutil

    root = Path(paths["root"])
    if root.exists():
        shutil.rmtree(root, ignore_errors=True)
