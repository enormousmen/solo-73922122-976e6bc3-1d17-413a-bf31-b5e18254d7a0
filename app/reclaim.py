"""cgroup v2 ``memory.reclaim`` 写入层。

与读取层一样，**只认 cgroup 身份，不认路径字符串**。回收请求必须写到构建
开工时登记的“原组”。为了堵住“检查后、打开前同路径换组”的窗口，写入时：

1. 先打开组目录得到 ``dirfd`` 并 ``fstat``/读取代际标识，核对 cgroup_id；
2. 随后用 ``openat(dirfd, "memory.reclaim", ...)`` 在**被 fd 固定的旧目录**
   内打开控制文件——即使原路径在此期间被删除并重建为新组，也不可能写到新组。

阻塞式文件 IO 由服务层通过 ``asyncio.to_thread`` 调用，因此写入再慢也不会
卡住事件循环，退出通知与 OOM 采样照常处理。

内核在无法回收满目标量时可能让 write 返回 ``EAGAIN``（errno 11）：这不是
“什么都没发生”，而是“未达目标、可能已释放部分内存”，由服务层转成对应状态。

本地普通目录模拟 cgroup 时沿用 ``.cgroup_id`` 代际文件；另有两个**仅模拟用**
的钩子文件（真实 cgroup 中不存在，不会生效为特殊语义）：

- ``.reclaim_eagain``：存在时让写入以 EAGAIN 失败，模拟内核回收未达目标；
- ``.reclaim_delay``：内容为秒数，写入前在工作线程内 sleep，模拟慢回收。
"""

from __future__ import annotations

import errno
import os
import time
from dataclasses import dataclass
from pathlib import Path

from .cgroup import SIM_ID_FILE, CgroupReader
from .config import Settings


class CgroupGenerationMismatchError(OSError):
    """写入前的最后一刻发现路径上的组已不是原组（代际/cgroup ID 不同）。"""

    def __init__(self, path: str, expected_id: int, actual_id: int):
        super().__init__(
            f"拒绝写入 memory.reclaim：{path} 的当前 cgroup_id={actual_id}，"
            f"与请求登记的原组 cgroup_id={expected_id} 不同"
        )
        self.path = path
        self.expected_cgroup_id = expected_id
        self.actual_cgroup_id = actual_id


@dataclass(frozen=True)
class ReclaimWriteResult:
    written_bytes: int
    cgroup_id: int


class CgroupReclaimer:
    """向指定组的 ``memory.reclaim`` 写入目标字节数（同步、可能阻塞）。"""

    SIM_EAGAIN_FILE = ".reclaim_eagain"
    SIM_DELAY_FILE = ".reclaim_delay"

    def __init__(self, settings: Settings, reader: CgroupReader | None = None):
        self.settings = settings
        self._root = Path(settings.cgroup_root).resolve()
        self._reader = reader or CgroupReader(settings)

    @property
    def root(self) -> Path:
        return self._root

    # ------------------------------------------------------------------
    # 代际识别（基于 dirfd，避免路径在检查后被替换）
    # ------------------------------------------------------------------

    @staticmethod
    def _read_generation_id(dir_fd: int) -> int:
        """读取 dirfd 所固定目录的 cgroup 代际 ID。

        模拟组读 ``.cgroup_id``；真实 cgroup 回退到目录 inode（cgroup ID）。
        """
        try:
            marker_fd = os.open(
                SIM_ID_FILE, os.O_RDONLY | os.O_CLOEXEC, dir_fd=dir_fd
            )
        except FileNotFoundError:
            return os.fstat(dir_fd).st_ino
        try:
            raw = os.read(marker_fd, 128).decode("utf-8").strip()
            return int(raw)
        finally:
            os.close(marker_fd)

    def _simulation_hooks(self, dir_fd: int) -> None:
        """普通目录模拟环境下的 EAGAIN / 慢写入钩子。真实 cgroup 无这些文件。"""
        # 慢回收钩子：内容为睡眠秒数（封顶 60s，防止误配置永久阻塞线程）
        try:
            delay_fd = os.open(
                self.SIM_DELAY_FILE, os.O_RDONLY | os.O_CLOEXEC, dir_fd=dir_fd
            )
        except FileNotFoundError:
            delay_fd = -1
        if delay_fd >= 0:
            try:
                raw = os.read(delay_fd, 64).decode("utf-8").strip()
                seconds = min(60.0, max(0.0, float(raw or "0")))
            except (ValueError, OSError):
                seconds = 0.0
            finally:
                os.close(delay_fd)
            if seconds:
                time.sleep(seconds)

        # EAGAIN 钩子：存在标记文件即模拟内核返回 EAGAIN
        try:
            flag_fd = os.open(
                self.SIM_EAGAIN_FILE, os.O_RDONLY | os.O_CLOEXEC, dir_fd=dir_fd
            )
        except FileNotFoundError:
            return
        os.close(flag_fd)
        raise BlockingIOError(
            errno.EAGAIN,
            f"{os.strerror(errno.EAGAIN)} (simulated by {self.SIM_EAGAIN_FILE})",
            "memory.reclaim",
        )

    def _open_and_write(self, dir_fd: int, target_bytes: int) -> int:
        """在已固定的组目录内打开 memory.reclaim 并写完整整数（不带额外空白）。

        内核解析接受无换行的纯数字；普通文件模拟下内容恰好是 str(target_bytes)，
        便于调用方做精确字符串断言。O_TRUNC 与 shell `echo N > memory.reclaim`
        的截断语义一致；O_CREAT 仅为兼容早期 cgroup_ctl 生成的模拟组。
        """
        data = str(int(target_bytes)).encode("ascii")
        fd = os.open(
            "memory.reclaim",
            os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC,
            0o644,
            dir_fd=dir_fd,
        )
        total = 0
        try:
            while total < len(data):
                written = os.write(fd, data[total:])
                if written <= 0:  # 理论上不会发生，防御性处理
                    raise OSError("memory.reclaim 短写且无法继续")
                total += written
        finally:
            os.close(fd)
        return total

    # ------------------------------------------------------------------
    # 主入口（同步；服务层用 asyncio.to_thread 包装）
    # ------------------------------------------------------------------

    def reclaim(
        self,
        rel_path: str,
        target_bytes: int,
        expected_cgroup_id: int | None = None,
    ) -> ReclaimWriteResult:
        """把 ``target_bytes`` 写入原组的 memory.reclaim。

        - 路径非法：ValueError
        - 组不存在：CgroupNotFoundError（FileNotFoundError 子类）
        - 代际不符：CgroupGenerationMismatchError（绝不写入新组）
        - 内核 EAGAIN：BlockingIOError(errno=EAGAIN)
        - 其他 IO 错误：OSError
        """
        group_dir = self._reader.resolve_group_dir(rel_path)
        dir_fd = os.open(
            group_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC
        )
        try:
            actual_id = self._read_generation_id(dir_fd)
            if expected_cgroup_id is not None and actual_id != expected_cgroup_id:
                raise CgroupGenerationMismatchError(
                    rel_path, int(expected_cgroup_id), actual_id
                )

            # 模拟钩子（慢写入 / EAGAIN），放在代际校验之后、真正写控制文件之前
            self._simulation_hooks(dir_fd)

            written = self._open_and_write(dir_fd, target_bytes)
            return ReclaimWriteResult(written_bytes=written, cgroup_id=actual_id)
        finally:
            os.close(dir_fd)
