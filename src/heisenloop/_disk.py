"""A crash-consistent, in-memory disk for each simulated node.

The model follows what POSIX actually promises (not what usually happens on
your laptop):

* ``write()`` lands in a volatile page cache.  Other readers see it at once.
  It survives a *process* crash (``node.crash()``: the kernel still owns the
  page cache) but is **lost on power failure** (``node.crash(hard=True)``)
  unless the file was ``fsync()``-ed.
* Creating, renaming and removing files changes a volatile directory.  Those
  changes are durable only after :meth:`SimDisk.sync_dir` (``fsync`` of the
  parent directory).  A file that was written and fsync-ed but whose
  directory entry was never synced *disappears* after a power failure.
* Appends that were not synced may survive partially ("torn writes"): after
  a power failure a random prefix of the unsynced tail can remain.  Recovery
  code must therefore checksum its records.
* Whatever survives a power failure is durable from then on: a second crash
  cannot take it away again.

Files are binary only; encode text yourself.
"""

from __future__ import annotations

import errno
import io
import itertools
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ._node import Incarnation, Node

__all__ = ["SimDisk", "SimFile"]


class _Inode:
    __slots__ = ("data", "durable", "number")

    def __init__(self, number: int) -> None:
        self.number = number
        self.data = bytearray()
        self.durable = b""


def _parse_mode(mode: str) -> tuple[bool, bool, str]:
    """Return (readable, writable, kind) where kind is one of r, w, a, x."""
    if "b" not in mode:
        raise ValueError("SimDisk files are binary only: use a mode like 'rb', 'wb' or 'ab'")
    kinds = [c for c in mode if c in "rwax"]
    if len(kinds) != 1 or any(c not in "rwaxb+" for c in mode):
        raise ValueError(f"invalid mode: {mode!r}")
    kind = kinds[0]
    plus = "+" in mode
    readable = kind == "r" or plus
    writable = kind != "r" or plus
    return readable, writable, kind


class SimFile(io.RawIOBase):
    """A file handle on a :class:`SimDisk` (subset of :class:`io.RawIOBase`)."""

    def __init__(
        self,
        disk: SimDisk,
        path: str,
        inode: _Inode,
        mode: str,
        readable: bool,
        writable: bool,
        append: bool,
        inc: Incarnation | None,
    ) -> None:
        super().__init__()
        self._disk = disk
        self._path = path
        self._inode = inode
        self._mode = mode
        self._readable = readable
        self._writable = writable
        self._append = append
        self._inc = inc
        self._pos = len(inode.data) if append else 0

    # io.RawIOBase plumbing
    @property
    def name(self) -> str:
        return self._path

    @property
    def mode(self) -> str:
        return self._mode

    def readable(self) -> bool:
        return self._readable

    def writable(self) -> bool:
        return self._writable

    def seekable(self) -> bool:
        return True

    def _check_alive(self) -> None:
        if self.closed:
            raise ValueError("I/O operation on closed file.")
        if self._inc is not None and not self._inc.alive:
            raise OSError(errno.EBADF, "file handle belongs to a crashed node incarnation")

    def readinto(self, buffer: Any) -> int:
        self._check_alive()
        if not self._readable:
            raise io.UnsupportedOperation("not readable")
        view = memoryview(buffer).cast("B")
        data = self._inode.data
        chunk = data[self._pos : self._pos + len(view)]
        n = len(chunk)
        view[:n] = chunk
        self._pos += n
        return n

    def readline(self, size: int | None = -1) -> bytes:
        self._check_alive()
        if not self._readable:
            raise io.UnsupportedOperation("not readable")
        data = self._inode.data
        end = data.find(b"\n", self._pos)
        end = len(data) if end < 0 else end + 1
        if size is not None and size >= 0:
            end = min(end, self._pos + size)
        line = bytes(data[self._pos : end])
        self._pos = end
        return line

    def write(self, b: Any) -> int:
        self._check_alive()
        if not self._writable:
            raise io.UnsupportedOperation("not writable")
        payload = bytes(b)
        data = self._inode.data
        if self._append:
            self._pos = len(data)
        if self._pos > len(data):
            data.extend(b"\x00" * (self._pos - len(data)))
        data[self._pos : self._pos + len(payload)] = payload
        self._pos += len(payload)
        return len(payload)

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        self._check_alive()
        if whence == io.SEEK_SET:
            pos = offset
        elif whence == io.SEEK_CUR:
            pos = self._pos + offset
        elif whence == io.SEEK_END:
            pos = len(self._inode.data) + offset
        else:
            raise ValueError(f"invalid whence ({whence})")
        if pos < 0:
            raise OSError(errno.EINVAL, "negative seek position")
        self._pos = pos
        return pos

    def tell(self) -> int:
        self._check_alive()
        return self._pos

    def truncate(self, size: int | None = None) -> int:
        self._check_alive()
        if not self._writable:
            raise io.UnsupportedOperation("not writable")
        size = self._pos if size is None else size
        data = self._inode.data
        if size < len(data):
            del data[size:]
        else:
            data.extend(b"\x00" * (size - len(data)))
        return size

    def flush(self) -> None:
        # Data is already in the (simulated) page cache; flush() does not make
        # it durable -- that is what fsync() is for.
        if not self.closed:
            self._check_alive()

    def fsync(self) -> None:
        """Make this file's *contents* durable (like ``os.fsync(f.fileno())``)."""
        self._check_alive()
        self._disk._fsync_inode(self._path, self._inode)

    def fileno(self) -> int:
        raise io.UnsupportedOperation("SimFile has no real file descriptor; call f.fsync()")


class SimDisk:
    """The disk of one :class:`~heisenloop.Node`.  Survives crashes, mostly."""

    def __init__(self, node: Node) -> None:
        self._node = node
        self._names: dict[str, _Inode] = {}
        self._durable_names: dict[str, _Inode] = {}
        self._inode_numbers = itertools.count(1)
        self.fsyncs = 0
        self.dir_syncs = 0

    def __repr__(self) -> str:
        return f"<SimDisk of {self._node.name}: {len(self._names)} file(s)>"

    # ---------------------------------------------------------- helpers
    def _trace(self, kind: str, **data: Any) -> None:
        self._node.sim.trace.record(kind, self._node.name, **data)

    def _current_inc(self) -> Incarnation | None:
        from ._context import CURRENT_INCARNATION

        inc = CURRENT_INCARNATION.get()
        if inc is not None and inc.node is not self._node:
            raise PermissionError(
                f"node {inc.node.name!r} tried to access the disk of node {self._node.name!r}; "
                "nodes may only touch their own disk"
            )
        return inc

    def _lookup(self, path: str) -> _Inode:
        try:
            return self._names[path]
        except KeyError:
            raise FileNotFoundError(errno.ENOENT, "No such file", path) from None

    def _fsync_inode(self, path: str, inode: _Inode) -> None:
        inode.durable = bytes(inode.data)
        self.fsyncs += 1
        self._trace("disk.fsync", path=path, size=len(inode.durable))

    # --------------------------------------------------------- file API
    def open(self, path: str, mode: str = "rb") -> SimFile:
        """Open *path* like :func:`open` (binary modes only)."""
        inc = self._current_inc()
        readable, writable, kind = _parse_mode(mode)
        inode = self._names.get(path)
        if kind == "r":
            if inode is None:
                raise FileNotFoundError(errno.ENOENT, "No such file", path)
        elif kind == "x":
            if inode is not None:
                raise FileExistsError(errno.EEXIST, "File exists", path)
            inode = self._create(path)
        elif kind == "w":
            if inode is None:
                inode = self._create(path)
            else:
                del inode.data[:]
        elif kind == "a" and inode is None:
            inode = self._create(path)
        assert inode is not None
        return SimFile(self, path, inode, mode, readable, writable, kind == "a", inc)

    def _create(self, path: str) -> _Inode:
        inode = _Inode(next(self._inode_numbers))
        self._names[path] = inode
        return inode

    def exists(self, path: str) -> bool:
        return path in self._names

    def listdir(self) -> list[str]:
        return sorted(self._names)

    def size(self, path: str) -> int:
        return len(self._lookup(path).data)

    def read_bytes(self, path: str) -> bytes:
        self._current_inc()
        return bytes(self._lookup(path).data)

    def write_bytes(self, path: str, data: bytes, *, sync: bool = False) -> None:
        """Create or truncate *path* with *data*; ``sync=True`` also makes it durable."""
        with self.open(path, "wb") as f:
            f.write(data)
            if sync:
                f.fsync()
        if sync:
            self.sync_dir()

    def fsync(self, path: str) -> None:
        self._current_inc()
        self._fsync_inode(path, self._lookup(path))

    def remove(self, path: str) -> None:
        self._current_inc()
        self._lookup(path)
        del self._names[path]

    def rename(self, src: str, dst: str) -> None:
        """Atomically replace *dst* with *src* (like :func:`os.replace`)."""
        self._current_inc()
        inode = self._lookup(src)
        del self._names[src]
        self._names[dst] = inode

    def sync_dir(self) -> None:
        """Make creates, renames and removes durable (``fsync`` the directory)."""
        self._current_inc()
        self._durable_names = dict(self._names)
        self.dir_syncs += 1
        self._trace("disk.sync_dir", files=len(self._names))

    def atomic_write(self, path: str, data: bytes) -> None:
        """The textbook crash-safe replace: tmp file, fsync, rename, fsync dir."""
        tmp = f"{path}.tmp"
        with self.open(tmp, "wb") as f:
            f.write(data)
            f.fsync()
        self.rename(tmp, path)
        self.sync_dir()

    # ------------------------------------------------------------ crash
    def _crash(self, *, power_loss: bool) -> dict[str, int]:
        if not power_loss:
            # A process crash: the page cache belongs to the kernel, which
            # lives on.  Unsynced data stays where it was -- still volatile.
            return {}
        sim = self._node.sim
        rng = sim.rng[f"disk:{self._node.name}"]
        vanished = sum(1 for p, ino in self._names.items() if self._durable_names.get(p) is not ino)
        self._names = dict(self._durable_names)
        lost_bytes = 0
        torn = 0
        seen: set[int] = set()
        for path in sorted(self._names):
            inode = self._names[path]
            if inode.number in seen:
                continue
            seen.add(inode.number)
            data, durable = inode.data, inode.durable
            if data == durable:
                continue
            keep = durable
            if (
                sim.torn_writes
                and len(data) > len(durable)
                and data[: len(durable)] == durable
                and rng.random() < 0.5
            ):
                extra = len(data) - len(durable)
                n = rng.randint(0, extra)
                keep = bytes(data[: len(durable) + n])
                if 0 < n < extra:
                    torn += 1
            lost_bytes += abs(len(data) - len(keep))
            # Whatever survived physically reached the platter: from now on it
            # is durable, and a second crash cannot undo it.
            inode.durable = bytes(keep)
            inode.data = bytearray(keep)
        if not (vanished or lost_bytes or torn):
            return {}
        return {"lost_bytes": lost_bytes, "vanished_entries": vanished, "torn_files": torn}
