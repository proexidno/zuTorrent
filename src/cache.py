from asyncio import Future, Lock, Semaphore, create_task, gather
from dataclasses import dataclass, field
from hashlib import sha1
from pathlib import Path
from typing import Optional
from fileManager import FileManager
from globalVars import BLOCK_LENGTH, CACHE_SIZE
from torrent import Torrent
from math import ceil


@dataclass
class CacheMeta:
    piece_index: int = 0
    dirty: bool = False
    used: bool = False
    used_times: int = 1
    meta_lock: Lock = field(default_factory=Lock)  # for metadata changes
    replace_data_lock: Lock = field(default_factory=Lock)


@dataclass
class CacheEntry:
    data: bytes
    cache_meta: CacheMeta = field(default_factory=CacheMeta)


class Cache:

    _fm: FileManager

    _cache_size: int
    _cache: list[CacheEntry]
    _cache_map: dict[int, int] = dict()
    _pending_changes: dict[int, Future[int]] = dict()
    _cache_index_lock: Lock = Lock()

    _load_entry_semaphore: Semaphore

    _clock_sweep_index: int = 0
    _clock_sweep_lock: Lock = Lock()

    def __init__(self, torrent: Torrent, root_dir: str) -> None:

        self._torrent = torrent

        self._fm = FileManager(self._torrent, Path(root_dir))

        self._cache_size = CACHE_SIZE
        self._cache = [CacheEntry(bytes())] * self._cache_size
        self._load_entry_semaphore = Semaphore(ceil(self._cache_size * 0.6))

    async def find_victim(self, piece_index: int):
        async with self._clock_sweep_lock:
            while True:
                await self._cache[
                    self._clock_sweep_index
                ].cache_meta.replace_data_lock.acquire()
                if (
                    self._cache[self._clock_sweep_index].cache_meta.used_times <= 0
                    or not self._cache[self._clock_sweep_index].cache_meta.used
                ):
                    break

                self._cache[
                    self._clock_sweep_index
                ].cache_meta.replace_data_lock.release()

                async with self._cache[self._clock_sweep_index].cache_meta.meta_lock:
                    self._cache[self._clock_sweep_index].cache_meta.used_times -= 1
                self._clock_sweep_index = (
                    self._clock_sweep_index + 1
                ) % self._cache_size

            # make changes before there time to make another find_victim call
            async with self._cache_index_lock:
                old_piece_index = self._cache[
                    self._clock_sweep_index
                ].cache_meta.piece_index
                if old_piece_index in self._cache_map:
                    del self._cache_map[
                        old_piece_index
                    ]  # No more connections will be made
                self._pending_changes[piece_index] = Future()

            return self._clock_sweep_index

    async def dump_cache_entry(self, cache_index: int):
        # We dont lock anything on dump because if we have a piece in the cache it will not ever change
        if (
            self._cache[cache_index].cache_meta.used
            and self._cache[cache_index].cache_meta.dirty
        ):
            succesful = await self._fm.write_piece(
                self._cache[cache_index].cache_meta.piece_index,
                self._cache[cache_index].data,
            )

            if not succesful:
                raise IOError("Unsucccesful write")

            async with self._cache[cache_index].cache_meta.meta_lock:
                self._cache[cache_index].cache_meta.dirty = False

    async def find_dump_cache_entry(self, piece_index: int):
        """
        After this function cache entry is in locked state,
        for unlocking need to set rusult to a future in pending_changes
        """
        victim_index = await self.find_victim(piece_index)
        await self.dump_cache_entry(victim_index)
        return victim_index

    async def set_cache_entry(
        self, data: bytes, dirty: bool, victim_index: int, piece_index: int
    ):
        # We dont need to lock anything becase find_victim is always before that:
        # If read before delete from cache_map, the data is intact (lock couldn't be acquired for deletion)
        # If read after delete, read gets pending_changes future and awaits it
        self._cache[victim_index].data = data

        self._cache[victim_index].cache_meta.piece_index = piece_index
        self._cache[victim_index].cache_meta.dirty = dirty
        self._cache[victim_index].cache_meta.used = True
        self._cache[victim_index].cache_meta.used_times = 1

        async with self._cache_index_lock:
            self._pending_changes[piece_index].set_result(victim_index)
            del self._pending_changes[piece_index]
            self._cache_map[piece_index] = victim_index

        self._cache[victim_index].cache_meta.replace_data_lock.release()
        return self._cache[victim_index].data

    async def read(
        self, piece_index: int, block_offset: int, length: int
    ) -> Optional[bytes]:
        piece_begin = length * block_offset

        change_waiter: Optional[Future] = None
        async with self._cache_index_lock:
            if piece_index in self._cache_map:
                cache_index = self._cache_map[piece_index]

                data = self._cache[cache_index].data

                return data[piece_begin : piece_begin + length]
            if piece_index in self._pending_changes:
                change_waiter = self._pending_changes[piece_index]

        if change_waiter is not None:
            cache_index = await change_waiter
            data = self._cache[cache_index].data
            return data[piece_begin : piece_begin + length]

        victim_index, new_data = await gather(
            self.find_dump_cache_entry(piece_index),
            self._fm.read_piece(piece_index),
        )

        if new_data is None:
            raise IOError("Unsuccesful read")

        data = await self.set_cache_entry(new_data, False, victim_index, piece_index)
        if data is None:
            return
        return data[piece_begin : piece_begin + length]

    async def write(self, piece_index: int, data: bytes) -> None:
        # If we try to write to file it is given that we didn't have a piece yet
        victim_index = await self.find_dump_cache_entry(piece_index)

        await self.set_cache_entry(data, True, victim_index, piece_index)
        create_task(self.dump_cache_entry(victim_index))

    async def scan(self) -> bytearray:
        await self.dump_cache()
        return await self._fm.scan()

    async def dump_cache(self):
        for cache_index in self._cache_map.values():
            await self.dump_cache_entry(cache_index)
