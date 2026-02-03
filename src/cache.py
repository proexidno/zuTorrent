from asyncio import Future, Lock, gather
from dataclasses import dataclass
from pathlib import Path
from typing import Optional
from fileManager import FileManager
from torrent import Torrent


@dataclass
class CacheMeta:
    piece_index: int
    dirty: bool
    used: bool = True
    used_times: int = 1
    pin_count: int = 0
    read_lock: Lock = Lock()  # waiting for all reads to end
    meta_lock: Lock = Lock()  # for metadata changes


@dataclass
class CacheEntry:
    data: bytes
    cache_meta: CacheMeta = CacheMeta(0, False, False)


class Cache:

    _fm: FileManager

    _cache_size: int
    _cache: list[CacheEntry]
    _cache_map: dict[int, int] = dict()
    _pending_changes: dict[int, Future[int]] = dict()
    _cache_index_lock: Lock = Lock()

    _clock_sweep_index: int = 0
    _clock_sweep_lock: Lock = Lock()

    def __init__(self, torrent: Torrent, root_dir: str, cache_size: int = 64) -> None:

        self._torrent = torrent

        self._fm = FileManager(self._torrent, Path(root_dir))

        self._cache_size = cache_size
        self._cache = [CacheEntry(bytes())] * self._cache_size

    async def find_victim(self, piece_index: int):
        async with self._clock_sweep_lock:
            while True:
                if (
                    self._cache[self._clock_sweep_index].cache_meta.used_times <= 0
                    or not self._cache[self._clock_sweep_index].cache_meta.used
                ):
                    break
                async with self._cache[self._clock_sweep_index].cache_meta.meta_lock:
                    self._cache[self._clock_sweep_index].cache_meta.used_times -= 1
                self._clock_sweep_index = (
                    self._clock_sweep_index + 1
                ) % self._cache_size

            # make changes before there time to make another find_victim call
            async with self._cache_index_lock:
                del self._cache_map[
                    self._clock_sweep_index
                ]  # No more connections will be made
                self._pending_changes[piece_index] = Future()

            return self._clock_sweep_index

    async def dump_cahce_entry(self, victim_index: int):
        # We dont lock anything on dump because if we have a piece in the cache it will not ever change
        if (
            self._cache[victim_index].cache_meta.used
            and self._cache[victim_index].cache_meta.dirty
        ):
            succesful = await self._fm.write_piece(
                self._cache[victim_index].cache_meta.piece_index,
                self._cache[victim_index].data,
            )

            if not succesful:
                raise IOError("Unsucccesful write")

            async with self._cache[victim_index].cache_meta.meta_lock:
                self._cache[victim_index].cache_meta.dirty = False

    async def find_dump_cache_entry(self, piece_index: int):
        """
        After this function cache entry is in locked state,
        for unlocking need to set rusult to a future in pending_changes
        """
        victim_index = await self.find_victim(piece_index)
        await self.dump_cahce_entry(victim_index)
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
            return self._cache[victim_index]

    async def read(self, piece_index: int):
        change_waiter: Optional[Future] = None
        async with self._cache_index_lock:
            if piece_index in self._cache_map:
                cache_index = self._cache_map[piece_index]

                data: bytes = self._cache[cache_index].data

                return data
            if piece_index in self._pending_changes:
                change_waiter = self._pending_changes[piece_index]

        if change_waiter is not None:
            cache_index = await change_waiter
            return self._cache[cache_index].data

        victim_index, data = gather(
            self.find_dump_cache_entry(piece_index), self._fm.read_piece(piece_index)
        )

        if data is None:
            raise IOError("Unsuccesful read")

        return await self.set_cache_entry(data, False, victim_index, piece_index)

    async def write(self, piece_index: int, data: bytes):
        # If we try to write to file it is given that we didn't have a piece yet
        victim_index = await self.find_dump_cache_entry(piece_index)

        return await self.set_cache_entry(data, True, victim_index, piece_index)

    async def scan(self) -> bytearray:
        await self.dump_cache()
        return await self._fm.scan()

    async def dump_cache(self):
        for cache_index in self._cache_map.values():
            await self.dump_cahce_entry(cache_index)


# There won't be the case when read -> write
# There will be cases where read -> dump
# could be cases where write -> read or write -> dump

# When trying to access the cache
# check if piece_index in cache_map, it is in cache map and we can read
# Also check pending_changes, where every new piece_index is stored (if it is in dict, we await for future)
# if it is not, we need to find the victim first, then remove from cache_map and add to pending_cahnges
# replace victim with new cache entry, add to cache_map and result future in new cache entry's piece_index

# read operation: check cache_map, if it has the piece_index, read from cache the data
# if it is not, but there is piece_index in pending_changes, await for future, get the cache index and read from cache
# if it is not in cache_map or pending_changes, find_victim, replace_victim, lock read lock, read, release read lock(read lock is based on the )

# write operation: we dont need to check for pending_changes because if we write, we always use piece_index for the first time (no reads or dumps to it before)
# we dont need to check for cache_map same point as pending_changes
# if it is not in cache_map, lock cache_map, remove cache_map with victim_index, release cache_map, add future to pending_changes, replace victim, lock cache_map, add in cache_map, release cache_map, write, result future into victim_index
