from asyncio import Lock
from math import ceil

from cache import Cache
from globalVars import BLOCK_LENGTH
from torrent import Torrent


class PieceManager:
    _torrent: Torrent

    _my_bitfield: bytearray
    _my_bifield_lock: Lock = Lock()

    _blocks_pieces: dict[int, list[bytes]] = dict()
    _blocks_pieces_lock: Lock = Lock()

    def __init__(self, torrent: Torrent, torrent_root: str) -> None:
        self._torrent = torrent

        self._cache = Cache(self._torrent, torrent_root)

    async def scan(self):
        async with self._my_bifield_lock:
            self._my_bitfield = await self._cache.scan()

    async def get_bitfield(self) -> bytearray:
        async with self._my_bifield_lock:
            return self._my_bitfield

    async def get_piece_available(self, index: int) -> bool:
        if index >= self._torrent._piece_count:
            raise IndexError("Bitfield index out of bounds")

        bitfield_index = index // 8
        offset = index % 8

        mask = 1 << (7 - offset)

        async with self._my_bifield_lock:
            value = self._my_bitfield[bitfield_index] & mask

        return value != 0

    async def set_piece_available(self, index: int, new_value: bool = True):
        if index >= self._torrent._piece_count:
            raise IndexError("Bitfield index out of bounds")

        bitfield_index = index // 8
        offset = index % 8

        mask = 1 << (7 - offset)

        if new_value:
            new_byte = self._my_bitfield[bitfield_index] | mask
        else:
            mask ^= 0xFF
            new_byte = self._my_bitfield[bitfield_index] & mask

        async with self._my_bifield_lock:
            self._my_bitfield[bitfield_index] = new_byte

    async def get_available_pieces_count(self) -> int:
        piece_count = 0

        async with self._my_bifield_lock:
            for bitfield_index in range(self._torrent._bitfield_length - 1):
                curr_byte = self._my_bitfield[bitfield_index]
                for _ in range(8):
                    piece_count += 1 & curr_byte
                    curr_byte >>= 1

            last_piece_count = (self._torrent._piece_count - 1) % 8 + 1

            curr_byte = self._my_bitfield[-1] >> (8 - last_piece_count)
            # last bitfield index
            for _ in range(last_piece_count):
                piece_count += 1 & curr_byte
                curr_byte >>= 1

        return piece_count

    async def check_write_piece(self, piece_index: int, block_offset):
        need_to_write = False
        buf = b""

        async with self._blocks_pieces_lock:
            piece_length = 0

            for block in self._blocks_pieces[piece_index]:
                piece_length += len(block)

            # Default case
            if (
                piece_index < self._torrent._piece_count - 1
                and piece_length == self._torrent._piece_length
            ) or (
                piece_index == self._torrent._piece_count - 1
                and piece_length == self._torrent._length % self._torrent._piece_length
            ):  # Last piece case
                need_to_write = True

            if need_to_write:
                buf = b"".join(self._blocks_pieces[piece_index])

                del self._blocks_pieces[piece_index]

        if need_to_write:
            await self._cache.write(piece_index, buf)

            await self.set_piece_available(piece_index)

        return need_to_write

    async def init_blocks_pieces_index(self, piece_index: int):
        async with self._blocks_pieces_lock:
            if piece_index not in self._blocks_pieces:
                self._blocks_pieces[piece_index] = [b""] * (
                    self._torrent._piece_length // BLOCK_LENGTH
                )

    async def set_block(self, piece_index: int, block_offset: int, data: bytes):
        async with self._blocks_pieces_lock:
            if piece_index not in self._blocks_pieces:
                await self.init_blocks_pieces_index(piece_index)

            block_index = block_offset // BLOCK_LENGTH
            if block_index < 0 or block_index >= len(self._blocks_pieces[piece_index]):
                raise IndexError("Block index out of bounds")

            if self._blocks_pieces[piece_index][block_index] != b"":
                return
            self._blocks_pieces[piece_index][block_index] = data

    async def get_block(self, piece_index: int, block_offset: int, length: int):

        if not await self.get_piece_available(piece_index):
            return

        data = await self._cache.read(piece_index, block_offset, length)

        if data is None:
            raise IOError("Piece not found, but in bitfield")

        return data

    async def get_missing_blocks(self, piece_index: int) -> list[bool]:
        async with self._blocks_pieces_lock:
            if piece_index == self._torrent._piece_count - 1:
                block_count = ceil(
                    self._torrent._length % self._torrent._piece_length / BLOCK_LENGTH
                )
            else:
                block_count = self._torrent._piece_length // BLOCK_LENGTH
            have_blocks = [False] * block_count

            if piece_index in self._blocks_pieces:
                for block_index in range(block_count):
                    if len(self._blocks_pieces[piece_index][block_index]) == 0:
                        continue
                    have_blocks[block_index] = True

        if all(have_blocks):
            await self.check_write_piece(piece_index)
        return have_blocks
