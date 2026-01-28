from hashlib import sha1
from typing import cast
import aiofiles
import math
from aiofiles import os

from torrent import Torrent

class FileManager:

    def __init__(self, torrent: Torrent) -> None:
        self._torrent: Torrent = torrent

    def check_hash(self, data: bytes, index: int) -> bool:
        right_hash = self._torrent._pieces[index * 20:(index + 1) * 20]

        if len(data) < self._torrent._piece_length:
            checkData = data + b"\0" * (self._torrent._piece_length - len(data))
        else:
            checkData: bytes = data

        if right_hash != sha1(checkData).digest():
            return False
        return True

    async def write_piece(self, piece_index: int, data: bytes):
        return
        if len(data) > self._torrent._piece_length:
            return

        if not self.check_hash(data, piece_index):
            return

        filename = file_info["filename"]
        async with aiofiles.open(filename, "w+b") as f:
            await f.seek(piece_index * self._torrent._piece_length)
            await f.write(data)

    async def read_piece(self, piece_index: int):
        if piece_index >= self._torrent._piece_count:
            return

        start = self._torrent._piece_length * piece_index

        file_index = 0
        prev_sum = 0
        while prev_sum + self._torrent._files[file_index].length < start:
            prev_sum += self._torrent._files[file_index].length
            file_index += 1

        file_offset = piece_index * self._torrent._piece_length - prev_sum
        left = self._torrent._piece_length
        buffer = bytearray()

        while left > 0 and file_index < len(self._torrent._files):
            to_read_bytes = self._torrent._files[file_index].length - file_offset

            async with aiofiles.open(self._torrent._files[file_index].path, "rb") as f:
                await f.seek(file_offset)
                data = await f.read(left)
                if len(data) != to_read_bytes:
                    return
                buffer.extend(data)

            left -= to_read_bytes

            file_offset = 0
            file_index += 1

        if not self.check_hash(bytes(buffer), piece_index):
            return

        return buffer

    async def scan(self) -> bytearray:
        bitfield = bytearray()
        # piece count + 8 because we want to check more pieces at the end
        for piece_index in range(0, self._torrent._piece_count + 8, 8)
            byte: int = 0

            for i in range(piece_index, piece_index + 8):
                buf = await self.read_piece(piece_index + i)
                if buf is None:
                    byte <<= 1
                else:
                    byte <<= 1
                    byte |= 1
            bitfield.append(byte)

        return bitfield
