from asyncio import Semaphore
from hashlib import sha1
from pathlib import Path
from typing import Optional
from aiofiles import open, os
from globalVars import MAX_OPEN_IO_FILES
from torrent import Torrent


class FileManager:

    _open_file_semaphore: Semaphore = Semaphore(MAX_OPEN_IO_FILES)

    def __init__(self, torrent: Torrent, torrent_root: Path) -> None:
        self._torrent: Torrent = torrent

        self._root_path = torrent_root

    def check_hash(self, data: bytes, index: int) -> bool:
        right_hash = self._torrent._pieces[index * 20 : (index + 1) * 20]

        if right_hash != sha1(data).digest():
            # print(
            #     "Checked",
            #     index,
            #     "wrong hash",
            #     len(data),
            #     sha1(data).digest(),
            #     "should be:",
            #     right_hash,
            # )
            pass
        return right_hash == sha1(data).digest()

    def get_files_offset(self, piece_index: int) -> tuple[int, int]:
        start = self._torrent._piece_length * piece_index

        file_index = 0
        prev_sum = 0
        while prev_sum + self._torrent._files[file_index].length < start:
            prev_sum += self._torrent._files[file_index].length
            file_index += 1

        file_offset = piece_index * self._torrent._piece_length - prev_sum

        return file_index, file_offset

    async def write_piece(self, piece_index: int, data: bytes) -> bool:
        if piece_index >= self._torrent._piece_count:
            raise IndexError("Piece index is out of bounds")

        if not self.check_hash(data, piece_index):
            raise ValueError("Hash for piece is wrong")

        file_index, file_offset = self.get_files_offset(piece_index)

        left = self._torrent._piece_length

        while left > 0 and file_index < len(self._torrent._files):
            to_write_bytes = min(
                left, self._torrent._files[file_index].length - file_offset
            )
            piece_offset = self._torrent._piece_length - left

            file_path = self._root_path / self._torrent._files[file_index].path
            await os.makedirs(file_path.parent, exist_ok=True)
            file_exists: bool = await os.path.exists(file_path)

            async with self._open_file_semaphore:
                async with open(file_path, ("r+b" if file_exists else "wb")) as f:
                    await f.seek(file_offset)
                    await f.write(data[piece_offset : piece_offset + to_write_bytes])

            left -= to_write_bytes

            file_offset = 0
            file_index += 1

        if left > 0 and piece_index < self._torrent._piece_count - 1:
            raise IOError("FileManager did not write full piece")

        return True

    async def read_piece(self, piece_index: int) -> Optional[bytes]:
        if piece_index >= self._torrent._piece_count:
            return

        file_index, file_offset = self.get_files_offset(piece_index)

        left = self._torrent._piece_length
        buffer = bytearray()

        while left > 0 and file_index < len(self._torrent._files):
            to_read_bytes = min(
                left, self._torrent._files[file_index].length - file_offset
            )

            file_path = self._root_path / self._torrent._files[file_index].path
            if not await os.path.exists(file_path):
                return
            async with self._open_file_semaphore:
                async with open(file_path, "rb") as f:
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

        return bytes(buffer)

    async def scan(self) -> bytearray:
        bitfield = bytearray(self._torrent._bitfield_length)

        for byte_index in range(self._torrent._bitfield_length):
            byte: int = 0

            for byte_offset in range(8):
                buf = await self.read_piece(byte_index * 8 + byte_offset)
                if buf is None:
                    byte <<= 1
                else:
                    byte <<= 1
                    byte |= 1
            bitfield[byte_index] = byte

        return bitfield
