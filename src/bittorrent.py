import asyncio
from collections import deque
from globalVars import BLOCK_LENGTH
from peersManager import PeersManager
from random import shuffle
import time


class BitTorrent:

    _peers_manager: PeersManager

    def __init__(self) -> None:
        pass

    async def add_torrent(self, torrent_path: str, root_path: str = "./"):
        self._peers_manager = PeersManager()

        await self._peers_manager.add_torrent(torrent_path, root_path)

    async def start(self):
        await self._peers_manager.start_server()

        await self.download_torrent_random()

    async def download_torrent_random(self) -> None:
        if self._peers_manager._torrent is None:
            return

        completed_pieces = set()
        pieces = list(range(self._peers_manager._torrent._piece_count))
        shuffle(pieces)
        missing_pieces = deque(pieces)
        waiting_pieces = deque()

        download_start = time.time()

        for piece_index in missing_pieces:
            have = await self._peers_manager._piece_manager.get_piece_available(
                piece_index
            )
            if have:
                completed_pieces.add(piece_index)

        self.update_progress(len(completed_pieces), download_start)

        while len(completed_pieces) < self._peers_manager._torrent._piece_count:
            tried_request = False
            while waiting_pieces:
                missing_pieces.appendleft(waiting_pieces.pop())

            for _ in range(min(10, len(missing_pieces) + len(waiting_pieces))):
                if not missing_pieces and not waiting_pieces:
                    break

                piece_index = missing_pieces.popleft()

                have = await self._peers_manager._piece_manager.get_piece_available(
                    piece_index
                )
                if have:
                    completed_pieces.add(piece_index)
                    continue
                have_blocks = (
                    await self._peers_manager._piece_manager.get_missing_blocks(
                        piece_index
                    )
                )
                if all(have_blocks):
                    completed_pieces.add(piece_index)
                    continue

                requested = False
                for block_index, have in enumerate(have_blocks):
                    if have:
                        continue
                    block_offset = block_index * BLOCK_LENGTH

                    tried_request = True
                    success = await self._peers_manager.request_piece_from_first_available_peer(
                        piece_index, block_offset
                    )
                    if success:
                        requested = True

                # If we already have any block to the piece we should continue to request the rest of it
                if any(have_blocks) or requested:
                    waiting_pieces.append(piece_index)
                else:
                    missing_pieces.append(piece_index)

            piece_count = len(completed_pieces)
            self.update_progress(piece_count, download_start)

            if piece_count >= self._peers_manager._torrent._piece_count:
                break

            if tried_request:
                try:
                    await asyncio.wait_for(
                        self._peers_manager._request_completed.wait(), 2
                    )
                except TimeoutError:
                    pass

        piece_count = len(completed_pieces)
        self.update_progress(piece_count, download_start)
        print()
        print("Downloaded successfuly")

    def update_progress(self, piece_count: int, download_start):
        if self._peers_manager._torrent is None:
            return

        piece_length = self._peers_manager._torrent._piece_length
        total_pieces = self._peers_manager._torrent._piece_count

        downloaded_bytes = piece_count * piece_length
        total_bytes = total_pieces * piece_length

        def format_bytes(bytes_val):
            if bytes_val == 0:
                return "0 KiB"
            units = ["KiB", "MiB", "GiB", "TiB"]
            size = bytes_val
            unit_index = -1
            size /= 1024
            while size >= 1024 and unit_index < len(units) - 2:
                size /= 1024
                unit_index += 1
            unit = units[unit_index + 1] if unit_index >= -1 else "KiB"
            if size >= 100:
                return f"{size:.1f} {unit}"
            if size >= 10:
                return f"{size:.2f} {unit}"
            return f"{size:.3f} {unit}"

        elapsed_seconds = int(time.time() - download_start)
        hours, remainder = divmod(elapsed_seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        if hours > 0:
            elapsed_str = f"{hours}:{minutes:02d}:{seconds:02d}"
        else:
            elapsed_str = f"{minutes}:{seconds:02d}"

        downloaded_str = format_bytes(downloaded_bytes)
        total_str = format_bytes(total_bytes)

        percent = downloaded_bytes / total_bytes if total_bytes > 0 else 0.0

        width = 60
        filled = int(width * percent)
        bar = "#" * filled + "-" * (width - filled)

        print(
            "                                                                       ",
            end="",
        )
        print(
            f"\r[{bar}] {downloaded_str}/{total_str} ({percent:.1%}) {elapsed_str}",
            end="",
            flush=True,
        )
