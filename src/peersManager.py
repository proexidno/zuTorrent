from asyncio.futures import Future
from asyncio.locks import Lock, Semaphore
from asyncio.tasks import Task
from hashlib import sha1
from typing import Optional
from globalVars import (
    BLOCK_LENGTH,
    MAX_BLOCK_LENGTH,
    MAX_OPEN_SOCKET_FILES,
    MIN_BLOCK_LENGTH,
    PORT,
)
from peer import Peer
from peerServer import PeerServer
from pieceManager import PieceManager
from torrent import Torrent
import asyncio
from trackerAnnouncer import Announcer
from random import randrange

from utils import run_with_semaphore

# TODO: As per usual poorly read docs, so request and piece use not block_index, but block_offset, need to change it everywhere now

# TODO: Fix this and bump version after couple of tests


class PeersManager:

    _peers: dict[tuple[str, int], Peer] = dict()
    _peers_lock: Lock = Lock()

    _connected_peers: list[Peer] = []

    # _peers_by_tracker: dict[str, set[tuple[str, int]]] = {}
    _torrent: Optional[Torrent] = None
    _announcer: Optional[Announcer] = None
    _peer_id: bytes

    _downloaded_future: Future[bool]

    _keep_alive_loop: Task

    _uploaded: int = 0
    _downloaded: int = 0

    _peer_server: PeerServer

    _socket_semaphore: Semaphore = Semaphore(MAX_OPEN_SOCKET_FILES)

    def __init__(self) -> None:
        self._peer_id = b"-Zu0004-000000000000"
        self._peer_server = PeerServer(
            self._peer_id,
            self.handle_add_peer,
            self.handle_peer_request,
            self.handle_peer_piece,
        )

    async def add_torrent(self, path: str, torrent_root: str = "./"):
        self._torrent = Torrent()
        self._torrent.open(path)

        self._piece_manager = PieceManager(self._torrent, torrent_root)
        await self._piece_manager.scan()

        self._announcer = Announcer(
            self._torrent._info_hash, self._peer_id, self._torrent._announce_list
        )
        self._keep_alive_loop = asyncio.create_task(self.keep_alive_loop())

    async def start_server(self):
        await self._peer_server.start()
        print("TCP server started on port", PORT)

    async def reannounce_trackers(self):
        if self._torrent is None or self._announcer is None:
            return
        print("DEBUG: Started announcing to trackers")
        response = await self._announcer.announce(
            self._uploaded, self._downloaded, self._torrent._length
        )
        print("DEBUG: Finished announcing to trackers")

        connections: list = []

        seen_peers = set()

        for _, peers in response.items():
            for peer in peers:
                if peer in seen_peers:
                    continue
                seen_peers.add(peer)

                if peer in self._peers and not self._peers[peer]._healthy:
                    # Give a chance to reconnect
                    rand = randrange(10)
                    if rand != 0:
                        continue

                newPeer = await self.handle_add_peer(peer)
                if newPeer is None:
                    raise Exception("Torrent is gone unexpextidly")

                connections.append(
                    run_with_semaphore(
                        self._socket_semaphore,
                        newPeer.restart(
                            self.handle_peer_request, self.handle_peer_piece
                        ),
                    )
                )

        asyncio.gather(*connections)

    async def request_piece_from_peer(
        self, peer: Peer, piece_index: int, block_offset: int
    ):
        if self._torrent is None:
            return

        if await self._piece_manager.get_piece_available(piece_index):
            return

        await self._piece_manager.init_blocks_pieces_index(piece_index)

        await peer.send_request(piece_index, block_offset)

    async def request_piece_from_all_peers(self, piece_index: int, block_offset: int):
        if self._torrent is None:
            return

        if await self._piece_manager.get_piece_available(piece_index):
            return

        await self._piece_manager.init_blocks_pieces_index(piece_index)

        tasks = []
        async with self._peers_lock:
            for peer in self._peers.values():
                tasks.append(peer.send_request(piece_index, block_offset))
        if len(tasks) <= 0:
            return

        await asyncio.gather(*tasks)

    async def send_have(self, piece_index: int):
        async with self._peers_lock:
            for peer in self._peers.values():
                peer.send_have(piece_index)

    async def keep_alive_loop(self):
        while True:
            await asyncio.sleep(120)

            asyncio.create_task(self.send_keep_alive_all_peers())

    async def send_keep_alive_all_peers(self):
        async with self._peers_lock:
            for peer in self._peers.values():
                peer.send_keep_alive()

    def cancel_peer_loops(self):
        for peer in self._peers.values():
            peer.cancel_loop()

    async def handle_add_peer(self, peer: tuple[str, int]) -> Optional[Peer]:
        if self._torrent is None:
            return None

        async with self._peers_lock:
            if peer not in self._peers:
                newPeer = Peer(
                    *peer,
                    self._torrent,
                    self._peer_id,
                    self._piece_manager.get_bitfield,
                )
                self._peers[peer] = newPeer
            return self._peers[peer]

    async def handle_peer_request(
        self, piece_index: int, block_offset: int, length: int
    ) -> Optional[bytes]:
        if self._torrent is None:
            return

        if (
            length > MAX_BLOCK_LENGTH
            or length < MIN_BLOCK_LENGTH
            or self._torrent._piece_length % length != 0
        ):
            return

        data = await self._piece_manager.get_block(piece_index, block_offset, length)
        if data is None:
            return

        return data

    async def handle_peer_piece(
        self, piece_index: int, block_offset: int, data: bytes
    ) -> Optional[bool]:
        if self._torrent is None:
            return
        await self._piece_manager.set_block(piece_index, block_offset, data)

        have_piece = await self._piece_manager.check_write_piece(
            piece_index, block_offset
        )

        if have_piece:
            await self.send_have(piece_index)
            piece_count = await self._piece_manager.get_available_pieces_count()
            self.update_progress(piece_count)
            if piece_count >= self._torrent._piece_count:
                print()
                self._downloaded_future.set_result(True)

        return True

    async def download_torrent(self) -> Optional[Future]:
        if self._torrent is None:
            return
        for piece_index in range(self._torrent._piece_count):
            have = await self._piece_manager.get_piece_available(piece_index)
            if have:
                continue

            have_blocks = await self._piece_manager.get_missing_blocks(piece_index)

            for block_index, skip in enumerate(have_blocks):
                if skip:
                    continue

                block_offset = block_index * BLOCK_LENGTH
                await self.request_piece_from_all_peers(piece_index, block_offset)
                await asyncio.sleep(0.000001)
        self.update_progress(0)
        self._downloaded_future = Future()
        return self._downloaded_future

    def update_progress(self, piece_count: int):
        if self._torrent is None:
            return

        piece_length = self._torrent._piece_length
        total_pieces = self._torrent._piece_count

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
            return f"{size:.1f} {unit}"

        downloaded_str = format_bytes(downloaded_bytes)
        total_str = format_bytes(total_bytes)

        percent = downloaded_bytes / total_bytes if total_bytes > 0 else 0.0

        width = 40
        filled = int(width * percent)
        bar = "#" * filled + " " * (width - filled)

        print(
            "                                                                       ",
            end="",
        )
        print(
            f"\r[{bar}] {downloaded_str}/{total_str} ({percent:.1%})",
            end="",
            flush=True,
        )
