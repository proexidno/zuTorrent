from asyncio.locks import Lock
from typing import Optional
from cache import Cache
from fileManager import FileManager
from globalVars import BLOCK_LENGTH, MAX_BLOCK_LENGTH, MIN_BLOCK_LENGTH, PORT
from peer import Peer
from peerServer import PeerServer
from torrent import Torrent
import asyncio
from trackerAnnouncer import Announcer
from random import randrange

MAX_CONNECTIONS = 1000


class PeersManager:

    _peers: dict[tuple[str, int], Peer] = dict()
    _peers_lock: Lock = Lock()
    # _peers_by_tracker: dict[str, set[tuple[str, int]]] = {}
    _torrent: Optional[Torrent] = None
    _announcer: Optional[Announcer] = None
    _peer_id: bytes

    _uploaded: int = 0
    _downloaded: int = 0

    _my_bitfield: bytearray
    _my_bifield_lock: Lock = Lock()

    _blocks_pieces: dict[int, list[bytes]] = dict()
    _blocks_pieces_lock: Lock = Lock()

    _peer_server: PeerServer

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
        self._fm = Cache(self._torrent, torrent_root)

        self._my_bitfield = await self._fm.scan()

        self._announcer = Announcer(
            self._torrent._info_hash, self._peer_id, self._torrent._announce_list
        )

    async def get_bitfield(self) -> bytearray:
        async with self._my_bifield_lock:
            return self._my_bitfield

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

        connections: list = []

        seen_peers = set()

        connected_peers = 0

        for _, peers in response.items():
            for peer in peers:
                if connected_peers >= MAX_CONNECTIONS:
                    break

                if peer in seen_peers:
                    continue
                seen_peers.add(peer)

                if peer in self._peers and not self._peers[peer]._healthy:
                    # Give a chance to reconnect
                    rand = randrange(10)
                    if rand != 0:
                        continue
                connected_peers += 1

                newPeer = await self.handle_add_peer(peer)
                if newPeer is None:
                    raise Exception("Torrent is gone unexpextidly")

                connections.append(
                    newPeer.restart(self.handle_peer_request, self.handle_peer_piece)
                )  # This doesnt run untill gather(*connections)

        await asyncio.gather(*connections)

        return response

    async def request_piece_from_peer(self, peer: Peer, index: int, offset: int):
        if self._torrent is None:
            return

        if await self.get_piece(index):
            return

        async with self._blocks_pieces_lock:
            if index not in self._blocks_pieces:
                self._blocks_pieces[index] = [b""] * (
                    self._torrent._piece_length // BLOCK_LENGTH
                )
        await peer.send_request(index, offset)

    async def request_piece_from_all_peers(self, index: int, offset: int):
        if self._torrent is None:
            return

        if self.get_piece(index):
            return

        async with self._blocks_pieces_lock:
            if index not in self._blocks_pieces:
                self._blocks_pieces[index] = [b""] * (
                    self._torrent._piece_length // BLOCK_LENGTH
                )

        tasks = []
        async with self._peers_lock:
            for peer in self._peers.values():
                tasks.append(peer.send_request(index, offset))
        await asyncio.gather(*tasks)

    async def send_have(self, index):
        tasks = []
        async with self._peers_lock:
            for peer in self._peers.values():
                tasks.append(peer.send_have(index))
        await asyncio.gather(*tasks)

    def cancel_peer_loops(self):
        for peer in self._peers.values():
            peer.cancel_loop()

    async def handle_add_peer(self, peer: tuple[str, int]) -> Optional[Peer]:
        if self._torrent is None:
            return None

        async with self._peers_lock:
            if peer not in self._peers:
                newPeer = Peer(*peer, self._torrent, self._peer_id, self.get_bitfield)
                self._peers[peer] = newPeer
            return self._peers[peer]

    async def get_piece(self, index: int) -> bool:
        if self._torrent is None:
            return False

        if index >= self._torrent._bitfield_length:
            raise IndexError("Bitfield index out of bounds")

        bitfield_index = index // 8
        offset = index % 8

        mask = 1 << (7 - offset)

        async with self._my_bifield_lock:
            value = self._my_bitfield[bitfield_index] & mask

        return value != 0

    async def set_piece(self, index: int, new_value: bool = True):
        if self._torrent is None:
            return

        if index >= self._torrent._bitfield_length:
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

    async def handle_peer_request(
        self, index: int, begin: int, length: int
    ) -> Optional[bytes]:
        if self._torrent is None:
            return

        if (
            length > MAX_BLOCK_LENGTH
            or length < MIN_BLOCK_LENGTH
            or self._torrent._piece_length % length != 0
        ):
            return

        if not await self.get_piece(index):
            return

        data = await self._fm.read_piece(index)

        if data is None:
            raise IOError("Piece not found, but in bitfield")

        piece_begin = length * begin
        return data[piece_begin : piece_begin + length]

    async def handle_peer_piece(self, index: int, offset: int, data: bytes) -> None:
        if self._torrent is None:
            return

        need_to_write = False
        buf = b""

        async with self._blocks_pieces_lock:
            self._blocks_pieces[index][offset] = data

            piece_length = 0

            for block in self._blocks_pieces[index]:
                piece_length += len(block)

            # Default case
            if (
                index < self._torrent._piece_count - 1
                and piece_length == self._torrent._piece_length
            ) or (
                index == self._torrent._piece_count - 1
                and piece_length == self._torrent._length % self._torrent._piece_length
            ):  # Last piece case
                need_to_write = True
                print(need_to_write)

            if need_to_write:
                buf = b"".join(self._blocks_pieces[index])

                del self._blocks_pieces[index]

        if need_to_write:
            succesful = await self._fm.write_piece(index, buf)

            if not succesful:
                raise IOError("Unsuccesful write")

            await self.set_piece(index)

            await self.send_have(index)
