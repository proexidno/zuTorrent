from asyncio import Server, start_server, StreamReader, StreamWriter
from typing import Optional
from globalVars import PORT
from peer import Peer
from torrent import Torrent

class PeerServer:

    _peer_id: bytes
    _torrent: Torrent
    _server: Optional[Server]

    def __init__(self, peer_id: bytes, handle_add_peer, get_bitfield, request_callback, piece_callback) -> None:
        self._peer_id = peer_id

        self.add_peer = handle_add_peer
        self.get_bitfield = get_bitfield
        self.request_callback = request_callback
        self.piece_callback = piece_callback

    async def _accept(self, reader: StreamReader, writer: StreamWriter):
        peer = writer.get_extra_info("peername")

        newPeer = await self.add_peer(peer)
        if newPeer is None:
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionResetError:
                pass
            return

        await newPeer.accept_from_server(reader, writer, await self.get_bitfield, self.request_callback, self.piece_callback)

    async def start(self):
        try:
            self._server = await start_server(self._accept, port=PORT)
        finally:
            pass
