from asyncio.tasks import sleep
import struct
from typing import cast
from peersManager import PeersManager
from trackerAnnouncer import Announcer
import asyncio
from torrent import Torrent
import udpMessage

curr_hash: bytes


async def main():

    peersManager = PeersManager()
    peersManager.add_torrent("torrents/ADA06433856C8F5845FEED8B65BE0E72E1B1787A.torrent")
    peer = await peersManager.handle_add_peer(("127.0.0.1", 6881))
    if peer is None:
        return

    await peer.restart(peersManager._my_bitfield, peersManager.handle_peer_request, peersManager.handle_peer_piece)

    await asyncio.sleep(300)
    peersManager.cancel_peer_loops()


asyncio.run(main())
