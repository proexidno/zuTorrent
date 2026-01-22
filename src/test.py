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

    responses = await peersManager.reannounce_trackers()
    await asyncio.sleep(310)
    peersManager.cancel_peer_loops()


asyncio.run(main())
