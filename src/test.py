from peersManager import PeersManager
import asyncio
from fileManager import FileManager

curr_hash: bytes


async def main():

    peersManager = PeersManager()
    peersManager.add_torrent("torrents/Fallout.S02E07.1080p.AMZN.WEBRip.AAC5.1.10bits.x265-Rapta.torrent")
    await peersManager.reannounce_trackers()
    print("\n\n\nFinished announce")
    await asyncio.sleep(30)
    print("Trying requests")
    await peersManager.request_piece_from_all_peers(1, 1)
    # await peersManager.request_piece_from_all_peers(264, 74)

    await asyncio.sleep(310)
    peersManager.cancel_peer_loops()


asyncio.run(main())
