import asyncio
import argparse
from bittorrent import ZuTorrent

curr_hash: bytes


async def main(torrent_file_path: str, torrent_root: str):

    bittorrent = ZuTorrent()
    await bittorrent.add_torrent(torrent_file_path, torrent_root)

    await bittorrent.start()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="A asyncio-based BitTorrent client.", prog="zuTorrent"
    )
    parser.add_argument("--verion", action="version", version="%(prog)s 0.1.0")
    parser.add_argument(
        "torrent_file_path", help="Path to the .torrent file to download"
    )
    parser.add_argument(
        "torrent_root",
        nargs="?",
        default="./",
        help="Directory to save downloaded files (default: ./)",
    )
    args = parser.parse_args()

    asyncio.run(main(args.torrent_file_path, args.torrent_root))
