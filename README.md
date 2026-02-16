# zuTorrent

ZuTorrent was built as a opportunity to learn the BitTorrent protocol. Rather than wrapping existing libraries, every component—from the Bencode parser to the peer wire protocol and tracker communication—was implemented manually using Python's asyncio.

## Installation

```bash
git clone git@github.com:proexidno/zuTorrent.git zuTorrent
cd zuTorrent

python -m venv .venv
source ./.venv/bin/activate
pip install -r requirements.txt
```

## Usage

```bash
zuTorrent [-h] [--verion] <torrent_file> [download_directory]
```

### Arguments

|Argument|Default|Description|
|---|---|---|
|torrent_file|-|Path to the .torrent file you wish to download.|
|download_directory|./|The directory where downloaded files will be saved. If omitted, files are saved to the current working directory.|
|--help|-|Show the help message.|
|--version|-|Show the program version number.|
