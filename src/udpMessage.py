from random import randint
from enum import Enum
from struct import unpack, pack
from datetime import datetime, timedelta
from typing import Deque, Optional
import asyncio
from globalVars import BLOCK_LENGTH, PORT


def msgPack(*data):
    assert len(data) % 2 == 0

    format = "!" + "".join(data[::2])
    info = data[1::2]
    return pack(format, *info)


class DatagramReaderProtocol(asyncio.DatagramProtocol):

    def __init__(self):
        self._messages: Deque[bytes] = Deque()
        self._waiter: Optional[asyncio.Future] = None
        self._connection_lost: bool = False
        self._exception: Optional[Exception] = None

    def connection_made(self, transport: asyncio.DatagramTransport):
        self._transport = transport

    def pending_response(self) -> int:
        return len(self._messages)

    def flush(self) -> None:
        self._messages.clear()

    async def send_recieve(self, packet: bytes, repeat: int = 4) -> bytes:
        # In documentation resending every 15 * 2 ^ n from 0 to 8 (inclusive)
        for n in range(repeat):
            self._transport.sendto(packet)

            try:
                response = await asyncio.wait_for(self.recv(), 15 * 2**n)
            except (TimeoutError, ConnectionRefusedError):
                continue
            break
        else:
            return b""
        return response

    async def recv(self) -> bytes:
        if self._waiter is not None:
            raise RuntimeError("Another coroutine is already waiting for incoming data")

        if self._messages:
            return self._messages.popleft()

        if self._exception is None and not self._connection_lost:
            self._waiter = asyncio.Future()
            try:
                await self._waiter
            finally:
                self._waiter = None

        if self._exception is not None:
            exception = self._exception
            self._exception = None
            raise exception
        if self._connection_lost:
            raise ConnectionResetError("Connection lost")

        return self._messages.popleft()

    def _wakeup_waiter(self):
        if self._waiter is not None:
            self._waiter.set_result(None)

    def datagram_received(self, data: bytes, addr: tuple):
        self._messages.append(data)
        self._wakeup_waiter()

    def error_received(self, exc: Exception):
        self._exception = exc
        self._wakeup_waiter()

    def connection_lost(self, exc: Exception | None):
        self._connection_lost = True
        self._exception = exc
        self._wakeup_waiter()


class Message:
    message = b""

    def to_bytes(self):
        return self.message

    def unpack(self, packet: bytes):
        raise NotImplementedError()


class TrackerConnectRequest(Message):
    _transaction_id: int

    def __init__(self):
        """
        0       64-bit integer  protocol_id     0x41727101980 // magic constant
        8       32-bit integer  action          0 // connect
        12      32-bit integer  transaction_id
        16
        """
        self._transaction_id = randint(0, 2**32 - 1)
        self.message = msgPack("Q", 0x41727101980, "L", 0, "L", self._transaction_id)

    def unpack(self, packet: bytes):
        """
        1. Receive the packet.
        2. Check whether the packet is at least 16 bytes.
        3. Check whether the transaction ID is equal to the one you chose.
        4. Check whether the action is connect.
        5. Store the connection ID for future use.

        Offset  Size            Name            Value
        0       32-bit integer  action          0 // connect
        4       32-bit integer  transaction_id
        8       64-bit integer  connection_id
        16
        """
        if len(packet) < 16:
            raise ValueError("Unexpected length of packet")

        (
            action,
            transction_id,
            connection_id,
        ) = unpack("!LLQ", packet[:16])

        if self._transaction_id != transction_id:
            raise ValueError("Transacition id doesnt match")

        if action != 0:
            raise ValueError("Action is not connect")

        valid_until = datetime.now() + timedelta(minutes=1)
        valid_until_ts = valid_until.timestamp()
        return connection_id, valid_until_ts


class TrackerAnnnounceEvent(Enum):
    NONE = 0
    COMPLETED = 1
    STARTED = 2
    STOPPED = 3


class TrackerAnnounceRequest(Message):
    _transaction_id: int
    _connection_id: int

    def __init__(
        self,
        connection_id: int,
        info_hash: bytes,
        peer_id: bytes,
        downloaded: int,
        uploaded: int,
        left: int,
        event: TrackerAnnnounceEvent,
    ):
        """
        Offset  Size            Name            Value
        0       64-bit integer  connection_id
        8       32-bit integer  action          1 // announce
        12      32-bit integer  transaction_id
        16      20-byte string  info_hash
        36      20-byte string  peer_id
        56      64-bit integer  downloaded
        64      64-bit integer  left
        72      64-bit integer  uploaded
        80      32-bit integer  event           0 // 0: none; 1: completed; 2: started; 3: stopped
        84      32-bit integer  IP address      0 // default
        88      32-bit integer  key
        92      32-bit integer  num_want        -1 // default
        96      16-bit integer  port
        98
        """
        self._transaction_id = randint(0, 2**32 - 1)
        self._connection_id = connection_id
        self._info_hash = info_hash
        self._peer_id = peer_id

        assert len(self._info_hash) == 20
        assert len(self._peer_id) == 20

        self.message = msgPack(
            "Q",
            self._connection_id,
            "L",
            1,  # action announce
            "L",
            self._transaction_id,
            "20s",
            self._info_hash,
            "20s",
            self._peer_id,
            "Q",
            downloaded,
            "Q",
            left,
            "Q",
            uploaded,
            "L",
            event.value,
            "L",
            0,  # IP
            "L",
            0,  # key
            "l",
            -1,  # num_want
            "H",
            PORT,
        )

    def unpack(self, packet: bytes):
        """
        1. Receive the packet.
        2. Check whether the packet is at least 20 bytes.
        3. Check whether the transaction ID is equal to the one you chose.
        4. Check whether the action is announce.
        5. Do not announce again until interval seconds have passed or an event has occurred.

        Offset      Size            Name            Value
        0           32-bit integer  action          1 // announce
        4           32-bit integer  transaction_id
        8           32-bit integer  interval
        12          32-bit integer  leechers
        16          32-bit integer  seeders
        20 + 6 * n  32-bit integer  IP address
        24 + 6 * n  16-bit integer  TCP port
        20 + 6 * N
        """
        if len(packet) < 20:
            raise ValueError("Unexpected length of packet")

        (
            action,
            transction_id,
        ) = unpack("!LL", packet[:8])

        if self._transaction_id != transction_id:
            raise ValueError("Transacition id doesnt match")

        if action != 1:
            raise ValueError("Action is not announce")

        (interval,) = unpack("!L", packet[12:16])

        peers = []
        for i in range(20, len(packet), 6):
            i1, i2, i3, i4 = packet[i : i + 4]
            ip: str = f"{i1}.{i2}.{i3}.{i4}"

            (port,) = unpack("!H", packet[i + 4 : i + 6])
            peers.append((ip, port))

        return peers, interval


HANDSHAKE_PSTR_V1 = b"BitTorrent protocol"
HANDSHAKE_PSTR_LEN = len(HANDSHAKE_PSTR_V1)


class PeerHandshake(Message):
    _info_hash: bytes
    _peer_id: bytes

    def __init__(
        self, info_hash: bytes, peer_id: bytes = b"-ZZ0007-000000000000"
    ) -> None:
        """
        handshake: <pstrlen><pstr><reserved><info_hash><peer_id>

            - pstrlen: string length of <pstr>, as a single raw byte
            - pstr: string identifier of the protocol
            - reserved: eight (8) reserved bytes.
            - info_hash: 20-byte SHA1 hash of the info key in the metainfo file.
            - peer_id: 20-byte string used as a unique ID for the client.
        """

        self._info_hash = info_hash
        self._peer_id = peer_id

        assert len(self._info_hash) == 20
        assert len(self._peer_id) == 20

        self.message = msgPack(
            "B",
            HANDSHAKE_PSTR_LEN,
            f"{HANDSHAKE_PSTR_LEN}s",
            HANDSHAKE_PSTR_V1,
            "Q",
            0,  # reserved 8 bytes
            "20s",
            self._info_hash,
            "20s",
            self._peer_id,
        )

    def unpack(self, packet: bytes):
        assert len(packet) == 49 + HANDSHAKE_PSTR_LEN

        (pstrlen,) = unpack("!B", packet[0:1])

        assert pstrlen == HANDSHAKE_PSTR_LEN
        handshake_pstr = packet[1 : 1 + pstrlen]
        assert handshake_pstr == HANDSHAKE_PSTR_V1

        start_info_hash = 1 + HANDSHAKE_PSTR_LEN + 8
        if packet[start_info_hash : start_info_hash + 20] != self._info_hash:
            raise ValueError("Info hash doesnt match")

        start_peer_id = start_info_hash + 20
        peer_id = packet[start_peer_id : start_peer_id + 20]

        return peer_id


class MessageTypes(Enum):
    choke = 0
    unchoke = 1
    interested = 2
    not_interested = 3
    have = 4
    bitfield = 5
    request = 6
    piece = 7
    cancel = 8
    port = 9


class PeerKeepAlive(Message):
    def __init__(self) -> None:
        """
        <length prefix><message ID><payload>

        keep-alive: <len=0000>
        """

        self.message = msgPack("L", 0)


class PeerChoke(Message):
    def __init__(self) -> None:
        """
        <length prefix><message ID><payload>

        choke: <len=0001><id=0>
        """

        self.message = msgPack("L", 1, "B", MessageTypes.choke.value)


class PeerUnChoke(Message):
    def __init__(self) -> None:
        """
        <length prefix><message ID><payload>

        unchoke: <len=0001><id=1>
        """

        self.message = msgPack("L", 1, "B", MessageTypes.unchoke.value)


class PeerInterested(Message):
    def __init__(self) -> None:
        """
        <length prefix><message ID><payload>

        interested: <len=0001><id=2>
        """

        self.message = msgPack("L", 1, "B", MessageTypes.interested.value)


class PeerNotInterested(Message):
    def __init__(self) -> None:
        """
        <length prefix><message ID><payload>

        not interested: <len=0001><id=3>
        """

        self.message = msgPack("L", 1, "B", MessageTypes.not_interested.value)


class PeerHave(Message):
    _piece_index: int

    def __init__(self, piece_index: int) -> None:
        """
        <length prefix><message ID><payload>

        have: <len=0005><id=4><piece index>
        """
        self._piece_index = piece_index

        self.message = msgPack(
            "L", 5, "B", MessageTypes.have.value, "L", self._piece_index
        )


class PeerBitfield(Message):
    def __init__(self, bitfield: bytearray) -> None:
        """
        <length prefix><message ID><payload>

        bitfield: <len=0001+X><id=5><bitfield>

        The bitfield message is variable length, where X is the length of the bitfield. The payload is a bitfield representing the pieces that have been successfully downloaded. The high bit in the first byte corresponds to piece index 0. Bits that are cleared indicated a missing piece, and set bits indicate a valid and available piece. Spare bits at the end are set to zero.

        Some clients (Deluge for example) send bitfield with missing pieces even if it has all data. Then it sends rest of pieces as have messages. They are saying this helps against ISP filtering of BitTorrent protocol. It is called lazy bitfield.

        A bitfield of the wrong length is considered an error. Clients should drop the connection if they receive bitfields that are not of the correct size, or if the bitfield has any of the spare bits set.
        """

        self.message = msgPack(
            "L", 1 + len(bitfield), "B", 5, f"{len(bitfield)}s", bytes(bitfield)
        )


class PeerRequest(Message):
    _piece_index: int
    _offset: int

    def __init__(self, piece_index: int, offset: int, length: int = BLOCK_LENGTH) -> None:
        """
        <length prefix><message ID><payload>

        request: <len=0013><id=6><index><begin><length>

        The request message is fixed length, and is used to request a block. The payload contains the following information:

            - index: integer specifying the zero-based piece index
            - begin: integer specifying the zero-based byte offset within the piece
            - length: integer specifying the requested length.
        """
        self._piece_index = piece_index
        self._offset = offset

        self.message = msgPack(
            "I",
            13,
            "B",
            MessageTypes.request.value,
            "I",
            self._piece_index,
            "I",
            self._offset,
            "I",
            length,
        )


class PeerPiece(Message):
    _piece_index: int
    _offset: int
    _length: int
    _block: bytes

    def __init__(self, piece_index: int, offset: int, block: bytes) -> None:
        """
        <length prefix><message ID><payload>

        piece: <len=0009+X><id=7><index><begin><block>

        The piece message is variable length, where X is the length of the block. The payload contains the following information:

            - index: integer specifying the zero-based piece index
            - begin: integer specifying the zero-based byte offset within the piece
            - block: block of data, which is a subset of the piece specified by index.
        """

        self._piece_index = piece_index
        self._offset = offset
        self._length = len(block)
        self._block = block

        self.message = msgPack(
            "L",
            9 + self._length,
            "B",
            MessageTypes.piece.value,
            "L",
            self._piece_index,
            "L",
            self._offset,
            f"{self._length}s",
            block,
        )


class PeerCancel(Message):
    def __init__(self, piece_index: int, offset: int) -> None:
        """
        <length prefix><message ID><payload>

        cancel: <len=0013><id=8><index><begin><length>

        The cancel message is fixed length, and is used to cancel block requests. The payload is identical to that of the "request" message. It is typically used during "End Game".
        """
        self._piece_index = piece_index
        self._offset = offset

        self.message = msgPack(
            "L",
            13,
            "B",
            MessageTypes.cancel.value,
            "L",
            self._piece_index,
            "L",
            self._offset,
            "L",
            2**14,
        )


class PeerPort(Message):
    def __init__(self) -> None:
        """
        <length prefix><message ID><payload>

        port: <len=0003><id=9><listen-port>

        The port message is sent by newer versions of the Mainline that implements a DHT tracker. The listen port is the port this peer's DHT node is listening on. This peer should be inserted in the local routing table (if DHT tracker is supported).
        """

        raise NotImplementedError()
