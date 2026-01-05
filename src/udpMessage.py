from random import randint
from enum import Enum
import struct
from datetime import datetime, timedelta
from typing import Optional
import asyncio
from globalVars import PORT


def pack(*data):
    assert len(data) % 2 == 0

    format = "!" + "".join(data[::2])
    info = data[1::2]
    return struct.pack(format, *info)

class DatagramReaderProtocol(asyncio.DatagramProtocol):

    def __init__(self):
        self._buffer = bytearray()
        self._waiter: Optional[asyncio.Future] = None
        self._connection_lost = False
        self._exception: Optional[Exception] = None

    def connection_made(self, transport: asyncio.DatagramTransport):
        self.transport = transport

    async def recv(self) -> bytes:
        if self._waiter is not None:
            raise RuntimeError("Another coroutine is already waiting for incoming data")

        if self._exception is not None:
            exception = self._exception
            self._exception = None
            raise exception

        if self._connection_lost:
            raise ConnectionResetError("Connection lost")

        if not self._buffer:
            self._waiter = asyncio.Future()
            try:
                await self._waiter
            finally:
                self._waiter = None

        buffer = self._buffer
        self._buffer = bytearray()
        return bytes(buffer)

    def _wakeup_waiter(self):
        if self._waiter is not None:
            self._waiter.set_result(None)

    def datagram_received(self, data: bytes, addr: tuple):
        self._buffer.extend(data)
        self._wakeup_waiter()

    def error_received(self, exc: Exception):
        self._exception = exc
        self._wakeup_waiter()

    def connection_lost(self, exc: Exception | None):
        self._connection_lost = True
        self._exception = exc
        self._wakeup_waiter()

async def send_message(packet: bytes, transport: asyncio.DatagramTransport, protocol: DatagramReaderProtocol, repeat: int=4):
    # In documentation resending every 15 * 2 ^ n from 0 to 8 (inclusive)
    for n in range(repeat):
        transport.sendto(packet)

        try:
            response = await asyncio.wait_for(protocol.recv(), 15 * 2**n)
        except TimeoutError:
            continue
        break
    else:
        return b""
    return response

class UDPMessage:
    message = b""

    def to_bytes(self):
        return self.message

    def unpack(self, packet: bytes):
        raise NotImplementedError()


class TrackerConnectRequest(UDPMessage):
    _transaction_id: int

    def __init__(self):
        """
        Offset  Size            Name            Value
        0       32-bit integer  action          0 // connect
        4       32-bit integer  transaction_id
        8       64-bit integer  connection_id
        16
        """
        self._transaction_id = randint(0, 2**32 - 1)
        self.message = pack("Q", 0x41727101980, "L", 0, "L", self._transaction_id)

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

        action = int.from_bytes(packet[:4], "big", signed=False)
        transction_id = int.from_bytes(packet[4:8], "big", signed=False)
        connection_id = int.from_bytes(packet[8:16], "big", signed=False)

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


class TrackerAnnounceRequest(UDPMessage):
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

        self.message = pack(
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

        action = int.from_bytes(packet[:4], "big", signed=False)
        transction_id = int.from_bytes(packet[4:8], "big", signed=False)

        if self._transaction_id != transction_id:
            raise ValueError("Transacition id doesnt match")

        if action != 1:
            raise ValueError("Action is not announce")

        peers = []
        for i in range(20, len(packet), 6):
            i1, i2, i3, i4 = packet[i : i + 4]
            ip: bytes = f"{i1}.{i2}.{i3}.{i4}".encode()

            port: int = struct.unpack("!H", packet[i + 4 : i + 6])[0]
            peers.append((ip, port))

        return peers
