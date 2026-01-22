from asyncio import Lock, StreamWriter, create_task
import asyncio
from asyncio.exceptions import IncompleteReadError
from asyncio.streams import StreamReader, StreamWriter
from asyncio.tasks import Task
from math import ceil
from struct import unpack
from typing import Optional
from globalVars import PIECE_LENGTH
import udpMessage


class Peer:
    _healthy: bool = False

    _am_chocking: bool
    _am_interested: bool
    _peer_choking: bool
    _peer_interested: bool

    _addr: str
    _port: int

    _loop: Optional[Task] = None

    _reader: Optional[StreamReader]
    _writer: Optional[StreamWriter] = None
    _writer_lock: Lock = Lock()

    _their_bitfield: bytearray
    _their_peer_id: bytes

    _running_requests: dict[tuple[int, int], Task] = dict()
    _running_requests_lock: Lock = Lock()
    _running_pieces: dict[tuple[int, int], Task] = dict()
    _running_pieces_lock: Lock = Lock()

    def __init__(self, addr: str, port: int, info_hash: bytes, peer_id: bytes, torrent_length: int, piece_length: int) -> None:
        self._am_chocking = True
        self._am_interested = False
        self._peer_choking = True
        self._peer_interested = False

        self._info_hash = info_hash
        self._peer_id = peer_id
        self._torrent_lngth = torrent_length
        self._piece_length = piece_length
        self._piece_count = ceil(torrent_length / piece_length)
        self._bitfield_length = ceil(self._piece_count / 8)
        self._their_bitfield = bytearray(self._bitfield_length)

        self._addr = addr
        self._port = port

    def __hash__(self) -> int:
        return hash(self._addr.encode() + bytes(self._port) + self._info_hash)

    async def restart(self, bitfield: bytearray, request_callback, piece_callback) -> None:
        if self._healthy:
            return
        self.cancel_loop()
        await self.close_connection()

        self._am_chocking = True
        self._am_interested = False
        self._peer_choking = True
        self._peer_interested = False

        await self.connect()
        await self.send_handshake()
        if not self._healthy:
            await self.close_connection()
            return
        self.send_bitfield(bitfield)

        if not self._healthy:
            await self.close_connection()
            return
        self._loop = create_task(self.listen_loop(request_callback, piece_callback))

    async def accept_from_server(self, reader: StreamReader, writer: StreamWriter, bitfield: bytearray, request_callback, piece_callback):
        self._reader = reader
        self._writer = writer

        self._healthy = True

        await self.send_handshake()

        if not self._healthy:
            await self.close_connection()
            return
        self.send_bitfield(bitfield)

        if not self._healthy:
            await self.close_connection()
            return
        self._loop = create_task(self.listen_loop(request_callback, piece_callback))

    def cancel_loop(self):
        if self._loop is None:
            return
        if not self._loop.done():
            self._loop.cancel()
        self._loop = None

    async def close_connection(self):
        if self._writer is None:
            return
        try:
            await self._writer.wait_closed()
        except ConnectionResetError:
            pass
        self._writer = None
        self._reader = None

    async def connect(self) -> None:
        self._healthy = True
        try:
            self._reader, self._writer = await asyncio.wait_for(asyncio.open_connection(self._addr, self._port), 15)
        except (TimeoutError, ConnectionRefusedError, OSError):
            self._healthy = False
            self.cancel_loop()
            await self.close_connection()

    async def send_message(self, packet: bytes):
        if not self._healthy or self._writer is None:
            return

        async with self._writer_lock:
            self._writer.write(packet)
            await self._writer.drain()

    async def send_handshake(self) -> None:
        if not self._healthy or self._writer is None or self._reader is None:
            return

        try:
            message = udpMessage.PeerHandshake(self._info_hash, self._peer_id)
            packet = message.to_bytes()

            await self.send_message(packet)

            try:
                response = await asyncio.wait_for(self._reader.readexactly(68), 10)
            except (TimeoutError, IncompleteReadError, ConnectionResetError):
                self._healthy = False
                self.cancel_loop()
                await self.close_connection()
                return

            self._their_peer_id = message.unpack(response)
        except (
                AssertionError,
                ConnectionResetError,
                ValueError,
                OSError
            ):
            self._healthy = False
            self.cancel_loop()
            await self.close_connection()

    def send_choke(self):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerChoke()
        packet = message.to_bytes()

        create_task(self.send_message(packet))

    def send_unchoke(self):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerUnChoke()
        packet = message.to_bytes()

        create_task(self.send_message(packet))

    def send_interested(self):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerInterested()
        packet = message.to_bytes()

        create_task(self.send_message(packet))

    def send_not_interested(self):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerNotInterested()
        packet = message.to_bytes()

        create_task(self.send_message(packet))

    def send_have(self, index: int):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerHave(index)
        packet = message.to_bytes()

        create_task(self.send_message(packet))

    def send_bitfield(self, bitfield: bytearray):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerBitfield(bitfield)
        packet = message.to_bytes()

        create_task(self.send_message(packet))

    async def send_request(self, index: int, offset: int):
        if not self._healthy or self._writer is None:
            return

        if not self.get_their_piece(index):
            return

        key = (index, offset)
        async with self._running_requests_lock:
            if key not in self._running_pieces:
                message = udpMessage.PeerRequest(index, offset)
                packet = message.to_bytes()

                self._running_requests[key] = create_task(self.send_message(packet))

    async def send_piece(self, index: int, offset: int, piece: bytes):
        if not self._healthy or self._writer is None:
            return

        key = (index, offset)
        async with self._running_pieces_lock:
            if key not in self._running_pieces:
                message = udpMessage.PeerPiece(index, offset, piece)
                packet = message.to_bytes()

                self._running_pieces[key] = create_task(self.send_message(packet))

    async def send_cancel(self, index: int, offset: int):
        if not self._healthy or self._writer is None:
            return

        key = (index, offset)
        async with self._running_pieces_lock:
            if key not in self._running_pieces:
                message = udpMessage.PeerCancel(index, offset)
                packet = message.to_bytes()

                create_task(self.send_message(packet))

    def send_port(self):
        raise NotImplementedError()

    async def cancel_request(self, index: int, offset: int):
        async with self._running_requests_lock:
            key = (index, offset)

            if key in self._running_requests:
                create_task(self.send_cancel(index, offset)) # We could do this only because TCP orders packets

                self._running_requests[key].cancel()
                del self._running_requests[key]

    async def cancel_piece(self, index: int, offset: int):
        async with self._running_pieces_lock:
            key = (index, offset)

            if key in self._running_pieces:
                self._running_pieces[key].cancel()
                del self._running_pieces[key]

    def get_their_piece(self, index: int) -> bool:
        if index >= self._piece_count:
            raise IndexError("Bitfield index out of bounds")

        bitfield_index = index // 8
        offset = index % 8

        mask = (1 << (7 - offset))
        value = self._their_bitfield[bitfield_index] & mask

        return value != 0

    def set_their_piece(self, index: int, new_value: bool=True):
        if index >= self._piece_count:
            raise IndexError("Bitfield index out of bounds")

        bitfield_index = index // 8
        offset = index % 8

        mask = (1 << (7 - offset))

        if new_value == 1:
            new_byte = self._their_bitfield[bitfield_index] | mask
        else:
            mask ^= 0xFF
            new_byte = self._their_bitfield[bitfield_index] & mask

        self._their_bitfield[bitfield_index] = new_byte

    async def handle_request(self, index: int, offset: int, length: int, request_callback):
        requested_piece: bytes = await request_callback(index, offset, length)

        await self.send_piece(index, offset, requested_piece)

    async def handle_piece(self, data: bytes, piece_callback):
        # TODO:
        return_data = await piece_callback(data)

        if return_data:
            self.send_have(return_data)

    async def listen_loop(self, request_callback, piece_callback) -> None:
        if not self._healthy:
            return
        print("Started event loop", self._addr, self._port)

        while True:
            if self._writer is None or self._reader is None or not self._healthy:
                break

            try:
                data = await asyncio.wait_for(self._reader.readexactly(4), 120)
            except TimeoutError as e:
                print("TIMEOUT ERROR", self._addr, self._port, e)
                self._healthy = False
                await self.close_connection()
                self.cancel_loop()
                break
            except (IncompleteReadError, ConnectionResetError) as e:
                print("LOOP ERROR", self._addr, self._port, e)
                self._healthy = False
                await self.close_connection()
                self.cancel_loop()
                break
            except Exception as e:
                print("UNKNOWN LOOP ERROR", self._addr, self._port, e)
                self._healthy = False
                await self.close_connection()
                self.cancel_loop()
                break

            (length, ) = unpack("!L", data)
            if length == 0:
                continue

            data = await asyncio.wait_for(self._reader.readexactly(1), 5)
            (msg_id,) = unpack("!B", data)

            message_id = -1
            try:
                message_id = udpMessage.MessageTypes(msg_id)
            except ValueError:
                print("Unknown msg_id")
                self._healthy = False
                await self.close_connection()
                self.cancel_loop()
                break

            match message_id:
                case udpMessage.MessageTypes.choke:
                    self._peer_choking = True
                case udpMessage.MessageTypes.unchoke:
                    self._peer_choking = False
                case udpMessage.MessageTypes.interested:
                    self._peer_interested = True
                case udpMessage.MessageTypes.not_interested:
                    self._peer_interested = False

                case udpMessage.MessageTypes.have:
                    if length != 5:
                        raise ValueError("Invalid message length")

                    data = await asyncio.wait_for(self._reader.readexactly(length - 1), 5)
                    (index,) = unpack("!L", data)
                    self.set_their_piece(index)

                case udpMessage.MessageTypes.request:
                    if length != 13:
                        raise ValueError("Invalid message length")

                    data = await asyncio.wait_for(self._reader.readexactly(length - 1), 5)
                    (index, begin, length,) = unpack("!L", data[:12])
                    create_task(self.handle_request(index, begin, length, request_callback))

                case udpMessage.MessageTypes.cancel:
                    if length != 13:
                        raise ValueError("Invalid message length")

                    data = await asyncio.wait_for(self._reader.readexactly(length - 1), 5)
                    (index, offset,) = unpack("!L", data[:8])

                    create_task(self.cancel_piece(index, offset))

                case udpMessage.MessageTypes.bitfield:
                    if length != 1 + self._bitfield_length:
                        raise ValueError("Invalid message length")

                    data = await asyncio.wait_for(self._reader.readexactly(length - 1), 5)
                    self._their_bitfield = bytearray(data)
                    print(self._addr, self._port, self._their_bitfield.hex())

                case udpMessage.MessageTypes.piece:
                    if length != 9 + PIECE_LENGTH:
                        raise ValueError("Invalid message length")

                    data = await asyncio.wait_for(self._reader.readexactly(length - 1), 5)
                    create_task(self.handle_piece(data, piece_callback))

                case udpMessage.MessageTypes.port:
                    # Not implemented
                    continue
                case _:
                    print(message_id)
                    raise ValueError("Invalid message id")
