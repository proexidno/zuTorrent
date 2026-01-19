from asyncio import Lock, StreamWriter, create_task
import asyncio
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

    _reader: StreamReader
    _writer: Optional[StreamWriter] = None
    _writer_lock: Lock = Lock()

    _their_bitfield: bytearray
    _their_peer_id: bytes

    _running_requests: dict[tuple[int, int], Task] = dict()
    _running_requests_lock: Lock = Lock()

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
        self._their_bitfield = bytearray(ceil(self._piece_count / 8))


        self._addr = addr
        self._port = port

    def __hash__(self) -> int:
        return hash(self._addr.encode() + bytes(self._port) + self._info_hash)

    async def restart(self, request_callback, piece_callback) -> None:
        if self._healthy:
            return
        self.cancel_loop()
        self._am_chocking = True
        self._am_interested = False
        self._peer_choking = True
        self._peer_interested = False

        await self.connect()
        await self.send_handshake(self._info_hash, self._peer_id)
        self._loop = create_task(self.listen_loop(request_callback, piece_callback))

    def cancel_loop(self):
        if self._loop is None:
            return
        self._loop.cancel()
        self._loop = None

    def close_connection(self):
        if self._writer is None:
            return
        self._writer.close()


    async def connect(self) -> None:
        self._healthy = True
        try:
            self._reader, self._writer = await asyncio.wait_for(asyncio.open_connection(self._addr, self._port), 10)
        except TimeoutError:
            self.close_connection()
            self._healthy = False
        except (ConnectionRefusedError, OSError):
            self.close_connection()
            self._healthy = False
        finally:
            pass

    async def send_message(self, packet: bytes):
        if not self._healthy or self._writer is None:
            return

        async with self._writer_lock:
            self._writer.write(packet)
            await self._writer.drain()

    async def send_handshake(self, info_hash: bytes, peer_id: bytes) -> None:
        if not self._healthy or self._writer is None:
            return

        try:
            message = udpMessage.PeerHandshake(info_hash, peer_id)
            packet = message.to_bytes()

            await self.send_message(packet)

            try:
                response = await asyncio.wait_for(self._reader.read(), 10)
            except TimeoutError:
                self._healthy = False
                self.close_connection()
                return

            self._their_peer_id = message.unpack(response)
        except AssertionError:
            # print("ERROR:", self._addr, self._port, "Timeout error")
            self._healthy = False
        except (
                ConnectionResetError,
                ValueError,
                OSError
            ):
            self._healthy = False
        finally:
            pass

    async def send_piece(self, index: int, offset: int, piece: bytes):
        async with self._running_requests_lock:
            key = (index, offset)

            if key not in self._running_requests:
                message = udpMessage.PeerPiece(index, offset, piece)
                packet = message.to_bytes()

                self._running_requests[key] = create_task(self.send_message(packet))

    async def send_have(self, index: int):
        message = udpMessage.PeerHave(index)
        packet = message.to_bytes()

        create_task(self.send_message(packet))

    async def cancel_piece(self, index: int, offset: int):
        async with self._running_requests_lock:
            key = (index, offset)

            if key in self._running_requests:
                self._running_requests[key].cancel()
                del self._running_requests[key]

    def get_their_piece(self, index: int) -> bool:
        if index >= self._piece_count:
            raise IndexError("Bitfield index out of bounds")

        bitfield_index = index // 8
        offset = index % 8

        mask = (1 << (8 - offset))
        value = self._their_bitfield[bitfield_index] & mask

        return value != 0

    def set_their_piece(self, index: int, new_value: bool=True):
        if index >= self._piece_count:
            raise IndexError("Bitfield index out of bounds")

        bitfield_index = index // 8
        offset = index % 8

        mask = (1 << (8 - offset))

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
            create_task(self.send_have(return_data))

    async def listen_loop(self, request_callback, piece_callback) -> None:
        if not self._healthy:
            return
        print("Started event loop", self._addr, self._port)

        while True:
            try:

                data = await asyncio.wait_for(self._reader.readexactly(4), 120)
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
                        if length != 1 + self._piece_count:
                            raise ValueError("Invalid message length")

                        data = await asyncio.wait_for(self._reader.readexactly(length - 1), 5)
                        self._their_bitfield = bytearray(data)

                    case udpMessage.MessageTypes.piece:
                        if length != 9 + PIECE_LENGTH:
                            raise ValueError("Invalid message length")

                        data = await asyncio.wait_for(self._reader.readexactly(length - 1), 5)
                        create_task(self.handle_piece(data, piece_callback))

                    case udpMessage.MessageTypes.port:
                        # Not implemented
                        continue

                    case _:
                        raise ValueError("Invalid message id")


            # except asyncio.CancelledError:
            finally:
                pass


