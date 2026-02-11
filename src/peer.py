from asyncio import Lock, StreamWriter, create_task
import asyncio
from asyncio.exceptions import IncompleteReadError
from asyncio.streams import StreamReader, StreamWriter
from asyncio.tasks import Task
from struct import unpack
from typing import Optional
from globalVars import BLOCK_LENGTH
import udpMessage
from torrent import Torrent


class Peer:
    _healthy: bool = False

    _am_chocking: bool = True
    _am_interested: bool = False
    _peer_choking: bool = True
    _peer_interested: bool = False

    _addr: str
    _port: int

    _loop: Optional[Task] = None

    _reader: Optional[StreamReader]
    _writer: Optional[StreamWriter] = None
    _writer_lock: Lock = Lock()

    _their_bitfield: bytearray
    _their_peer_id: bytes

    _running_requests: set[tuple[int, int]] = set()
    _max_running_requests: int = 25
    _running_requests_lock: Lock = Lock()

    _running_pieces: dict[tuple[int, int], Task] = dict()
    _running_pieces_lock: Lock = Lock()

    _peer_downloaded: int = 0
    _peer_uploaded: int = 0
    _stats_lock: Lock = Lock()

    def __init__(
        self, addr: str, port: int, torrent: Torrent, peer_id: bytes, get_bitfield
    ) -> None:
        self._addr = addr
        self._port = port

        self._torrent = torrent

        self._peer_id = peer_id

        self.get_bitfield = get_bitfield

        self._their_bitfield = bytearray(self._torrent._bitfield_length)

    def __hash__(self) -> int:
        return hash(self._addr.encode() + bytes(self._port) + self._torrent._info_hash)

    async def restart(self, request_callback, piece_callback) -> None:
        if self._healthy:
            return
        await self.close_connection()
        self.cancel_loop()

        self._am_chocking = True
        self._am_interested = False
        self._peer_choking = True
        self._peer_interested = False

        await self.connect()
        await self.send_handshake()
        if not self._healthy:
            await self.close_connection()
            return

        self.send_bitfield(await self.get_bitfield())
        if not self._healthy:
            await self.close_connection()
            return

        self._loop = create_task(self.listen_loop(request_callback, piece_callback))
        self.send_unchoke()

    async def accept_from_server(
        self,
        reader: StreamReader,
        writer: StreamWriter,
        request_callback,
        piece_callback,
    ):
        self._am_chocking = True
        self._am_interested = False
        self._peer_choking = True
        self._peer_interested = False

        self._reader = reader
        self._writer = writer

        self._healthy = True

        await self.send_handshake()

        if not self._healthy:
            await self.close_connection()
            self.cancel_loop()
            return
        self.send_bitfield(await self.get_bitfield())

        if not self._healthy:
            await self.close_connection()
            self.cancel_loop()
            return
        self._loop = create_task(self.listen_loop(request_callback, piece_callback))
        self.send_unchoke()

    def cancel_loop(self):
        if self._loop is None:
            return

        if not self._loop.done():
            self._loop.cancel()
        self._loop = None

    async def close_connection(self):
        if self._writer is None:
            return

        self._writer.close()
        try:
            await self._writer.wait_closed()
        except BrokenPipeError, ConnectionResetError:
            pass

        self._writer = None
        self._reader = None

    async def connect(self) -> None:
        self._healthy = True
        try:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(self._addr, self._port), 2
            )
        except TimeoutError, ConnectionRefusedError, OSError:
            self._healthy = False
            self.cancel_loop()
            await self.close_connection()

    async def send_message(self, packet: bytes):
        async with self._writer_lock:
            if not self._healthy or self._writer is None:
                return
            self._writer.write(packet)
            try:
                await self._writer.drain()
            except ConnectionResetError:
                self._healthy = False
                await self.close_connection()
                self.cancel_loop()

    async def send_handshake(self) -> None:
        if not self._healthy or self._writer is None or self._reader is None:
            return

        try:
            message = udpMessage.PeerHandshake(self._torrent._info_hash, self._peer_id)
            packet = message.to_bytes()

            await self.send_message(packet)

            try:
                response = await asyncio.wait_for(self._reader.readexactly(68), 10)
            except TimeoutError, IncompleteReadError:
                self._healthy = False
                await self.close_connection()
                self.cancel_loop()
                return

            self._their_peer_id = message.unpack(response)
        except AssertionError, ConnectionResetError, ValueError, OSError:
            self._healthy = False
            await self.close_connection()
            self.cancel_loop()

    def send_keep_alive(self):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerKeepAlive()
        packet = message.to_bytes()

        create_task(self.send_message(packet))

    def send_choke(self):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerChoke()
        packet = message.to_bytes()

        create_task(self.send_message(packet))
        self._am_chocking = True

    def send_unchoke(self):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerUnChoke()
        packet = message.to_bytes()

        create_task(self.send_message(packet))
        self._am_chocking = False

    def send_interested(self):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerInterested()
        packet = message.to_bytes()

        create_task(self.send_message(packet))
        self._am_interested = True

    def send_not_interested(self):
        if not self._healthy or self._writer is None:
            return

        message = udpMessage.PeerNotInterested()
        packet = message.to_bytes()

        create_task(self.send_message(packet))
        self._am_interested = False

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

    async def remove_running_request(self, index: int, offset: int):
        key = (index, offset)

        async with self._running_requests_lock:
            if key in self._running_requests:
                self._running_requests.remove(key)

    def available_for_request(self, index) -> bool:
        if not self._healthy or self._writer is None:
            return False

        if not self.get_their_piece(index):
            return False

        if not self._am_interested or self._peer_choking:
            return False

        if len(self._running_requests) >= self._max_running_requests:
            return False
        return True

    async def send_request(self, index: int, offset: int):
        if not self._healthy or self._writer is None:
            return False

        if not self.get_their_piece(index):
            return False

        if not self._am_interested or self._peer_choking:
            return False

        key = (index, offset)
        length = BLOCK_LENGTH

        if index == self._torrent._piece_count - 1 and offset == self._torrent._last_block_offset:
            length = self._torrent._last_block_length

        async with self._running_requests_lock:
            if len(self._running_requests) >= self._max_running_requests:
                return False

            if key not in self._running_requests:
                message = udpMessage.PeerRequest(index, offset, length)
                packet = message.to_bytes()

                await self.send_message(packet)

                self._running_requests.add(key)
            return True

    async def send_piece(self, index: int, offset: int, piece: bytes):
        if not self._healthy or self._writer is None:
            return False

        if not self._peer_interested or self._am_chocking:
            return False

        key = (index, offset)

        async with self._running_pieces_lock:
            if key not in self._running_pieces:
                self._running_pieces[key] = create_task(
                    self.send_piece_then_delete(index, offset, piece)
                )

    async def send_cancel(self, index: int, offset: int):
        if not self._healthy or self._writer is None:
            return

        async with self._running_requests_lock:
            key = (index, offset)

            if key in self._running_requests:
                message = udpMessage.PeerCancel(index, offset)
                packet = message.to_bytes()

                await self.send_message(
                    packet
                )  # We could do this only because TCP orders packets
                self._running_requests.remove(key)

    def send_port(self):
        raise NotImplementedError()

    async def cancel_piece(self, index: int, offset: int):
        key = (index, offset)

        async with self._running_pieces_lock:
            if key in self._running_pieces:
                self._running_pieces[key].cancel()
                del self._running_pieces[key]

    def get_their_piece(self, index: int) -> bool:
        if index >= self._torrent._piece_count:
            raise IndexError("Bitfield index out of bounds")

        bitfield_index = index // 8
        offset = index % 8

        mask = 1 << (7 - offset)
        value = self._their_bitfield[bitfield_index] & mask

        return value != 0

    def set_their_piece(self, index: int, new_value: bool = True):
        if index >= self._torrent._piece_count:
            raise IndexError("Bitfield index out of bounds")

        bitfield_index = index // 8
        offset = index % 8

        mask = 1 << (7 - offset)

        if new_value:
            new_byte = self._their_bitfield[bitfield_index] | mask
        else:
            mask ^= 0xFF
            new_byte = self._their_bitfield[bitfield_index] & mask

        self._their_bitfield[bitfield_index] = new_byte

    async def send_piece_then_delete(self, index: int, offset: int, piece: bytes):
        message = udpMessage.PeerPiece(index, offset, piece)
        packet = message.to_bytes()

        await self.send_message(packet)

        key = (index, offset)

        async with self._running_pieces_lock:
            if key in self._running_pieces:
                del self._running_pieces[key]

    async def handle_request(
        self, index: int, offset: int, length: int, request_callback
    ):
        if not self._peer_interested or self._am_chocking:
            return

        requested_piece: Optional[bytes] = await request_callback(index, offset, length)

        if requested_piece is None:
            return

        async with self._stats_lock:
            self._peer_downloaded += length

        await self.send_piece(index, offset, requested_piece)

    async def handle_piece(self, index: int, begin: int, data: bytes, piece_callback):
        # TODO: Might be broken check because _am_interested or _peer_choking could change after request
        if not self._am_interested or self._peer_choking:
            return

        successful = await piece_callback(index, begin, data)

        await self.remove_running_request(index, begin)

        if successful:
            async with self._stats_lock:
                self._peer_uploaded += BLOCK_LENGTH

        await self.check_send_interest()

    async def check_send_interest(self):
        if not self._healthy:
            return

        my_bitfield = await self.get_bitfield()

        interested = self._am_interested

        for i in range(len(my_bitfield)):
            my_byte = ~my_bitfield[i]
            their_byte = self._their_bitfield[i]

            # Only true if we dont have and they have
            if (my_byte & their_byte) != 0:
                interested = True
                break

        if interested != self._am_interested:
            if interested:
                self.send_interested()
            else:
                self.send_not_interested()

    async def check_send_choke(self):
        if not self._healthy:
            return

        my_bitfield = await self.get_bitfield()

        # Instead of checking if we changed state like in interest, we assume that we need to choke
        choking = True

        for i in range(len(my_bitfield)):
            my_byte = my_bitfield[i]
            their_byte = ~self._their_bitfield[i]

            # Only true if they dont have and we have
            if (my_byte & their_byte) != 0:
                choking = False
                break

        if choking != self._am_chocking:
            if choking:
                self.send_choke()
            else:
                self.send_unchoke()

    async def listen_loop(self, request_callback, piece_callback) -> None:
        if not self._healthy:
            return

        while True:
            if self._writer is None or self._reader is None or not self._healthy:
                break

            try:
                data = await asyncio.wait_for(self._reader.readexactly(4), 120)
            except TimeoutError, IncompleteReadError, ConnectionResetError:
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

            (length,) = unpack("!L", data)
            if length == 0:
                continue

            data = await asyncio.wait_for(self._reader.readexactly(1), 5)
            (msg_id,) = unpack("!B", data)

            message_id = -1
            try:
                message_id = udpMessage.MessageTypes(msg_id)
            except ValueError:
                print(self._addr, self._port, "Unknown msg_id", msg_id)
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

                    data = await asyncio.wait_for(
                        self._reader.readexactly(length - 1), 5
                    )
                    (index,) = unpack("!L", data)
                    self.set_their_piece(index)
                    await self.check_send_interest()

                case udpMessage.MessageTypes.request:
                    if length != 13:
                        raise ValueError("Invalid message length")

                    data = await asyncio.wait_for(
                        self._reader.readexactly(length - 1), 5
                    )
                    (
                        index,
                        begin,
                        length,
                    ) = unpack("!LLL", data[:12])
                    await self.handle_request(index, begin, length, request_callback)

                case udpMessage.MessageTypes.cancel:
                    if length != 13:
                        raise ValueError("Invalid message length")

                    data = await asyncio.wait_for(
                        self._reader.readexactly(length - 1), 5
                    )
                    (
                        index,
                        offset,
                    ) = unpack("!LL", data[:8])

                    create_task(self.cancel_piece(index, offset))

                case udpMessage.MessageTypes.bitfield:
                    if length != 1 + self._torrent._bitfield_length:
                        raise ValueError("Invalid message length")

                    data = await asyncio.wait_for(
                        self._reader.readexactly(self._torrent._bitfield_length), 5
                    )
                    self._their_bitfield = bytearray(data)
                    await self.check_send_interest()

                case udpMessage.MessageTypes.piece:
                    if length != 9 + BLOCK_LENGTH and length != 9 + self._torrent._last_block_length:
                        raise ValueError("Invalid message length")

                    data = await asyncio.wait_for(self._reader.readexactly(8), 5)
                    (
                        index,
                        begin,
                    ) = unpack("!LL", data[:8])
                    try:
                        piece = await asyncio.wait_for(
                            self._reader.readexactly(length - 9), 5
                        )
                    except TimeoutError:
                        continue
                    create_task(self.handle_piece(index, begin, piece, piece_callback))

                case udpMessage.MessageTypes.port:
                    # Not implemented
                    continue
                case _:
                    print(message_id)
                    raise ValueError("Invalid message id")
