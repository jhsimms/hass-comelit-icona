"""Video call signaling via TCP to trigger UDP video streaming."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import struct
import time
from collections.abc import Callable

from .channels import Channel, ChannelType
from .client import IconaBridgeClient
from .const import is_verbose_logging
from .ctpp import ctpp_init_sequence
from .exceptions import VideoCallError
from .models import DeviceConfig
from .protocol import (
    device_request_ack_timestamp,
    encode_answer_peer,
    encode_call_ack,
    encode_call_accepted,
    encode_call_init,
    encode_call_response_ack,
    encode_door_open_during_video,
    encode_rtpc2_ready,
    encode_rtpc_link,
    encode_video_config,
)
from .rtp_receiver import RtpReceiver
from .rtsp_server import LocalRtspServer
from .vip_listener import (
    ACTION_IN_ALERTING,
    PREFIX_CALL_INIT,
    PREFIX_VIP_EVENT,
    _extract_caller,
    parse_ctpp_message,
)

_LOGGER = logging.getLogger(__name__)

_TIMESTAMP_MASK = 0xFFFFFFFF
_UDPM_REPLY = struct.Struct("<16xH")
_HANGUP_ZERO = 0x1840

VIDEO_RESPONSE_TIMEOUT = 5.0  # device can be slow to respond to CTPP signaling
VIDEO_SESSION_TIMEOUT = 120.0
VIDEO_READY_TIMEOUT = 6.0  # max wait for first media packet after signaling

# CTPP message counter increment constants (from PCAP analysis)
# Bytes [4-5] in CTPP body encode two independent sub-counters:
#   byte[4] increments by 1 → adds 0x00010000 to the LE32 timestamp field
#   byte[5] increments by 1 → adds 0x01000000 to the LE32 timestamp field
_CTR_INCR_BYTE4 = 0x00010000  # only byte[4] increments
_CTR_INCR_BYTE5 = 0x01000000  # only byte[5] increments
_CTR_INCR_BOTH = 0x01010000  # both byte[4] and byte[5] increment


class VideoCallSession:
    """Manages the TCP signaling and UDP video for a video call.

    Uses the coordinator's shared IconaBridgeClient so video signaling
    and VIP event listening coexist on a single TCP connection. The
    sequence (from PCAP analysis):

    1. Open CTPP channel with apt address (client already authenticated)
    2. Send CTPP init + call initiation
    3. ACK device responses, wait for call acceptance
    4. Open UDPM channel (trailing_byte=1) — extract token from response
    5. Send codec negotiation
    6. Open 2x RTPC channels (trailing_byte=1)
    7. Send RTPC link (using RTPC1 request_id)
    8. Send video config trigger (using RTPC2 request_id)
    9. Start RTP receiver with dynamic IDs from channel setup
    10. Auto-timeout after ~120s
    """

    # Channel names opened by start() — cleaned up on stop without
    # disconnecting the shared client.
    _VIDEO_CHANNEL_NAMES = ("CTPP", "CSPB", "UDPM", "RTPC", "RTPC2", "RTPC_DEVICE", "RTPC_DEVICE_REEST")

    def __init__(
        self,
        client: IconaBridgeClient,
        config: DeviceConfig,
        auto_timeout: bool = True,
        rtsp_server: LocalRtspServer | None = None,
        snapshot_only: bool = False,
        on_call_end: Callable[[], None] | None = None,
        on_timeout: Callable[[], None] | None = None,
        on_ring: Callable[[dict], None] | None = None,
        device_model: str = "",
    ) -> None:
        self._client = client
        # server-info "model". The 6741W (MSVF) needs a slightly different outbound
        # call (issue #49, docs/PROTOCOL.md §10): no HANGUP/ZERO before peer/accept,
        # and device requests are ACKed in the request's own tag.
        self._is_6741w = device_model == "MSVF"
        self._config = config
        self._auto_timeout = auto_timeout
        self._snapshot_only = snapshot_only
        self._external_rtsp = rtsp_server is not None
        self._on_call_end = on_call_end
        self._on_timeout = on_timeout
        # Forwarded when a NEW ring is seen on CTPP during this call — the
        # doorbell listener is paused while we hold CTPP, so rings arriving
        # mid-call would otherwise be lost. Deduped per caller.
        self._on_ring = on_ring
        self._last_ring_fired: dict[str, float] = {}
        self._ring_dedup_window = 8.0
        self._rtp_receiver: RtpReceiver | None = None
        self._rtsp_server: LocalRtspServer | None = rtsp_server
        self._timeout_task: asyncio.Task | None = None
        self._tcp_task: asyncio.Task | None = None
        self._tcp_audio_task: asyncio.Task | None = None
        self._ctpp_task: asyncio.Task | None = None
        self._active = False
        # req_id of the device's own RTPC channel (set during inbound answer);
        # used to target outbound PCMA audio frames back to the device.
        self._device_rtpc_req_id: int = 0
        # True when this session opened CTPP itself (notifications OFF).
        # False when reusing the coordinator-opened channel (notifications ON).
        # Determines whether _cleanup removes CTPP/CSPB from the client registry.
        self._owns_ctpp: bool = False
        # Shared CTPP counter — updated by _ctpp_monitor_loop and read by
        # async_open_door_on_ctpp.  Protected by _ctpp_lock so door open and
        # keepalive ACKs don't collide on the wire.
        self._call_counter: int = 0
        self._ctpp_lock: asyncio.Lock = asyncio.Lock()

    @property
    def active(self) -> bool:
        """Return True if the video session is currently active."""
        return self._active

    @property
    def rtp_receiver(self) -> RtpReceiver | None:
        """Return the RTP receiver for getting video frames."""
        return self._rtp_receiver

    @property
    def rtsp_server(self) -> LocalRtspServer | None:
        """Return the RTSP server for go2rtc stream_source."""
        return self._rtsp_server

    def _ts(self) -> int:
        """Return current timestamp for CTPP messages."""
        return int(time.time()) & 0xFFFFFFFF

    # ------------------------------------------------------------------
    # CTPP signaling helpers (shared by start() and _inline_reestablish)
    # ------------------------------------------------------------------

    async def _run_codec_exchange(
        self,
        client: IconaBridgeClient,
        ctpp: Channel,
        our_addr: str,
        entrance_addr: str,
        call_counter: int,
    ) -> int:
        """Drive the codec exchange until call_accepted (0x0002). Returns counter."""
        for i in range(10):
            resp = await client.read_response(ctpp, timeout=VIDEO_RESPONSE_TIMEOUT)
            if not resp or len(resp) < 2:
                break
            msg_type = struct.unpack_from("<H", resp, 0)[0]
            action = struct.unpack_from(">H", resp, 6)[0] if len(resp) >= 8 else 0
            if is_verbose_logging():
                _LOGGER.debug(
                    "Codec exchange %d: type=0x%04X action=0x%04X our_counter=0x%08X",
                    i,
                    msg_type,
                    action,
                    call_counter,
                )
            if msg_type in (0x1860, 0x1800):
                continue
            if msg_type == 0x1840:
                if action == 0x0008:
                    call_counter += _CTR_INCR_BOTH
                    await client.send_binary(
                        ctpp,
                        encode_call_response_ack(our_addr, entrance_addr, call_counter),
                    )
                elif action == 0x0002:
                    call_counter += _CTR_INCR_BYTE5
                    await client.send_binary(
                        ctpp,
                        encode_call_response_ack(our_addr, entrance_addr, call_counter),
                    )
                    if is_verbose_logging():
                        _LOGGER.debug("Codec exchange complete (call accepted)")
                    return call_counter
                else:
                    call_counter += _CTR_INCR_BYTE4
                    await client.send_binary(
                        ctpp,
                        encode_call_response_ack(our_addr, entrance_addr, call_counter),
                    )
        _LOGGER.warning("Codec exchange did not reach call-accepted state")
        return call_counter

    async def _ack_device_rtpc_link(
        self,
        client: IconaBridgeClient,
        ctpp: Channel,
        our_addr: str,
        entrance_addr: str,
        call_counter: int,
    ) -> int:
        """Read and ACK the device's RTPC link (action 0x000A). Returns counter.

        PCAP-verified: during initial start the device sends 0x1840/0x000A;
        during inline re-establishment it sends 0x1860/0x000A instead.
        Both are accepted.
        """
        for _ in range(5):
            resp = await client.read_response(ctpp, timeout=VIDEO_RESPONSE_TIMEOUT)
            if not resp or len(resp) < 2:
                break
            msg_type = struct.unpack_from("<H", resp, 0)[0]
            action = struct.unpack_from(">H", resp, 6)[0] if len(resp) >= 8 else 0
            if msg_type in (0x1840, 0x1860) and action == 0x000A:
                call_counter += _CTR_INCR_BYTE5
                await client.send_binary(
                    ctpp,
                    encode_call_response_ack(our_addr, entrance_addr, call_counter),
                )
                return call_counter
            if msg_type == 0x1800:
                continue
        return call_counter

    async def start(self) -> RtpReceiver:
        """Start an outbound call and release its channels if setup fails."""
        try:
            return await self._start_outbound()
        except Exception as err:
            await self._cleanup()

            raise VideoCallError(f"Failed to start video call: {err}") from err

    async def stop(self, reason: str = "user request") -> None:
        """Stop the video session and clean up."""
        if is_verbose_logging():
            _LOGGER.info("Stopping video call session (%s)", reason)
        await self._cleanup()

    async def _cleanup(self) -> None:
        """Clean up all resources.

        Tasks are cancelled with a 2s timeout on each await. Without the
        timeout, awaiting a cancelled task stuck on a dead TCP connection can
        freeze the event loop for 30-40s (observed on Python 3.14/aarch64).
        """
        self._active = False

        for task_attr in ("_timeout_task", "_tcp_task", "_tcp_audio_task", "_ctpp_task"):
            task = getattr(self, task_attr)
            setattr(self, task_attr, None)
            if task and not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await asyncio.wait([task], timeout=2.0)

        receiver, self._rtp_receiver = self._rtp_receiver, None
        if receiver:
            with contextlib.suppress(Exception):
                await receiver.stop()

        if self._rtsp_server and not self._external_rtsp:
            with contextlib.suppress(Exception):
                await self._rtsp_server.stop()
            self._rtsp_server = None

        # Release our channels back to the shared client but do NOT disconnect —
        # the coordinator owns the TCP connection and other consumers (VIP
        # listener, door open, PUSH) are still using it.
        # CTPP and CSPB are only removed when this session opened them itself
        # (notifications OFF). When the coordinator opened them, they outlive
        # the video session so the VIP listener can reattach afterwards.
        client = self._client
        if client:
            for name in self._VIDEO_CHANNEL_NAMES:
                if name in ("CTPP", "CSPB") and not self._owns_ctpp:
                    continue
                client.remove_channel(name)

    @staticmethod
    async def _tcp_video_loop(
        client: IconaBridgeClient,
        rtpc2: Channel,
        receiver: RtpReceiver,
    ) -> None:
        """Read TCP RTP packets from RTPC2 and feed to receiver.

        The device sends RTP directly over TCP on the RTPC2 channel.
        The client strips the ICONA header before queuing, so the queued
        body is raw RTP starting with 0x80 (RTP version 2).
        """
        try:
            while receiver.running:
                data = await client.read_response(rtpc2, timeout=2.0)
                if data and len(data) >= 12:
                    receiver.receive_tcp_rtp(data)
        except asyncio.CancelledError:
            pass
        except Exception:
            _LOGGER.debug("TCP video loop error", exc_info=True)

    async def _ctpp_monitor_loop(
        self,
        client: IconaBridgeClient,
        ctpp: Channel,
        our_addr: str,
        entrance_addr: str,
        call_counter: int,
        rtpc1_server_id: int,
        media_req_id: int,
    ) -> None:
        """Read and ACK incoming CTPP messages during the active video session.

        The device sends periodic 0x1840 messages throughout the call:
        - 0x0000: keepalive — ACK with bare 0x1800
        - 0x0003 / sub=0x0000: CALL_END — device lease timer expired; perform
            inline re-establishment (same TCP connection, no session restart).
        - 0x0003 / sub=0x000E: CALL_END triggered by door-open relay activation.
            PCAP-verified (camera_feed_with_open_door_local.pcap): same renewal
            sequence as the periodic CALL_END — NOT a bare ACK.
        0x1800 device ACKs are silently ignored.
        """
        try:
            while self._active:
                resp = await client.read_response(ctpp, timeout=2.0)
                if not resp or len(resp) < 2:
                    continue
                msg_type = struct.unpack_from("<H", resp, 0)[0]
                action = struct.unpack_from(">H", resp, 6)[0] if len(resp) >= 8 else 0
                sub = struct.unpack_from(">H", resp, 8)[0] if len(resp) >= 10 else 0
                # A NEW incoming ring during our active call — a re-press, or a
                # ring from a different entrance — arrives as 0x18C0/0x0028 or
                # 0x1860/0x0001 (IN_ALERTING). The doorbell listener is paused
                # while we hold CTPP, so this is the only place mid-call rings
                # can be observed; forward them so they still reach HA. This
                # runs before the ACK handling below (0x1860 still gets its
                # bare ACK; 0x18C0 is left as-is, and the per-caller dedup caps
                # any device retransmit storm).
                if self._on_ring is not None and (
                    msg_type == PREFIX_CALL_INIT
                    or (msg_type == PREFIX_VIP_EVENT and action == ACTION_IN_ALERTING)
                ):
                    self._forward_ring(resp)
                if msg_type == 0x1840:
                    if action == 0x0003:
                        # CALL_END (sub=0x0000 = timer, sub=0x000E = door-open triggered)
                        if is_verbose_logging():
                            _LOGGER.debug(
                                "CTPP monitor: CALL_END received (sub=0x%04X) — re-establishing",
                                sub,
                            )
                        try:
                            async with self._ctpp_lock:
                                call_counter = await self._inline_reestablish(
                                    client,
                                    ctpp,
                                    our_addr,
                                    entrance_addr,
                                    rtpc1_server_id,
                                    media_req_id,
                                    call_counter,
                                )
                                self._call_counter = call_counter
                            if is_verbose_logging():
                                _LOGGER.debug("CTPP monitor: re-established, lease renewed")
                        except Exception:
                            _LOGGER.warning(
                                "CTPP monitor: inline re-establish failed — falling back to full session restart",
                                exc_info=True,
                            )
                            self._active = False
                            if self._on_call_end:
                                self._on_call_end()
                            return
                    elif self._is_6741w:
                        await self._ack_device_request(client, ctpp, our_addr, entrance_addr, resp, action)
                    else:
                        # Keepalive (0x0000) or any other non-CALL_END 0x1840 — bare ACK.
                        async with self._ctpp_lock:
                            call_counter += _CTR_INCR_BYTE4
                            self._call_counter = call_counter
                            ack = encode_call_response_ack(our_addr, entrance_addr, call_counter)
                            await client.send_binary(ctpp, ack)
                        if is_verbose_logging():
                            _LOGGER.debug(
                                "CTPP monitor: ACKed 0x1840/0x%04X (sub=0x%04X), counter=0x%08X",
                                action,
                                sub,
                                call_counter,
                            )
                elif msg_type == 0x1860 and self._is_6741w:
                    await self._ack_device_request(client, ctpp, our_addr, entrance_addr, resp, action)
                elif msg_type == 0x1860:
                    # Device 0x1860 messages during an active session (e.g.
                    # 0x000A RTPC link that _ack_device_rtpc_link missed, or
                    # other device-initiated messages) — bare ACK.
                    async with self._ctpp_lock:
                        call_counter += _CTR_INCR_BYTE4
                        self._call_counter = call_counter
                        ack = encode_call_response_ack(our_addr, entrance_addr, call_counter)
                        await client.send_binary(ctpp, ack)
                    if is_verbose_logging():
                        _LOGGER.debug(
                            "CTPP monitor: ACKed 0x1860/0x%04X, counter=0x%08X",
                            action,
                            call_counter,
                        )
                elif msg_type == 0x1800:
                    pass  # device ACK — no response needed
                elif is_verbose_logging():
                    _LOGGER.debug(
                        "CTPP monitor: unexpected type=0x%04X (%d bytes)",
                        msg_type,
                        len(resp),
                    )
        except asyncio.CancelledError:
            pass
        except Exception:
            _LOGGER.debug("CTPP monitor loop error", exc_info=True)

    async def _ack_device_request(
        self,
        client: IconaBridgeClient,
        ctpp: Channel,
        our_addr: str,
        entrance_addr: str,
        resp: bytes,
        action: int,
    ) -> None:
        """ACK a device request in the request's own tag (6741W, docs §10.5).

        Our call counter is left untouched: this ACK does not consume one of our
        sequence numbers, it only confirms the device's.
        """
        device_ts = struct.unpack_from("<I", resp, 2)[0]
        ack_ts = device_request_ack_timestamp(device_ts, has_payload=action > 0)
        async with self._ctpp_lock:
            await client.send_binary(ctpp, encode_call_response_ack(our_addr, entrance_addr, ack_ts))
        if is_verbose_logging():
            _LOGGER.debug(
                "CTPP monitor: ACKed device request 0x%04X/0x%04X in its tag, ts=0x%08X",
                struct.unpack_from("<H", resp, 0)[0],
                action,
                ack_ts,
            )

    def _forward_ring(self, resp: bytes) -> None:
        """Parse a ring frame seen mid-call and forward it to the events manager.

        Deduped per caller (the device may retransmit an unACKed ring) so a
        held ring produces at most one event per _ring_dedup_window.
        """
        parsed = parse_ctpp_message(resp)
        if not parsed:
            return
        caller = _extract_caller(
            parsed.get("addresses", []), self._config.apt_address
        )
        # 6741W floor call carries the entrance address; the "FF" origin tag is
        # the only discriminator — report our apartment address so it routes to
        # the Floor call entity (issue #45), matching the VIP listener.
        if parsed.get("call_tag") == b"FF" and self._config.apt_address:
            caller = self._config.apt_address
        now = time.monotonic()
        if now - self._last_ring_fired.get(caller, 0.0) < self._ring_dedup_window:
            return
        self._last_ring_fired[caller] = now
        if is_verbose_logging():
            _LOGGER.debug(
                "CTPP monitor: ring from %s during active call — forwarding", caller
            )
        try:
            self._on_ring(
                {"caller": caller, "source": "local", "event_type": "ring"}
            )
        except Exception:
            _LOGGER.exception("Error forwarding mid-call ring")

    async def _inline_reestablish(
        self,
        client: IconaBridgeClient,
        ctpp: Channel,
        our_addr: str,
        entrance_addr: str,
        rtpc1_server_id: int,
        media_req_id: int,
        call_counter: int,
    ) -> int:
        """Perform inline re-establishment after CALL_END, returning updated counter.

        Full media session restart on the same TCP/CTPP connection — verified
        working in commit efc75d91 on the dedicated-connection architecture and
        confirmed to work identically on the shared-connection architecture.

        Sequence (from working reference implementation):
        1. ACK CALL_END (+byte5)
        2. CTPP init + ACK pair (resets device-side session state)
        3. New call_init + codec exchange (reuse existing RTPC channels)
        4. RTPC_LINK + VIDEO_CONFIG
        5. Wait for device RTPC, ACK its link
        6. HANGUP/ZERO (0x1840/0x0000) — signals "call accepted" to device
        7. Renewal peer/accept (0x1860/0x0070) — triggers audio RTPC reopening
        8. Drain stale RTSP queues
        """
        apt_addr = our_addr[:-1]
        apt_sub = int(our_addr[-1])

        # 1. ACK CALL_END
        call_counter += _CTR_INCR_BYTE5
        await client.send_binary(
            ctpp,
            encode_call_response_ack(our_addr, entrance_addr, call_counter),
        )

        # 2. CTPP init + ACK pair
        init_ts = self._ts()
        await ctpp_init_sequence(
            client,
            ctpp,
            apt_addr,
            apt_sub,
            our_addr,
            init_ts,
            response_timeout=VIDEO_RESPONSE_TIMEOUT,
        )

        # 3. Placeholder for device's new RTPC channel
        device_rtpc = client.register_placeholder_channel("RTPC_DEVICE_REEST")

        # 4. Call init + codec ACK + codec exchange (resets call counter to new ts)
        call_ts = (init_ts + 1) & 0xFFFFFFFF
        call_counter = call_ts
        await client.send_binary(ctpp, encode_call_init(our_addr, entrance_addr, call_ts))
        await client.read_response(ctpp, timeout=VIDEO_RESPONSE_TIMEOUT)
        call_counter += _CTR_INCR_BYTE4
        await client.send_binary(ctpp, encode_call_ack(our_addr, entrance_addr, call_counter))
        call_counter = await self._run_codec_exchange(client, ctpp, our_addr, entrance_addr, call_counter)

        # 5. RTPC_LINK + VIDEO_CONFIG (reuse existing RTPC channels)
        await client.send_binary(
            ctpp,
            encode_rtpc_link(our_addr, entrance_addr, rtpc1_server_id, call_counter),
        )
        call_counter += _CTR_INCR_BYTE4
        await client.send_binary(
            ctpp,
            encode_video_config(our_addr, entrance_addr, media_req_id, call_counter),
        )

        # 6. Wait for device RTPC and ACK its link
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(device_rtpc.open_event.wait(), timeout=VIDEO_RESPONSE_TIMEOUT)
        call_counter = await self._ack_device_rtpc_link(client, ctpp, our_addr, entrance_addr, call_counter)

        # 7. HANGUP/ZERO — signals "call accepted" to device (required for renewal)
        call_counter += _CTR_INCR_BYTE4
        await client.send_binary(
            ctpp,
            encode_call_response_ack(our_addr, entrance_addr, call_counter, prefix=0x1840),
        )

        # 8. Renewal peer/accept (0x1860/0x0070) — triggers audio RTPC reopening
        call_counter += _CTR_INCR_BYTE4
        await client.send_binary(
            ctpp,
            encode_answer_peer(our_addr, entrance_addr, call_counter, renewal=True),
        )
        if is_verbose_logging():
            _LOGGER.debug("Re-establish: sent renewal peer/accept (0x1860/0x0070)")

        # 9. Drain stale RTSP queues while keeping RTP seq/ts monotonic
        if self._rtsp_server:
            self._rtsp_server.reset(renewal=True)

        if is_verbose_logging():
            _LOGGER.debug("Re-establish: done, counter=0x%08X", call_counter)
        return call_counter

    async def _run_answer_sequence(
        self,
        client: IconaBridgeClient,
        ctpp: Channel,
        our_addr: str,
        entrance_addr: str,
        apt_addr: str,
        call_counter: int,
        media_req_id: int,
    ) -> None:
        """Run answer sequence as a background task (fire-and-forget)."""
        try:
            await self._send_answer_sequence(
                client,
                ctpp,
                our_addr,
                entrance_addr,
                apt_addr,
                call_counter,
                media_req_id,
            )
        except Exception:
            _LOGGER.warning("Answer sequence failed — continuing with video only", exc_info=True)

    async def _send_answer_sequence(
        self,
        client: IconaBridgeClient,
        ctpp: Channel,
        our_addr: str,
        entrance_addr: str,
        apt_addr: str,
        call_counter: int,
        media_req_id: int,
    ) -> None:
        """Send the initial peer/accept (0x70) to signal "call answered".

        PCAP-verified: pressing the phone button in the app sends a single
        0x1840/0x0070 message. Audio does NOT flow yet — audio only starts
        at the next renewal cycle when _inline_reestablish sends 0x1860/0x0070.

        Uses _ctpp_lock and self._call_counter (not the stale call_counter
        parameter) so the counter is in sync with keepalive ACKs that
        _ctpp_monitor_loop may have sent during the 6s readiness wait.
        """
        async with self._ctpp_lock:
            self._call_counter += _CTR_INCR_BYTE4
            await client.send_binary(
                ctpp,
                encode_answer_peer(our_addr, entrance_addr, self._call_counter),
            )
        if is_verbose_logging():
            _LOGGER.info("Answer peer/accept (0x70) sent — audio should start within ~400ms")

    async def start_inbound(
        self, entrance_addr: str, ring_ts: int, renewal_ack_ts: int = 0,
        preview_only: bool = False,
    ) -> RtpReceiver:  # noqa: C901
        """Execute the inbound call answer sequence (PCAP2-verified, steps 1-20).

        Called when the device initiates a ring (PREFIX_CALL_INIT). Reuses the
        existing CTPP channel opened by the coordinator VIP listener.
        Does NOT start audio — call answer_inbound() separately.

        preview_only: run the media setup through video-config (which requests
        the stream) but STOP before the PEER + call_accepted messages — i.e.
        never signal the entrance that the call was answered. This is the
        "true preview" experiment: if the device streams video after
        video-config but before accept, we can grab a snapshot without the
        panel showing "answered". If it doesn't, media is gated on accept and
        no frame arrives (logged). No two-way audio in this mode.
        """
        client = self._client
        try:
            apt_addr = self._config.apt_address
            apt_sub = self._config.apt_subaddress
            our_addr = f"{apt_addr}{apt_sub}"
            # All inbound CTPP messages use our_base_addr as callee (PCAP2-verified).
            our_base_addr = apt_addr

            # Derive fresh_ts from ring_ts via device's proprietary transform (PCAP2-verified).
            _rb = bytearray(struct.pack("<I", ring_ts))
            _rb[0] |= 0x80
            _rb[2], _rb[3] = _rb[3], (_rb[2] + 1) & 0xFF
            fresh_ts = struct.unpack("<I", bytes(_rb))[0]

            ctpp = client.get_channel("CTPP")
            if ctpp is None:
                raise VideoCallError("No held CTPP channel for inbound answer")

            device_rtpc = client.register_placeholder_channel("RTPC_DEVICE")

            # Step 1: ACK ring with fresh_ts
            await client.send_binary(ctpp, encode_call_response_ack(our_addr, our_base_addr, fresh_ts))

            # Steps 2-4 burst: RTPC OPEN + UDPM OPEN + codec ACK within 8ms.
            # PCAP shows all three sent before device ACKs any channel; codec ACK
            # must arrive while channels are still in flight or device ignores it.
            codec_ack = encode_call_ack(our_addr, our_base_addr, fresh_ts, codec_param=0x07)
            rtpc1_task = asyncio.create_task(client.open_channel("RTPC", ChannelType.UAUT, trailing_byte=1))
            await asyncio.sleep(0)
            udpm_task = asyncio.create_task(client.open_channel("UDPM", ChannelType.UAUT, trailing_byte=1))
            await asyncio.sleep(0)
            await client.send_binary(ctpp, codec_ack)

            rtpc1 = await rtpc1_task
            udpm = await udpm_task
            udpm_token = 0
            if len(udpm.open_response_body) >= 18:
                udpm_token = struct.unpack_from("<H", udpm.open_response_body, 16)[0]

            # Step 5: RTP receiver (UDP control + keepalive; media_req_id set after RTPC2)
            control_req_id = udpm.server_channel_id
            receiver = RtpReceiver(
                client.host,
                client.port,
                control_req_id=control_req_id,
                media_req_id=0,
                udpm_token=udpm_token,
            )
            if self._is_6741w:
                # 6741W: media runs over TCP, send talk-back over TCP too (#49)
                receiver.set_tcp_audio_writer(client.write_media)
            if self._rtsp_server and self._external_rtsp:
                self._rtsp_server.reset()
                rtsp_server = self._rtsp_server
            else:
                rtsp_server = LocalRtspServer()
                await rtsp_server.start()
                self._rtsp_server = rtsp_server
            receiver.attach_rtsp_queues(
                rtsp_server.nal_queue,
                rtsp_server.audio_queue,
                rtp_queue=rtsp_server.rtp_queue,
            )
            # Real mic → visitor talk-back: the audio sender pulls browser-mic
            # PCMA from the RTSP backchannel queue (go2rtc ANNOUNCE/RECORD) and
            # forwards it to the device, falling back to silence when quiet.
            receiver.attach_backchannel_queue(rtsp_server.backchannel_queue)
            await receiver.start_control()
            receiver.start_keepalive()
            self._rtp_receiver = receiver

            # Step 6: Wait for device response bundle (drain until non-ring response).
            # Device sends 0x18C0/0x0029 retransmits; ACK them with fresh_ts.
            try:
                async with asyncio.timeout(10.0):
                    while True:
                        data = await ctpp.response_queue.get()
                        if len(data) < 2:
                            continue
                        msg_type = struct.unpack_from("<H", data, 0)[0]
                        action = struct.unpack_from(">H", data, 6)[0] if len(data) >= 8 else 0
                        if msg_type == 0x18C0 and action == 0x0029:
                            await client.send_binary(
                                ctpp, encode_call_response_ack(our_addr, our_base_addr, fresh_ts)
                            )
                            continue
                        if msg_type == 0x1860 and action == 0x0010 and renewal_ack_ts:
                            await client.send_binary(
                                ctpp, encode_call_response_ack(our_addr, our_base_addr, renewal_ack_ts)
                            )
                            await client.send_binary(
                                ctpp,
                                encode_call_response_ack(our_addr, our_base_addr, renewal_ack_ts, prefix=0x1820),
                            )
                            continue
                        if msg_type != 0x18C0:
                            break
            except TimeoutError:
                _LOGGER.warning("start_inbound: no device bundle within 10s — proceeding")

            # Drain any remaining bundle messages before sending ACK2
            await asyncio.sleep(0.05)
            while not ctpp.response_queue.empty():
                try:
                    _fd = ctpp.response_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                if renewal_ack_ts and len(_fd) >= 8:
                    _ft = struct.unpack_from("<H", _fd, 0)[0]
                    _fa = struct.unpack_from(">H", _fd, 6)[0]
                    if _ft == 0x1860 and _fa == 0x0010:
                        await client.send_binary(
                            ctpp, encode_call_response_ack(our_addr, our_base_addr, renewal_ack_ts)
                        )
                        await client.send_binary(
                            ctpp,
                            encode_call_response_ack(our_addr, our_base_addr, renewal_ack_ts, prefix=0x1820),
                        )

            # Step 7: ACK2 (fresh_ts + B5) + RTPC2 open simultaneously (PCAP2-verified)
            call_counter = (fresh_ts + _CTR_INCR_BYTE5) & 0xFFFFFFFF
            await client.send_binary(ctpp, encode_call_response_ack(our_addr, our_base_addr, call_counter))
            rtpc2_task = asyncio.create_task(
                client.open_channel("RTPC2", ChannelType.UAUT, trailing_byte=1, wire_name="RTPC")
            )
            await asyncio.sleep(0)

            # Step 8: Codec ACK retransmit using same counter as ACK2 (PCAP2-verified)
            await client.send_binary(
                ctpp, encode_call_ack(our_addr, our_base_addr, call_counter, codec_param=0x07)
            )

            rtpc2 = await rtpc2_task
            media_req_id = rtpc2.server_channel_id
            receiver.set_media_req_id(media_req_id)
            await receiver.start_media()

            # Step 9: RTPC2-ready (+B4) — purpose unknown; required by device (PCAP2)
            call_counter = (call_counter + _CTR_INCR_BYTE4) & 0xFFFFFFFF
            await client.send_binary(ctpp, encode_rtpc2_ready(our_addr, our_base_addr, call_counter))

            # Step 10: RTPC link (+B4)
            call_counter = (call_counter + _CTR_INCR_BYTE4) & 0xFFFFFFFF
            await client.send_binary(
                ctpp, encode_rtpc_link(our_addr, our_base_addr, rtpc1.server_channel_id, call_counter)
            )

            # Steps 11-12: Video config (320x240 for inbound, PCAP2-verified) + 3s retransmit
            call_counter = (call_counter + _CTR_INCR_BYTE4) & 0xFFFFFFFF
            vid_cfg = encode_video_config(our_addr, our_base_addr, media_req_id, call_counter, width=320, height=240)
            await client.send_binary(ctpp, vid_cfg)
            await asyncio.sleep(3.0)
            call_counter = (call_counter + _CTR_INCR_BYTE4) & 0xFFFFFFFF
            await client.send_binary(
                ctpp,
                encode_video_config(our_addr, our_base_addr, media_req_id, call_counter, width=320, height=240),
            )
            await asyncio.sleep(0.4)

            if preview_only:
                # TRUE-PREVIEW experiment: video-config above already asked the
                # entrance for the stream. Do NOT send PEER/call_accepted, so
                # the panel never registers the ring as answered. Start the
                # media router and see whether the device streams video
                # pre-accept (grabbable as a snapshot) or gates it on accept.
                self._tcp_task = asyncio.create_task(
                    self._tcp_inbound_media_router(client, rtpc1, rtpc2, receiver)
                )
                self._call_counter = call_counter
                self._active = True
                got_video = await receiver.wait_for_first_video(VIDEO_READY_TIMEOUT)
                _LOGGER.info(
                    "Inbound PREVIEW (no accept sent): device %s video pre-accept",
                    "STREAMED" if got_video else "did NOT stream",
                )
                if self._auto_timeout:
                    self._timeout_task = asyncio.create_task(self._auto_timeout_loop())
                return receiver

            # Step 13: PEER message — inbound=True uses 48B format with our_base_addr as callee
            call_counter = (call_counter + _CTR_INCR_BYTE4) & 0xFFFFFFFF
            await client.send_binary(
                ctpp, encode_answer_peer(our_addr, our_base_addr, call_counter, inbound=True)
            )

            # Step 14: call_accepted sent TO device (reversed from outbound, PCAP2-verified)
            call_counter = (call_counter + _CTR_INCR_BYTE4) & 0xFFFFFFFF
            await client.send_binary(ctpp, encode_call_accepted(our_addr, our_base_addr, call_counter))

            # Step 15: Drain CTPP — ACK 0x1840/0x000A (rtpc_link) + 0x1840/0x000E (peer)
            # using transform(device_ts). Device opens its RTPC only AFTER receiving these ACKs.
            acked_rtpc_link = False
            acked_peer = False
            drain_deadline = asyncio.get_running_loop().time() + 10.0
            while not (acked_rtpc_link and acked_peer):
                remaining = drain_deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    break
                try:
                    data = await asyncio.wait_for(ctpp.response_queue.get(), timeout=remaining)
                except TimeoutError:
                    break
                if len(data) < 2:
                    continue
                msg_type = struct.unpack_from("<H", data, 0)[0]
                action = struct.unpack_from(">H", data, 6)[0] if len(data) >= 8 else 0
                dev_ts = struct.unpack_from("<I", data, 2)[0] if len(data) >= 6 else 0
                if msg_type == 0x1840:
                    _rb = bytearray(struct.pack("<I", dev_ts))
                    _rb[0] |= 0x80
                    _rb[2], _rb[3] = _rb[3], (_rb[2] + 1) & 0xFF
                    ack_ts = struct.unpack("<I", bytes(_rb))[0]
                    await client.send_binary(ctpp, encode_call_response_ack(our_addr, our_base_addr, ack_ts))
                    if action == 0x000A:
                        acked_rtpc_link = True
                    elif action == 0x000E:
                        acked_peer = True
                elif msg_type == 0x1860 and action == 0x0010 and renewal_ack_ts:
                    await client.send_binary(
                        ctpp, encode_call_response_ack(our_addr, our_base_addr, renewal_ack_ts)
                    )
                    await client.send_binary(
                        ctpp,
                        encode_call_response_ack(our_addr, our_base_addr, renewal_ack_ts, prefix=0x1820),
                    )

            # Step 16: Wait for device to open its RTPC channel
            try:
                await asyncio.wait_for(device_rtpc.open_event.wait(), timeout=VIDEO_RESPONSE_TIMEOUT)
                self._device_rtpc_req_id = device_rtpc.server_channel_id
                if is_verbose_logging():
                    _LOGGER.debug("Inbound: device RTPC=0x%04X", self._device_rtpc_req_id)
                # Step 17: Start audio sender immediately — device requires this for video to flow
                if self._rtp_receiver:
                    self._rtp_receiver.start_audio_sender(self._device_rtpc_req_id)
            except TimeoutError:
                _LOGGER.warning("start_inbound: device RTPC not opened within timeout")

            # Step 18: Start TCP media router — device sends video (RTPC2) + audio (RTPC1) via TCP
            self._tcp_task = asyncio.create_task(
                self._tcp_inbound_media_router(client, rtpc1, rtpc2, receiver)
            )
            self._call_counter = call_counter
            self._ctpp_task = asyncio.create_task(
                self._ctpp_monitor_loop(
                    client,
                    ctpp,
                    our_addr,
                    our_base_addr,
                    call_counter,
                    rtpc1.server_channel_id,
                    media_req_id,
                )
            )
            self._active = True

            # Step 19: Wait for first video frame (adapted to our bool-returning API)
            got_video = await receiver.wait_for_first_video(VIDEO_READY_TIMEOUT)
            if got_video:
                if is_verbose_logging():
                    _LOGGER.info(
                        "Inbound video call ready: our_addr=%s entrance=%s", our_addr, entrance_addr
                    )
            else:
                _LOGGER.warning(
                    "start_inbound: no video within %.1fs — signaling succeeded but device not sending RTP",
                    VIDEO_READY_TIMEOUT,
                )

            # Step 20: Auto-timeout
            if self._auto_timeout:
                self._timeout_task = asyncio.create_task(self._auto_timeout_loop())

            return receiver

        except Exception as e:
            await self._cleanup()
            raise VideoCallError(f"Failed to start inbound call: {e}") from e

    def answer_inbound(self) -> None:
        """Start two-way audio for an active inbound call (step 21).

        Sends PCMA silence frames to the device so the visitor hears audio.
        Must be called after start_inbound() succeeds and device RTPC opened.
        """
        if not self._rtp_receiver or self._device_rtpc_req_id == 0:
            _LOGGER.warning("answer_inbound: no receiver or device RTPC req_id — cannot start audio")
            return
        self._rtp_receiver.start_audio_sender(self._device_rtpc_req_id)
        if is_verbose_logging():
            _LOGGER.info(
                "Inbound call answered — audio sender started (req_id=0x%04X)", self._device_rtpc_req_id
            )

    @staticmethod
    async def _tcp_inbound_media_router(
        client: IconaBridgeClient,
        rtpc1: Channel,
        rtpc2: Channel,
        receiver: RtpReceiver,
    ) -> None:
        """Route TCP RTP from RTPC1 (audio) and RTPC2 (video) into receiver.

        On inbound calls the device streams both tracks over TCP (not UDP).
        The client strips the ICONA header, so queued data is raw RTP.
        """
        try:
            while receiver.running:
                for ch in (rtpc1, rtpc2):
                    try:
                        data = ch.response_queue.get_nowait()
                        if len(data) >= 12:
                            receiver.receive_tcp_rtp(data)
                    except asyncio.QueueEmpty:
                        pass
                await asyncio.sleep(0.001)
        except asyncio.CancelledError:
            pass
        except Exception:
            _LOGGER.debug("TCP inbound media router error", exc_info=True)

    async def async_open_door_on_ctpp(
        self,
        our_addr: str,
        entrance_addr: str,
        relay_index: int,
        apt_addr: str | None = None,
    ) -> None:
        """Open a door by sending 0x1840/0x000D on the active video CTPP channel.

        PCAP-verified: the Android app sends this single message on the existing
        video CTPP channel — no separate channel open, no 6-step sequence.
        The device ACKs with 0x1800/0x0000 and the relay activates.
        """
        ctpp = self._client.get_channel("CTPP")
        if ctpp is None or not self._active:
            raise RuntimeError("No active video CTPP channel")
        async with self._ctpp_lock:
            self._call_counter += _CTR_INCR_BYTE4
            payload = encode_door_open_during_video(
                our_addr,
                entrance_addr,
                self._call_counter,
                relay_index,
                apt_addr=apt_addr,
            )
            await self._client.send_binary(ctpp, payload)
        if is_verbose_logging():
            _LOGGER.info(
                "Door open sent on video CTPP (relay=%d, counter=0x%08X)",
                relay_index,
                self._call_counter,
            )

    async def _auto_timeout_loop(self) -> None:
        """Automatically stop the session after VIDEO_SESSION_TIMEOUT."""
        try:
            await asyncio.sleep(VIDEO_SESSION_TIMEOUT)
            if is_verbose_logging():
                _LOGGER.info("Video session timed out after %ds", VIDEO_SESSION_TIMEOUT)
            await self._cleanup()
            if self._on_timeout:
                self._on_timeout()
        except asyncio.CancelledError:
            pass

    async def _start_outbound(self) -> RtpReceiver:
        local = f"{self._config.apt_address}{self._config.apt_subaddress}"
        remote = self._config.caller_address or local
        ctpp, timestamp = await self._outbound_channel(local)
        # The device can open RTPC before our codec exchange finishes.
        device = self._client.register_placeholder_channel("RTPC_DEVICE")
        await self._client.send_binary(ctpp, encode_call_init(local, remote, timestamp))

        receiver = await self._start_control()
        counter = await self._negotiate(ctpp, local, remote, timestamp)
        audio, video = await self._link_media(ctpp, local, remote, counter, receiver)
        counter = await self._accept_link(device, ctpp, local, remote, counter)
        await self._start_readers(ctpp, local, remote, counter, receiver, audio, video)
        await self._wait_for_media(ctpp, local, remote, counter, receiver, video)

        return receiver

    async def _outbound_channel(self, local: str) -> tuple[Channel, int]:
        client = self._client
        channel = client.get_channel("CTPP")
        self._owns_ctpp = channel is None

        if channel is None:
            channel = await client.open_channel("CTPP", ChannelType.UAUT, extra_data=local)
            await client.open_channel("CSPB", ChannelType.UAUT)
        elif client.get_channel("CSPB") is None:
            await client.open_channel("CSPB", ChannelType.UAUT)

        stamp = self._ts()

        if self._owns_ctpp:
            await self._init_outbound(channel, local, stamp)

        # Init and call must differ in the low half of the timestamp.
        return channel, (stamp + 1) & _TIMESTAMP_MASK

    async def _init_outbound(self, channel: Channel, local: str, stamp: int) -> None:
        await ctpp_init_sequence(
            self._client, channel, self._config.apt_address, self._config.apt_subaddress,
            local, stamp, response_timeout=VIDEO_RESPONSE_TIMEOUT,
        )

    async def _start_control(self) -> RtpReceiver:
        channel = await self._client.open_channel("UDPM", ChannelType.UAUT, trailing_byte=1)
        receiver = self._receiver_for(channel)

        if self._is_6741w:
            receiver.set_tcp_audio_writer(self._client.write_media)

        if not self._snapshot_only:
            await self._attach_output(receiver)

        await receiver.start_control()
        receiver.start_keepalive()
        self._rtp_receiver = receiver

        return receiver

    def _receiver_for(self, channel: Channel) -> RtpReceiver:
        reply = channel.open_response_body

        return RtpReceiver(
            self._client.host,
            self._client.port,
            control_req_id=channel.server_channel_id,
            udpm_token=_UDPM_REPLY.unpack_from(reply)[0] if len(reply) >= _UDPM_REPLY.size else 0,
        )

    async def _attach_output(self, receiver: RtpReceiver) -> None:
        if self._rtsp_server and self._external_rtsp:
            self._rtsp_server.reset()
        else:
            server = LocalRtspServer()
            await server.start()
            self._rtsp_server = server

        output = self._rtsp_server
        receiver.attach_rtsp_queues(output.nal_queue, output.audio_queue, rtp_queue=output.rtp_queue)

    async def _negotiate(self, channel: Channel, local: str, remote: str, stamp: int) -> int:
        # The two endpoints advance their counters independently.
        await self._client.read_response(channel, timeout=VIDEO_RESPONSE_TIMEOUT)

        counter = stamp + _CTR_INCR_BYTE4
        await self._client.send_binary(channel, encode_call_ack(local, remote, counter))

        return await self._run_codec_exchange(self._client, channel, local, remote, counter)

    async def _link_media(self, channel: Channel, local: str, remote: str, counter: int, receiver: RtpReceiver) -> tuple[Channel, Channel]:
        client = self._client
        audio = await client.open_channel("RTPC", ChannelType.UAUT, trailing_byte=1)
        video = await client.open_channel("RTPC2", ChannelType.UAUT, trailing_byte=1, wire_name="RTPC")
        receiver.set_audio_req_id(audio.server_channel_id)
        await client.send_binary(channel, encode_rtpc_link(local, remote, audio.server_channel_id, counter))
        # The panel expects video configuration before we wait for its RTPC link.
        await client.send_binary(channel, encode_video_config(local, remote, video.server_channel_id, counter + _CTR_INCR_BYTE4))

        return audio, video

    async def _accept_link(self, device: Channel, channel: Channel, local: str, remote: str, counter: int) -> int:
        try:
            await asyncio.wait_for(device.open_event.wait(), timeout=VIDEO_RESPONSE_TIMEOUT)
        except TimeoutError as err:
            raise VideoCallError("Device RTPC channel not received") from err

        stamp = await self._ack_device_rtpc_link(self._client, channel, local, remote, counter + _CTR_INCR_BYTE4)

        # MSVF rejects the subsequent audio handshake after HANGUP/ZERO.
        if self._is_6741w:
            return stamp

        accepted = stamp + _CTR_INCR_BYTE4
        await self._client.send_binary(channel, encode_call_response_ack(local, remote, accepted, prefix=_HANGUP_ZERO))

        return accepted

    async def _start_readers(self, ctpp: Channel, local: str, remote: str, counter: int, receiver: RtpReceiver, audio: Channel, video: Channel) -> None:
        receiver.set_media_req_id(video.server_channel_id)
        await receiver.start_media()
        self._call_counter = counter
        self._tcp_task = asyncio.create_task(self._tcp_video_loop(self._client, video, receiver))
        self._tcp_audio_task = asyncio.create_task(self._tcp_video_loop(self._client, audio, receiver))

        monitor = self._ctpp_monitor_loop(self._client, ctpp, local, remote, counter, audio.server_channel_id, video.server_channel_id)
        self._ctpp_task = asyncio.create_task(monitor)
        self._active = True

    async def _wait_for_media(self, ctpp: Channel, local: str, remote: str, counter: int, receiver: RtpReceiver, video: Channel) -> None:
        if await receiver.wait_for_first_video(VIDEO_READY_TIMEOUT):
            asyncio.create_task(self._run_answer_sequence(
                self._client, ctpp, local, remote, self._config.apt_address, counter, video.server_channel_id,
            ))
        else:
            _LOGGER.warning("No media received within %.1fs", VIDEO_READY_TIMEOUT)

        if self._auto_timeout:
            self._timeout_task = asyncio.create_task(self._auto_timeout_loop())
