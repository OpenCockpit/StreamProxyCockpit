# Copyright (C) 2018-2026 by xcentaurix
# License: GNU General Public License v3.0
#
#   RecordingProxyUnmuxed - serves a single, container-continuous MPEG-TS stream for
#   recording a channel, instead of the segment-chunked HLS delivery
#   LiveProxyUnmuxed uses for live playback.
#
#   LiveProxyUnmuxed produces a correctly muxed (audio/video-paired) TS chunk per
#   ~5s HLS segment via ffmpeg (see LiveProxyUnmuxed._ffmpeg_mux), and caches it in
#   state._ready_segs. Enigma2's recording pipeline (eServiceMP3Record:
#   uridecodebin capped at video/mpegts caps, piped straight to filesink)
#   writes whatever raw MPEG-TS bytes arrive straight to the file with no
#   further remuxing, so this used to matter: concatenating independently
#   muxed segments raw got the recorded file a fresh PAT/PMT and a
#   PCR/continuity-counter reset every ~5 seconds for the whole recording -
#   invisible to live playback, but exactly the kind of fragmentation that
#   breaks seeking/trick-play/duration when the file is played back later.
#
#   _ffmpeg_mux now avoids that fragmentation at the source instead: -copyts
#   keeps each segment's real absolute PCR/PTS (already continuous across
#   ordinary segment boundaries on the CDN side - confirmed empirically, not
#   rebased to zero per segment like ffmpeg's default), and _patch_continuity
#   chains each segment's continuity counters onto the previous one's ending
#   values per PID (state._cc_state) rather than letting every independent
#   mux restart them at 0. Only genuine content transitions (is_disc, a real
#   CDN #EXT-X-DISCONTINUITY) still carry a discontinuity flag - correctly,
#   since the encoder actually did restart there.
#
#   That means state._ready_segs is already container-continuous by the time
#   it gets here, for ordinary segments. This module just concatenates those
#   bytes straight into the response stream, in order - no re-remux, no
#   subprocess, no gap where an in-progress recording has broken framing
#   (matters for anything that plays back a still-recording file, e.g.
#   timeshift-style viewing of a recording in progress).
#
#   is_disc segments are the one remaining exception: state._ready_segs keeps
#   their real PCR/PTS, which jump (ad content uses its own near-zero PTS
#   timeline, far from the main content's large absolute one). A decoder
#   that reads a recording start-to-end (or from any seek point) never
#   expects the clock to jump: the video decoder stalled for a couple of
#   seconds at each such transition while audio played through it.
#   _rewrite_timeline below shifts every is_disc segment's PCR/PTS/DTS by a
#   running offset so they continue the recording's own timeline, without
#   touching state._ready_segs itself. Live playback gets the same kind of
#   shift on its own (_ChannelState.assign_live_delta/timeline_adjusted, with
#   this module's _rewrite_timeline) and a playlist without discontinuity
#   tags, see the note at the top of LiveProxyUnmuxed.py.


import threading
import time
from collections import OrderedDict, deque
from queue import Queue, Full, Empty
from urllib.parse import urljoin

import requests

from .Debug import logger
from .LiveProxyUnmuxed import _ensure_pipeline, _get_state, _first_pts, recording_client, PROXY_HOST, PROXY_PORT

_POLL_INTERVAL = 0.1
_QUEUE_MAXSIZE = 64  # bounds memory if the HTTP client reads slower than segments arrive
_PTS_MASK = (1 << 33) - 1  # PTS/DTS/PCR-base are all 33-bit fields with the same wraparound
_FILL_AFTER = 6.0          # seconds without data before the recorder gets empty packets (it gives up after 10), see RecorderOutput
_FILLER = (b'\x47\x1f\xff\x10' + b'\xff' * 184) * 44   # null packets, 8 kB: more than the 4 kB that its HTTP source reads at once


class RecorderOutput:
    """The response to a recorder: write() sends data, and while there is none for _FILL_AFTER seconds, null packets go out (PID
    0x1fff, every player skips them). Use it as a context manager: no more packets after its end.

    Enigma2's recorder takes 10 s without data for a lost source and connects again, and then writes from the start of the same
    file on: what was recorded before is overwritten (OpenViX 6.9, 2026-12-25: three times in 2 hours of a Pluto channel, a
    request for a playlist that ran into its timeout was enough). A thread does it, because the wait for data can be anywhere: for
    a segment, for a poller that is started again, for the answer of the CDN. Nothing is sent before the first data."""

    def __init__(self, handler, channel_id):
        self._handler = handler
        self._channel_id = channel_id
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._last_write = None   # when something was sent last, None: nothing yet
        self._last_data = None    # ... and when it was data
        self._filling = False
        self._thread = threading.Thread(target=self._fill, name='spc-rec-filler', daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *_exc):
        self._stop.set()
        self._thread.join(timeout=5)

    def write(self, data):
        with self._lock:
            now = time.monotonic()
            if self._filling:
                logger.debug('%s: recording: data again after %.0fs', self._channel_id, now - self._last_data)
                self._filling = False
            self._handler.wfile.write(data)
            self._last_write = self._last_data = time.monotonic()

    def _fill(self):
        wait = _FILL_AFTER
        while not self._stop.wait(wait):
            with self._lock:
                idle = 0.0 if self._last_write is None else time.monotonic() - self._last_write
                if idle >= _FILL_AFTER and not self._stop.is_set():
                    if not self._filling:
                        logger.debug('%s: recording: no data for %.0fs | Action: null packets keep the recorder connected',
                                     self._channel_id, idle)
                        self._filling = True
                    try:
                        self._handler.wfile.write(_FILLER)
                    except (OSError, ValueError):
                        return   # the recorder is gone: the next write() finds that out
                    self._last_write = time.monotonic()
                    idle = 0.0
            wait = max(0.05, _FILL_AFTER - idle)


def _rw_ts_field(buf: bytearray, off: int, delta: int):
    """Shift the 5-byte PTS/DTS-format timestamp at buf[off:off+5] by
    *delta* (90kHz ticks, 33-bit wraparound), preserving its prefix nibble
    (which distinguishes PTS-only/PTS-of-pair/DTS) and marker bits.
    """
    b0, b1, b2, b3, b4 = buf[off], buf[off + 1], buf[off + 2], buf[off + 3], buf[off + 4]
    val = (((b0 & 0x0E) << 29) | (b1 << 22) | ((b2 & 0xFE) << 14)
           | (b3 << 7) | ((b4 & 0xFE) >> 1))
    new_val = (val + delta) & _PTS_MASK
    prefix = b0 & 0xF0
    buf[off] = prefix | (((new_val >> 30) & 0x07) << 1) | 0x01
    buf[off + 1] = (new_val >> 22) & 0xFF
    buf[off + 2] = (((new_val >> 15) & 0x7F) << 1) | 0x01
    buf[off + 3] = (new_val >> 7) & 0xFF
    buf[off + 4] = ((new_val & 0x7F) << 1) | 0x01


def _rw_pcr(buf: bytearray, off: int, delta: int):
    """Shift the 6-byte PCR field at buf[off:off+6] by *delta* (90kHz ticks).

    Only program_clock_reference_base is touched - it shares PTS/DTS's
    33-bit/90kHz representation, so the same delta applies directly. The
    reserved bits and program_clock_reference_extension (finer than one
    90kHz tick) are left exactly as they were.
    """
    b0, b1, b2, b3, b4 = buf[off], buf[off + 1], buf[off + 2], buf[off + 3], buf[off + 4]
    pcr_base = (b0 << 25) | (b1 << 17) | (b2 << 9) | (b3 << 1) | (b4 >> 7)
    new_base = (pcr_base + delta) & _PTS_MASK
    reserved_and_ext_hi = b4 & 0x7F
    buf[off] = (new_base >> 25) & 0xFF
    buf[off + 1] = (new_base >> 17) & 0xFF
    buf[off + 2] = (new_base >> 9) & 0xFF
    buf[off + 3] = (new_base >> 1) & 0xFF
    buf[off + 4] = ((new_base & 0x01) << 7) | reserved_and_ext_hi


def _segment_is_disc(data: bytes) -> bool:
    """True if any packet in *data* carries discontinuity_indicator=1.

    _ffmpeg_mux sets -mpegts_flags initial_discontinuity only for genuine
    is_disc segments (see LiveProxyUnmuxed.py) - detecting the flag directly from
    the bytes here avoids needing a second, separately-threaded is_disc
    signal from the video prefetch loop just for this module's benefit.
    """
    n = len(data) // 188
    for i in range(n):
        off = i * 188
        if data[off] != 0x47:
            continue
        afc = (data[off + 3] >> 4) & 0x03
        if afc not in (0x02, 0x03):
            continue
        af_len = data[off + 4]
        if af_len > 0 and (data[off + 5] & 0x80):
            return True
    return False


def _video_span(data: bytes) -> 'tuple[int, int] | None':
    """(start, end) PTS in 90 kHz ticks of the video frames in raw MPEG-TS *data*: the earliest frame to show, and where the
    last one ends (its PTS plus one frame interval). None if *data* holds no video PTS.

    The real length of a segment, which is not always the nominal one: the last segment of a content before an ad break is
    a short one (1.7 s of 5 s). The frame interval is the most common gap between the sorted PTS values, which stays right
    when B-frames make the PTS arrive out of order."""
    base = None
    values = set()
    for off in range(0, len(data) - 187, 188):
        if data[off] != 0x47 or not (data[off + 1] & 0x40):                    # sync byte, payload unit start
            continue
        afc = (data[off + 3] >> 4) & 3
        if not afc & 1:                                                         # no payload
            continue
        pl = off + 4 + (1 + data[off + 4] if afc & 2 else 0)
        if pl + 14 > off + 188 or data[pl:pl + 3] != b'\x00\x00\x01' or not 0xE0 <= data[pl + 3] <= 0xEF:
            continue
        if not data[pl + 7] & 0x80:                                             # no PTS
            continue
        b = data[pl + 9:pl + 14]
        pts = ((b[0] & 0x0E) << 29) | (b[1] << 22) | ((b[2] & 0xFE) << 14) | (b[3] << 7) | ((b[4] & 0xFE) >> 1)
        if base is None:
            base = pts
        values.add(((pts - base + (1 << 32)) & _PTS_MASK) - (1 << 32))          # relative to the first, so a wrap does no harm
    if base is None:
        return None
    ordered = sorted(values)
    gaps: dict = {}
    for a, b in zip(ordered, ordered[1:]):
        gaps[b - a] = gaps.get(b - a, 0) + 1
    interval = max(gaps, key=gaps.get) if gaps else 0
    return (base + ordered[0]) & _PTS_MASK, (base + ordered[-1] + interval) & _PTS_MASK


def _rewrite_timeline(data: bytes, delta: int) -> bytes:
    """Shift every PCR/PTS/DTS field in *data* by *delta* (90kHz ticks).

    Continuity counters and everything else are left untouched. A no-op
    (returns *data* unchanged, skipping the scan) when delta is 0, which is
    the common case for every segment until the next is_disc.
    """
    if delta == 0:
        return data
    buf = bytearray(data)
    n = len(buf) // 188
    for i in range(n):
        off = i * 188
        if buf[off] != 0x47:
            continue
        afc = (buf[off + 3] >> 4) & 0x03
        has_adaptation = afc in {0x02, 0x03}
        has_payload = afc in {0x01, 0x03}
        if not has_adaptation and not buf[off + 1] & 0x40:
            continue   # neither a PCR nor the start of a PES packet: nothing to shift (most packets)
        pos = off + 4
        if has_adaptation:
            af_len = buf[pos]
            af_start = pos + 1
            if af_len > 0 and (buf[af_start] & 0x10):  # PCR_flag
                _rw_pcr(buf, af_start + 1, delta)
            pos += 1 + af_len
        if has_payload:
            pusi = (buf[off + 1] >> 6) & 1
            if pusi and pos + 9 <= off + 188 and buf[pos:pos + 3] == b'\x00\x00\x01':
                ptsdts_flags = (buf[pos + 7] >> 6) & 0x03
                if ptsdts_flags in {0x02, 0x03} and pos + 14 <= off + 188:
                    _rw_ts_field(buf, pos + 9, delta)
                if ptsdts_flags == 0x03 and pos + 19 <= off + 188:
                    _rw_ts_field(buf, pos + 14, delta)
    return bytes(buf)


class RecordingSession:
    """Feeds one recording connection with already-continuous muxed segments.

    Not shared across connections - a recording connection maps 1:1 to one
    timer/file, so each GET on /rec/{channel_id}.ts gets its own session,
    created and torn down within that request's lifetime.
    """

    def __init__(self, channel_id, state):
        self.channel_id = channel_id
        self.state = state
        self._stopped = False
        self._queue: 'Queue[bytes | None]' = Queue(maxsize=_QUEUE_MAXSIZE)
        # Start feeding from whatever is already at the live edge of the
        # pre-muxed cache - not from seq 0 (would replay the whole channel
        # history still held in the cache) and not waiting for a brand new
        # segment either (would delay recording start for no reason).
        with state._lock:
            self._next_seq = max(state._ready_segs) if state._ready_segs else None
        # Recording-only timeline-continuity state (see _rewrite_timeline
        # above) - kept on the session, not on the shared _ChannelState,
        # since live playback must never see these rewritten timestamps.
        self._pts_delta = 0
        self._expected_next_pts: 'int | None' = None
        self._seg_ticks = int(state.seg_duration * 90000)
        self._feeder_stop = threading.Event()
        self._feeder_thread = threading.Thread(target=self._feed_loop, daemon=True,
                                               name=f'RecFeeder-{channel_id[:8]}')
        self._feeder_thread.start()

    def _output(self, muxed: bytes) -> None:
        """Continuize *muxed*, then enqueue it for the client."""
        out = self._continuize(muxed)
        self._enqueue(out)

    def _continuize(self, muxed: bytes) -> bytes:
        """Rewrite *muxed* so a genuine is_disc segment continues this
        recording's running timeline instead of jumping to its real (but
        discontinuous) source PCR/PTS; ordinary segments get whatever delta
        is currently in effect (usually 0, until the first is_disc fires).

        Reverted 2026-07-14: this briefly also resynced on any large,
        unflagged PTS gap (a CDN stall with no #EXT-X-DISCONTINUITY tag),
        to close a genuine dead-gap case - see git history/session notes if
        revisiting. Pulled back out because number-key jump seeking broke
        immediately after, and Enigma2's own eMPEGStreamInformation::
        fixupDiscontinuties (lib/dvb/pvrparse.cpp) already self-heals any
        gap over 10s between .ap entries at load time independent of what
        this method does - the extra trigger may have been solving a
        problem the engine already handles, while conflicting with it in a
        way not yet root-caused. Back to is_disc-only until that's
        understood.

        Best-effort: if this segment's first PTS can't be read at all, the
        running delta/expectation are left untouched and the segment passes
        through unmodified rather than risking a wrong shift from stale
        state.
        """
        first_pts = _first_pts(muxed)
        if first_pts is None:
            return muxed
        # The segment's own video span, not the nominal segment length: the last segment before an ad break is short (1.7 s
        # of 5 s), and expecting the next one a whole nominal length later left a 3.3 s hole in the recording there.
        span = _video_span(muxed)
        if span is not None and not 0 < (span[1] - span[0]) & _PTS_MASK <= self._seg_ticks * 3:
            span = None                      # not a length a segment can have: fall back to the nominal one
        start = span[0] if span is not None else first_pts
        if _segment_is_disc(muxed) and self._expected_next_pts is not None:
            self._pts_delta = self._expected_next_pts - start
        out = _rewrite_timeline(muxed, self._pts_delta)
        end = span[1] if span is not None else start + self._seg_ticks
        self._expected_next_pts = (end + self._pts_delta) & _PTS_MASK
        return out

    def _enqueue(self, chunk):
        """Blocking put that still notices stop() while the queue is full."""
        while not self._feeder_stop.is_set():
            try:
                self._queue.put(chunk, timeout=0.5)
                return
            except Full:
                continue

    def _feed_loop(self):
        state = self.state
        seq = self._next_seq
        wait_start = None
        try:
            while not self._feeder_stop.is_set():
                # Recordings often run with nobody watching the channel live,
                # so nothing else calls _get_state (the only other place
                # last_access is touched) to tell the idle reaper this
                # channel is still in use. Without this, _reap_idle_channels
                # tears the channel down (stopping its prefetch threads)
                # _IDLE_TIMEOUT seconds into any unattended recording, which
                # then silently stalls instead of erroring - worse than a
                # visible failure since nothing surfaces it.
                state.last_access = time.monotonic()
                if seq is None:
                    # Nothing muxed yet at all (channel just registered) -
                    # wait for the first segment and start there.
                    with state._lock:
                        if state._ready_segs:
                            seq = min(state._ready_segs)
                        else:
                            time.sleep(_POLL_INTERVAL)
                            continue
                with state._lock:
                    muxed = state._ready_segs.get(seq)
                    provisional = seq in state._provisional_segs
                    newest = max(state._ready_segs) if state._ready_segs else None
                if muxed is not None and not provisional:
                    self._output(muxed)
                    seq += 1
                    wait_start = None
                    continue
                # Not ready yet, or ready but still provisional (silence-muxed,
                # a LiveProxyUnmuxed._resolve_late_audio_window upgrade still in flight -
                # see mark_provisional). LiveProxyUnmuxed's own _handle_segment holds
                # off serving these the same way live playback does; without
                # the same wait here, recordings would bake in far more
                # silence than live playback ever shows, because this loop
                # drains _ready_segs the instant an entry appears at the live
                # edge instead of getting the request-latency head start a
                # real player provides for free.
                if wait_start is None:
                    wait_start = time.monotonic()
                elif time.monotonic() - wait_start > state.seg_duration * 4:
                    if muxed is not None:
                        # Upgrade never landed within the deadline; serve the
                        # provisional (silence) version rather than waiting
                        # forever - same fallback _handle_segment uses.
                        self._output(muxed)
                        seq += 1
                        wait_start = None
                        continue
                    # Truly missing (evicted / mux failure), not just still
                    # provisional. If a newer segment has already shown up,
                    # give up waiting on this one and jump forward instead of
                    # stalling forever.
                    if newest is not None and newest > seq:
                        logger.debug('%s: seq=%s never arrived, skipping to %s', self.channel_id, seq, newest)
                        seq = newest
                        wait_start = None
                        continue
                time.sleep(_POLL_INTERVAL)
        finally:
            # Sentinel: unblocks read_output()'s generator once nothing more
            # is coming, whether the loop exited via stop() or an internal
            # break (there are none left, but keep this robust regardless).
            try:
                self._queue.put_nowait(None)
            except Full:
                pass

    def read_output(self):
        """Generator yielding muxed segment bytes in order until EOF."""
        while True:
            try:
                chunk = self._queue.get(timeout=1.0)
            except Empty:
                if self._feeder_stop.is_set():
                    break
                continue
            if chunk is None:
                break
            yield chunk

    def stop(self):
        if self._stopped:
            return
        self._stopped = True
        self._feeder_stop.set()
        self._feeder_thread.join(timeout=5)


_VOD_PLAYLIST_TIMEOUT = 60   # s; the first playlist of an asset waits for its cold start
_VOD_SEGMENT_TIMEOUT = 30    # s
_VOD_POLL_INTERVAL = 0.5     # s between two polls of a playlist that has nothing new
_VOD_STALL_TIMEOUT = 120     # s without a new segment (and no end of the asset) before the recording gives up
_VOD_SEGMENT_ATTEMPTS = 3
_vod_completed = deque(maxlen=64)   # channels whose asset was recorded to its end
_vod_written = OrderedDict()        # channel_id -> seconds of the asset written to the recording so far
_VOD_WRITTEN_KEEP = 64


def vod_recording_complete(channel_id):
    """True if the recording of the VOD asset *channel_id* has been written to its end (a file that is played while it
    is recorded is not at its end before)."""
    return channel_id in _vod_completed


def vod_recording_seconds(channel_id):
    """How many seconds of the VOD asset *channel_id* have been written to its recording (what a player shows as the
    progress of the recording: the file is written much faster than it plays)."""
    return _vod_written.get(channel_id, 0.0)


def _vod_parse_playlist(text, playlist_url):
    """(media sequence, [segment address], [segment duration in s], ended) of the media playlist *text*."""
    media_seq = 0
    segments = []
    durations = []
    duration = 0.0
    for line in text.splitlines():
        line = line.strip()
        if line.startswith('#EXT-X-MEDIA-SEQUENCE:'):
            try:
                media_seq = int(line.split(':', 1)[1])
            except ValueError:
                pass
        elif line.startswith('#EXTINF:'):
            try:
                duration = float(line.split(':', 1)[1].split(',', 1)[0])
            except ValueError:
                duration = 0.0
        elif line and not line.startswith('#'):
            segments.append(urljoin(playlist_url, line))
            durations.append(duration)
            duration = 0.0
    return media_seq, segments, durations, '#EXT-X-ENDLIST' in text


def _vod_media_playlist_url(text, playlist_url):
    """The address of the media playlist to follow: the first variant of a master playlist, *playlist_url* itself if
    *text* is already a media playlist."""
    lines = [line.strip() for line in text.splitlines()]
    for i, line in enumerate(lines):
        if line.startswith('#EXT-X-STREAM-INF:'):
            for uri in lines[i + 1:]:
                if uri and not uri.startswith('#'):
                    return urljoin(playlist_url, uri)
    return playlist_url


def _vod_get(session, url, timeout):
    response = session.get(url, timeout=timeout)
    response.raise_for_status()
    return response


def _record_vod(handler, channel_id):
    """Serve /rec/{channel_id}.ts of a VOD asset: the whole asset from its first segment on, as fast as the proxy
    produces it, ending with the asset.

    A VOD channel is not a live one that RecordingSession could follow from the live edge: its segments are produced
    from the start of the asset, paced to what a player has asked for (_PREFETCH_LEAD_SEGMENTS), and the end is
    announced with #EXT-X-ENDLIST. All of that is what the proxy's own HLS handlers do for a player, so this plays the
    player: it takes the playlist of /auto/{channel_id}.m3u8 and the segments from it, in order and without waiting
    for a play clock, and writes them to the response. The cold start of the asset (audio head start, preloaded video),
    the pacing (the requests move it on), the timeline (never jumps, see _ChannelState.timeline_adjusted) and the end
    are those of the HLS handlers, nothing is done twice.

    Nothing is sent before the first segment is in, so a recorder gets an error status, not an empty file, if the
    asset can't be played (then the caller plays it as HLS)."""
    with RecorderOutput(handler, channel_id) as output:
        _follow_vod(handler, channel_id, output)


def _follow_vod(handler, channel_id, output):
    """The work of _record_vod; the data goes to *output*."""
    if channel_id in _vod_completed:
        # Enigma2's recorder takes the end of the stream for an interruption and connects again, to a new file
        # (<name>_001.ts): the asset must not be recorded a second time.
        logger.debug('%s: VOD recording asked for again after it was complete, 410', channel_id)
        handler.send_response(410)
        handler.end_headers()
        return
    base = f'http://{PROXY_HOST}:{PROXY_PORT}'
    session = requests.Session()
    session.trust_env = False   # a proxy of the environment has no business on the loopback
    started = False
    written = 0
    try:
        master = _vod_get(session, f'{base}/auto/{channel_id}.m3u8', _VOD_PLAYLIST_TIMEOUT)
        playlist_url = _vod_media_playlist_url(master.text, master.url)
        logger.debug('%s: VOD recording follows %s', channel_id, playlist_url)
        next_seq = None
        last_progress = time.monotonic()
        while True:
            media_seq, segments, durations, ended = _vod_parse_playlist(
                _vod_get(session, playlist_url, _VOD_PLAYLIST_TIMEOUT).text, playlist_url)
            if next_seq is None:
                next_seq = media_seq
            elif media_seq > next_seq:
                # the playlist is a window and this recording fell out of it (a stall of this thread): the segments
                # in between are gone
                logger.debug('%s: VOD recording fell behind the playlist window, segments %s-%s skipped',
                             channel_id, next_seq, media_seq - 1)
                next_seq = media_seq
            fresh = [(media_seq + i, url, durations[i]) for i, url in enumerate(segments) if media_seq + i >= next_seq]
            for seq, url, duration in fresh:
                data = None
                for attempt in range(_VOD_SEGMENT_ATTEMPTS):
                    try:
                        data = _vod_get(session, url, _VOD_SEGMENT_TIMEOUT).content
                        break
                    except requests.RequestException as exc:
                        logger.debug('%s: VOD recording: segment %s attempt %s failed: %s', channel_id, seq, attempt + 1, exc)
                        time.sleep(1.0)
                if data is None:
                    raise RuntimeError(f'segment {seq} is not available')
                if not started:
                    handler.send_response(200)
                    handler.send_header('Content-Type', 'video/MP2T')
                    handler.end_headers()
                    started = True
                output.write(data)
                written += len(data)
                _vod_written[channel_id] = _vod_written.get(channel_id, 0.0) + duration
                while len(_vod_written) > _VOD_WRITTEN_KEEP:
                    _vod_written.popitem(last=False)
                next_seq = seq + 1
                last_progress = time.monotonic()
            if fresh:
                continue   # ask again at once: the player this stands in for would
            if ended:
                _vod_completed.append(channel_id)
                logger.debug('%s: VOD recording complete, segments up to %s written, %.1f MB',
                             channel_id, next_seq - 1, written / 1048576.0)
                return
            if time.monotonic() - last_progress > _VOD_STALL_TIMEOUT:
                raise RuntimeError(f'no new segment for {_VOD_STALL_TIMEOUT}s')
            time.sleep(_VOD_POLL_INTERVAL)
    except (BrokenPipeError, ConnectionResetError):
        logger.debug('%s: VOD recording stopped by the recorder after %.1f MB', channel_id, written / 1048576.0)
    except Exception as exc:  # pylint: disable=broad-except
        logger.debug('%s: VOD recording failed: %s', channel_id, exc)
        if not started:
            handler.send_response(502)
            handler.end_headers()
    finally:
        session.close()


def handle_recording(handler, channel_id):
    """Serve /rec/{channel_id}.ts on the given BaseHTTPRequestHandler.

    Ensures the channel is registered/prefetching (same requirement live
    playback has - see LiveProxyUnmuxed.register_channel's docstring on
    recording-only sessions with no live viewer), starts a fresh
    RecordingSession, and streams its harmonized output until the client
    (Enigma2's recorder) disconnects.
    """
    state = _get_state(channel_id)
    if not state:
        # Otherwise silent: a recording that hits this path produces zero
        # log lines, indistinguishable from a completely
        # successful one (which also logs nothing on the happy path) without
        # checking the recorded file itself.
        logger.debug('%s: unknown channel, 404', channel_id)
        handler.send_response(404)
        handler.end_headers()
        return

    # Counted for the whole connection so StreamProxy.playServiceExtension does not close the channel
    # under a recorder that is not a record timer (e.g. TimeshiftCockpit) when the live slot moves on.
    with recording_client(channel_id):
        if channel_id.startswith('vod'):
            _record_vod(handler, channel_id)
            return
        # Recording connects straight here, never through /master or /pl, so
        # unlike live playback nothing else guarantees the prefetch threads
        # that fill state._ready_segs are running - see _ensure_pipeline.
        needs_mux = _ensure_pipeline(channel_id, state)
        if needs_mux is None:
            # not known what the stream is: recorded as a muxed one, a stream with a separate audio rendition has no sound
            logger.debug('%s: recording - master playlist not available, 502', channel_id)
            handler.send_response(502)
            handler.end_headers()
            return
        if not needs_mux:
            # no separate audio rendition: nothing for the pipeline above to mux, the channel is muxed already
            from . import RecordingProxyMuxed  # deferred: imports LiveProxyMuxed, which imports from this module
            RecordingProxyMuxed.handle_recording(handler, channel_id, state)
            return

        session = RecordingSession(channel_id, state)
        try:
            handler.send_response(200)
            handler.send_header('Content-Type', 'video/MP2T')
            handler.end_headers()
            with RecorderOutput(handler, channel_id) as output:
                for chunk in session.read_output():
                    output.write(chunk)
        finally:
            session.stop()
