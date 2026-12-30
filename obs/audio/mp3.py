"""Validate complete Layer III frames before decoding. A decoder alone can
silently skip damaged frames or play the prefix of a truncated upload.
"""

import miniaudio

MAX_FILE_BYTES = 2 * 1024 * 1024
MAX_SECONDS = 30
_MPEG1 = (0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 0)
_MPEG2 = (0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160, 0)


def _strip_tags(data: bytes) -> bytes:
    if data.startswith(b"ID3"):
        if len(data) < 10 or data[3] not in (2, 3, 4) or max(data[6:10]) > 127:
            raise ValueError("invalidMp3")
        size = 0
        for byte in data[6:10]:
            size = size * 128 + byte
        footer = 10 if data[3] == 4 and data[5] & 16 else 0
        data = data[10 + size + footer :]
    return data[:-128] if data[-128:-125] == b"TAG" else data


def duration_seconds(data: bytes) -> float:
    if len(data) > MAX_FILE_BYTES:
        raise ValueError("tooLarge")
    stream = _strip_tags(data)
    offset = samples = rate = 0
    audio_start = 0
    declared_frames = None
    while offset < len(stream):
        header = stream[offset : offset + 4]
        if len(header) != 4 or header[0] != 255 or header[1] & 0xE6 != 0xE2:
            raise ValueError("invalidMp3")
        version = (header[1] >> 3) & 3
        mpeg1 = version == 3
        bitrate = (_MPEG1 if mpeg1 else _MPEG2)[header[2] >> 4]
        hz = (44100, 48000, 32000, 0)[(header[2] >> 2) & 3] // (4, 1, 2, 1)[version]
        if version == 1 or not bitrate or not hz or rate not in (0, hz):
            raise ValueError("invalidMp3")
        rate = hz
        frame_samples = 1152 if mpeg1 else 576
        length = frame_samples * 125 * bitrate // rate + ((header[2] >> 1) & 1)
        if offset + length > len(stream):
            raise ValueError("invalidMp3")
        if offset == 0:
            mono = header[3] >> 6 == 3
            xing = 4 + ((17 if mono else 32) if mpeg1 else (9 if mono else 17))
            if stream[xing : xing + 4] in (b"Xing", b"Info"):
                if length < xing + 12:
                    raise ValueError("invalidMp3")
                audio_start = length
                if stream[xing + 7] & 1:
                    declared_frames = int.from_bytes(stream[xing + 8 : xing + 12], "big")
        if offset >= audio_start:
            samples += frame_samples
        offset += length
        # Allow room for encoder delay and padding, but bound decoded memory
        # even at the lowest bitrate, regardless of any declared length.
        if samples > MAX_SECONDS * rate + 2304:
            raise ValueError("tooLong")
    if not samples or (declared_frames is not None and declared_frames * frame_samples != samples):
        raise ValueError("invalidMp3")
    try:
        decoded = miniaudio.mp3_read_s16(stream)
        padding = samples - decoded.num_frames
        if not decoded.num_frames or decoded.sample_rate != rate or not 0 <= padding <= (2304 if audio_start else 0):
            raise ValueError("invalidMp3")
        # Without the Xing/Info frame the decoder cannot trim encoder delay or
        # padding. Every audio frame must then contribute all of its samples.
        if padding and miniaudio.mp3_read_s16(stream[audio_start:]).num_frames != samples:
            raise ValueError("invalidMp3")
    except miniaudio.DecodeError as exc:
        raise ValueError("invalidMp3") from exc
    if decoded.num_frames > MAX_SECONDS * rate:
        raise ValueError("tooLong")
    return decoded.num_frames / rate
