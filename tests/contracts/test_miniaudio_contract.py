"""Public decoder API used by OBS. Frames are synthetic MPEG-1 Layer III silence."""

import miniaudio
import pytest


def test_mp3_decoder():
    frame = b"\xff\xfb\x94\xc0" + bytes(380)
    decoded = miniaudio.mp3_read_s16(frame * 5)
    assert decoded.sample_rate == 48000
    assert decoded.num_frames == 5 * 1152
    with pytest.raises(miniaudio.DecodeError):
        miniaudio.mp3_read_s16(b"invalid")
