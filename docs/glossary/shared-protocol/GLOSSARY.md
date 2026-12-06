# Shared protocol

The device and the voice server use this vocabulary for conversational floor control, spoken audio, and playout synchronization on a connection.

## Language

**Floor**:
Exclusive permission to speak on the voice channel, held by the user, held by the voice server, or free when idle.
_Avoid_: speaking slot, channel lock

**Floor control**:
The rules for acquiring, preempting and releasing the Floor.

**Turn epoch**:
The connection-scoped identifier of a User turn or Proactive turn. Epochs increase independently for each initiator and associate events and audio with their turn.
_Avoid_: press ordinal, turn generation, idle turn bit

**Barge-in**:
A user floor acquisition that immediately preempts active or pending system speech.
_Avoid_: re-press, button interruption, 重按, 再次按下

**Spoken segment**:
A contiguous portion of a spoken response bounded by its own end marker. A turn can contain several segments.
_Avoid_: 普通段, 片段

**Playout cursor**:
The position within a Spoken segment through which the device can confirm that its audio has physically finished playing.
_Avoid_: socket write offset, delivery point, segment lifecycle point

**Playback acknowledgment**:
The device's confirmation that an entire spoken segment has finished playing through the speaker.
_Avoid_: delivery confirmation
