# Device

The device arbitrates push-to-talk input and speaker playout, displays the conversational state on the face, and provides the local management page.

## Language

**Push-to-talk**:
Explicit user floor control in which holding the button acquires the floor to capture speech and releasing it commits the utterance.
_Avoid_: dictation, open-mic VAD, 听写

**Playout jitter buffer**:
The buffer that absorbs variations in audio packet arrival times so the speaker can play the stream continuously.
_Avoid_: debounce prebuffer, 防抖预缓冲

**Device settings**:
The values a user can change to control how the device connects and behaves. They include saved Wi-Fi networks, the voice server address, speaker volume, screen brightness, and clock format.

**Provisioning hotspot**:
The Wi-Fi network the device opens so a user can reach its management page and configure network access.
