# Glossary map

## Contexts

Code and ADR paths are relative to the repository root.

| Context | Where its vocabulary applies | Context ADR directory |
| --- | --- | --- |
| [Device](device/GLOSSARY.md) | Push-to-talk input, speaker playout, face presentation, Wi-Fi, and device settings in `firmware/`, and the management page in `web/`. | `firmware/docs/adr/` |
| [Voice server](voice-server/GLOSSARY.md) | Conversational turns, proactive speech, playout-grounded memory, subagents, and scheduled tasks in `server/`. | `server/docs/adr/` |
| [Shared protocol](shared-protocol/GLOSSARY.md) | Floor control, turn epochs, spoken segments, and playout signals defined in `protocol/` and exchanged between the device and voice server. | `protocol/docs/adr/` |

## Relationships

The device and voice server use the shared protocol in both directions to arbitrate the floor, stream speech, and synchronize playout state. For a change to their wire contract, read the device, voice server, and shared protocol glossaries.

The firmware serves the web management page and implements its HTTP endpoints. Both sides use the device glossary.
