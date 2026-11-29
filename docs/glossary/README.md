# Glossary map

## Contexts

Code and ADR paths are relative to the repository root.

| Context | Where its vocabulary applies | Context ADR directory |
| --- | --- | --- |
| [Device](device/GLOSSARY.md) | Board behavior, display, Wi-Fi, and device settings in `firmware/`, and the management page in `web/`. | `firmware/docs/adr/` |
| [Voice server](voice-server/GLOSSARY.md) | Conversations, responses, memory, subagents, and scheduled tasks in `server/`. | `server/docs/adr/` |
| [Shared protocol](shared-protocol/GLOSSARY.md) | The audio, messages, and playback signals defined in `protocol/` and exchanged between the device and voice server. | `protocol/docs/adr/` |

## Relationships

The device and voice server use the shared protocol in both directions. For a change to their wire contract, read the device, voice server, and shared protocol glossaries.

The firmware serves the web management page and implements its HTTP API. Both sides of that API use the device glossary.
