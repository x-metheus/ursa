---
status: accepted
---

# Store generated responses independently of voice delivery

Message History retains the assistant text received from the model, including text produced before an interruption, so the next turn can use the assistant's previous response. The voice server tracks playback acknowledgments as short-term context for the active conversation and supplies that progress to the agent when available. Observational Memory reads the durable conversation record and describes generated responses as assistant output. Playback progress becomes unknown after a restart.
