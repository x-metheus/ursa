# Voice server

The voice server arbitrates conversational turns, generates spoken responses, maintains memory grounded in heard speech, and carries out delegated and scheduled work.

## Language

### Turn-taking and grounding

**User turn**:
A user-initiated conversational exchange that starts when the user acquires the floor and ends when the response finishes playing, is preempted by barge-in, or concludes without speech.
_Avoid_: Voice turn, foreground turn, 前台轮次

**Proactive turn**:
A system-initiated conversational turn that speaks a completed Report or due Scheduled Execution when the floor is idle.
_Avoid_: idle announcement, 空闲播报

**Playout truncation**:
Recording only the prefix of a Spoken segment supported by the device's playout cursor, using available text-to-audio alignment to determine where that prefix ends.
_Avoid_: delivery fact, segment lifecycle point, unconfirmed disclaimer

**Proactive turn outbox**:
The Conversation’s pending Reports and Scheduled Executions eligible for spoken delivery on an idle floor or in a related User turn.
_Avoid_: connection report queue

**Turn coordinator**:
The decision model that arbitrates floor transitions, spoken segment progression, and playout truncation for a voice session.
_Avoid_: playback loop, session handler

### Background work and scheduling

**Task request**:
A request from a user turn for a subagent to carry out work that can outlive the turn.

**Subagent**:
An agent that carries out a delegated task.

**Report**:
The saved outcome of a task request, available by subagent ID.

**Scheduled Task**:
Saved instructions paired with a rule that determines when they run.

**Scheduled Execution**:
One execution of a Scheduled Task for a particular due time.

### Memory

**Message History**:
The user messages, assistant messages, and tool exchanges recorded for a Conversation. In device mode, recorded assistant speech reflects settled playout.

**Observational Memory**:
A Conversation's condensed account of earlier messages, used alongside recent messages to maintain continuity.
_Avoid_: Observation Memory, OB Memory

**Observation**:
A condensed note drawn from one or more original messages in a Conversation.

**Working Memory**:
The current user profile shared across Conversations.
