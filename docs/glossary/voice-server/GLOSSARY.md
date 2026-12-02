# Voice server

The voice server manages conversations, generates responses, and carries out work requested during a conversation.

## Language

**Voice turn**

One interaction from the start of speech or a button press through the device's acknowledgment that the response has finished playing. An interruption can end the turn early.

**Delivery fact**

What one Spoken segment spoke, named by its source message or stable result ID, and how far it advanced toward device acknowledgment.

**Segment lifecycle point**

One of four ordered points a Spoken segment advances through: text selected with its saved source, delivery claim taken, first PCM frame written, and playback acknowledged.

**Task request**

A request from the foreground agent for a subagent to carry out work. The work can outlive the Voice turn that initiated it.

**Subagent**

An agent that carries out a delegated task.

**Report**

The saved outcome of a task request, available by subagent ID.

**Scheduled Task**

Saved instructions paired with a rule that determines when they run.

**Scheduled Execution**

One execution of a Scheduled Task for a particular due time.

**Message History**

The original messages recorded for a Conversation, including recorded tool exchanges.

**Observational Memory**

A Conversation's condensed account of earlier messages, used alongside recent messages to maintain continuity.
_Avoid_: Observation Memory, OB Memory

**Observation**

A condensed note drawn from one or more original messages in a Conversation.

**Working Memory**

The current user profile shared across Conversations.

**Turn Context Cache**

The bounded in-memory copies of a Conversation's Message History, Observational Memory and Working Memory that a foreground turn reuses while each stored file keeps its version.
_Avoid_: session cache, prompt cache

**Recording Preheat**

The read-only snapshot of a Conversation's Message History, Observational Memory and Working Memory that the Voice Server reads while the device holds the button, without the turn lock and without writing. A submitted turn reuses it only while every stored version still matches, so a discarded or late snapshot never reaches a model, a file or the Turn Context Cache.
_Avoid_: warm-up cache, speculative cache
