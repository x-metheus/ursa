# Voice server

The voice server manages conversations, generates responses, and carries out work requested during a conversation.

## Language

**Voice turn**

One interaction from the start of speech or a button press through the device's acknowledgment that the response has finished playing. An interruption can end the turn early.

**Job**

Work the server accepts that can outlive the voice turn that requested it.

### Memory

**Generated response**

The assistant text produced for a turn, including any text produced before an interruption. It may be delivered through one or more spoken segments.

**Message History**

The record of a conversation's accepted user input, generated responses, and tool requests and outcomes.

**Observational Memory**

The durable notes and reflections drawn from a conversation's Message History. Its coverage identifies the portions of that history the notes and reflections represent.

**Semantic Recall**

Finding candidate sources in Message History by similarity to the meaning of a query. The original record provides the evidence for any recalled detail.
