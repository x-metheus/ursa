Status: ready-for-agent

## Problem Statement

人关掉服务端再打开后，还想接着上一回的话往下说。现在的记忆只活在这一次服务端进程里，进程退出就没了。新的会话接不上已经发生的听写和应答。

## Solution

服务端把记忆留在本机。关掉再打开之后，新的会话仍能用上已经发生的听写和应答。被打断的应答不留下。模型每一轮看到的是一条摘要加上最近的听写和应答；更早的应答在和当前听写相关时被取回来。嵌入或向量索引失败时，应答照常播放。

## User Stories

1. As a person, I want a second 听写 on the same 会话 to be answered with the earlier 听写 and 应答 in mind, so that I can continue one conversation without the server restarting.
2. As a person, I want a new 会话 to the same server process to still have the earlier 听写 and 应答, so that dropping the connection does not make the server forget.
3. As a person, I want a new 会话 after the server process has exited and been started again to still have the earlier 听写 and 应答, so that I can continue after a restart.
4. As a person, I want that restarted 应答 to follow what I actually heard last time, so that the spoken 应答 is what carries forward.
5. As a person, I want an 应答 that was 打断 to be absent after a restart, so that a reply I cut off is not treated as something the server finished saying.
6. As a person, I want an 应答 that was 打断 to be absent in the same process, so that the next 应答 follows the new 听写 rather than the cut-off one.
7. As a person, I want silence that is not speech to add nothing to 记忆, so that a quiet room does not become a turn.
8. As a person, I want a 听写 to become part of 记忆 only together with the 应答 that finished playing, so that a half-finished reply is not stored.
9. As a person, I want the server to keep only this one running conversation of 记忆, so that every 会话 on this server continues the same spoken history.
10. As a person, I want the model to see a short summary of older 听写 and 应答 plus the latest 20 messages, so that a long conversation still fits and still carries the earlier meaning.
11. As a person, I want that summary to keep stable facts about me and topics that are not finished, so that “I live in Shanghai” and an open question survive after many later turns.
12. As a person, I want the summary to be written when messages fall out of those 20, and then reused, so that later turns do not invent a new summary of the same old messages.
13. As a person, I want an 应答 that has fallen out of those 20 to come back when my new 听写 is about it, so that a specific earlier reply can still matter.
14. As a person, I want at most 5 such earlier 应答 texts to come back on one turn, so that an old topic returns without crowding out the latest messages.
15. As a person, I want an earlier 应答 that is already inside the latest 20 not to be fetched again, so that the same reply is not given to the model twice.
16. As a person, I want that fetched 应答 to still come back after a restart, so that retrieval lasts as long as 记忆 does.
17. As a person, I want that fetched 应答 to still come back if the vector index was lost but the 记忆 file was not, so that the index is a copy that can be rebuilt.
18. As a person, I want to hear an 应答 when embedding fails, so that a search fault does not leave me in silence.
19. As a person, I want to hear an 应答 when the vector index fails, so that a broken index does not leave me in silence.
20. As a person, I want the words I heard to be what is stored, so that a tool payload I never heard is not part of 记忆.
21. As a person, I want 打断 during playback to stop the audio and send `clear`, so that the durable 记忆 work does not change how I cut off a reply.
22. As a client, I want the wire to stay 20 ms 16 kHz PCM plus `{"type":"clear"}`, so that durable 记忆 does not change what an ESP32 will send later.
23. As a client, I want a connection after a restart to be a new 会话, so that the socket is new while 记忆 remains.
24. As an operator, I want embedding to take a base URL, an API key, and a model name the same way 听写, the text model, and 合成 do, so that I can point it at the host I choose.
25. As an operator, I want a missing embedding setting to stop the server visibly, so that a server that cannot build the index is not mistaken for one that remembers.
26. As an operator, I want 记忆 to live in the server’s data directory, so that a restart of the same machine finds the same history.
27. As an operator, I want the server to refuse to start when that directory cannot be created, so that a silent loss of 记忆 is not mistaken for an empty conversation.
28. As a developer, I want the text model to be asked for an 应答 with the summary, the latest 20 messages, the fetched earlier 应答 texts, and the new 听写, so that what the model sees is the same view a test double can branch on.
29. As a developer, I want the text model to be asked for a summary only when messages have just fallen out of the 20, and to be given the previous summary plus those messages, so that a double can return one stable summary.
30. As a developer, I want embedding to be a replaceable operation that turns text into a vector or fails, so that tests never call a network embedding host.

## Implementation Decisions

- 记忆 is one conversation for the whole server. It is the ordered 听写 and 应答 that finished playing, plus at most one summary of what has fallen out of the recent window. Tool calls and tool results are not stored. The spoken 应答 is the record of anything a tool found.
- The authority for 记忆 is one JSON document in the server data directory. It survives process exit. The vector index is a local LanceDB directory beside it and can be rebuilt by embedding the 应答 texts that are no longer inside the latest 20 messages. Losing the index does not lose 记忆.
- A message enters 记忆 only after its 应答 has finished playing without 打断. 打断 removes that 听写 and 应答 if they were already written. Writing does not happen when the model stream ends, because 打断 can still happen during playback.
- Before the text model produces an 应答, the server loads 记忆. When more than 20 messages are stored, the oldest are folded into the summary with one call to the text model, the new summary is written back, and those messages are embedded into the index. The same summary is reused until another message falls out. The 应答 call then receives the summary, the latest 20 messages, at most 5 earlier 应答 texts retrieved for the new 听写, and the new 听写. An 应答 already inside the 20 is not among the 5.
- Retrieved rows use a stable identity derived from the conversation and the 应答 text, so building the index again does not store the same 应答 twice.
- If embedding or the index fails while handling a 听写, the 应答 is still produced and played. The missing vectors stay missing until a later successful rebuild from the JSON document.
- The session server owns 记忆. Callers supply 听写, the text model, 合成, and embedding. The text model has two requests: write an 应答 from the view above, or write a summary from the previous summary and the messages that just fell out. Embedding accepts text and returns a vector or an error.
- Configuration of embedding matches the other three endpoints: base URL, API key, and model name. A missing value prevents the server from starting. The data directory is created at startup, and failure to create it prevents the server from starting.
- The wire format is unchanged: 20 ms frames of 16 kHz, 16-bit, little-endian, mono PCM, and the text frame `{"type":"clear"}`.
- This follows the accepted ADR “记忆跨过进程退出”. The pipeline split in “Flowcat 级联管道，Rig 只做流式补全” stays: Flowcat still detects 停说 and 打断; the text model is still the only Rig completion.

## Testing Decisions

- One seam: a WebSocket 会话. A test acts as the client, sends timed PCM, and observes downlink PCM and `clear`. That is the only behavior under test.
- Durable 记忆 is shown by stopping the server and starting another against the same data directory, then opening a new 会话. The test does not read the JSON document or the vector index. Deleting the index directory between those two processes is setup, used only so the next 应答 can show that a lost index was rebuilt.
- 听写, the text model, 合成, and embedding are doubles. Tests do not call the network. The text-model double sees the summary, the recent 听写 and 应答, the fetched 应答 texts, and the new 听写, and its 应答 choice becomes the PCM the client hears. A summary request is a different double call from an 应答 request. Embedding is a deterministic double so a chosen later 听写 retrieves a chosen earlier 应答.
- A good test checks what a client can see: which playback bytes arrive. Different 记忆 views must produce different playback, chosen by the double from literals in the test, not from a value the test recomputes the way the server does.
- Cover at least: a second turn on the same 会话 is answered from the first; a new 会话 on the same process still is; after the process exits, a new server on the same directory still is; an 应答 cancelled by 打断 is absent both before and after that restart; silence adds nothing; once more than 20 messages exist, a later 应答 follows the stored summary rather than a second summary and rather than the evicted raw 听写; a 听写 about an evicted 应答 hears the playback that means that 应答 was fetched, including after a restart, and including when the index directory was removed first; an embedding failure and an index failure still produce playback; `clear` still arrives on 打断; downlink frames stay 20 ms 16 kHz PCM.
- Prior art is the existing session tests, which already act as the client on this seam. Those tests keep passing. Their 记忆 goes through the server’s data directory, and their text-model double receives the loaded view.
- The host microphone and speaker are not part of this seam.

## Out of Scope

- Flashing or compiling the client for ESP32.
- More than one conversation of 记忆 on a server.
- Storing tool calls or tool results as their own records.
- Making the vector index the authority, or keeping a second JSON copy of the vectors.
- Writing 记忆 when the model stream ends.
- Choosing the concrete embedding host and key. Configuration must accept them.
- Judging the quality of a real embedding model. Tests use a deterministic double.
- Changing the wire protocol, adding echo cancellation, or replacing Flowcat’s detection of 停说 and 打断.

## Further Notes

- Vocabulary is the repo glossary: 客户端, 服务端, 会话, 记忆, 听写, 应答, 合成, 停说, 打断. 记忆 is the 听写 and 应答 that already happened. It crosses 会话 and the server process. An 应答 ended by 打断 is not part of it.
- The accepted ADR is “记忆跨过进程退出”. “记忆留在 Rig Agent，跨过会话” is superseded. “跨过会话” still holds.
