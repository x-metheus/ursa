---
status: superseded by ADR-0003
---

# 记忆留在 Rig Agent，跨过会话

会话是一条连接，记忆是已经发生的听写和应答。人断开再连仍要接着说，所以记忆跟服务端进程走：Flowcat 只送进这一次新的听写，被打断的应答不记入。进程退出，记忆才清空。

## Considered Options

- 把听写和应答记在 Flowcat 的上下文里，连接一断就清空。
- 在服务端另写一份跟 Rig 无关的对话记录。
