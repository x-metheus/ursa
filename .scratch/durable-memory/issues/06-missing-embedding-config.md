# 06: 没配 embedding 时服务端明显失败

**What to build:** embedding 要有地址、密钥和模型名，和听写、文本模型、合成一样。缺了任何一项，服务端启动失败，并说出缺的是哪一项。

**Blocked by:** 03: 挤出的应答能按当前听写取回

**Status:** ready-for-agent

- [ ] 缺少 embedding 的地址、密钥或模型名时，服务端以失败退出
- [ ] 失败输出点名每一个缺的配置项
