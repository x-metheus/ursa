# 03: 网页常开，热点按需

**What to build:** `EspHttpServer` 从进程启动就开着并绑所有接口，站点在线时不随热点关闭而停。热点只在站点这次开机还没上过线时开（第一次开机，或存档网络连不上），一旦开了就留到下次重启，不主动关。

**Blocked by:** None (can start immediately).

**Status:** ready-for-agent

- [ ] httpd 在进程启动时建立，且在 AP / Mixed / STA 三种模式下都可访问
- [ ] 站点拿到地址后，热点不再需要保持；httpd 仍在站点地址上监听
- [ ] 热点只在站点这次开机还没上过线时启动
- [ ] 已启动的热点在运行期间不会被主动关闭
- [ ] 已知代价被保留在注释或 ADR 引用里：`apply_wifi` 会 stop → set_configuration → start，重启 Wi-Fi 会断开 WebSocket 并打断进行中的连接
