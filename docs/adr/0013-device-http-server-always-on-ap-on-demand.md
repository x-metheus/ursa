---
status: accepted
---

# 板上网页随进程常开，热点只在没有地址时开

板子的 HTTP 服务（`firmware/src/provision.rs` 的 `portal()`）从进程启动就开着，绑所有接口，所以 STA 模式下用板子拿到的地址也能访问。热点（AP）只在客户端还没有站点地址时开——第一次开机，或换了网络连不上；一旦开了就留到下次重启，不主动关。板屏不显示服务端地址；那一项只在手机上的页里填和改。

## Considered Options

- AP 与网页一起常开，任何时刻都能连 `Ursa-XXXXXX` 进网页。
- 每次点板屏的 Wi-Fi 行都重开 AP，也接受这一下断线。

## Consequences

- 在线时改设置完全不碰 Wi-Fi 模式，因此不会断掉正在进行的连接。
- 改 Wi-Fi 模式（`apply_wifi` 的 stop → set_configuration → start）会重启 Wi-Fi，WebSocket 断开，正在进行的会话被打断。开合 AP 都属于改模式，所以是断线的，不是免费的。
- 常用设置走「板屏 → Wi-Fi → `http://<板子地址>/`」这条入口。人需要知道板子地址，由板屏那页的 `portal-line` 显示：AP 开着时是热点地址，站点在线时是板子拿到的地址。手机上的页不显示地址——人能打开它，就已经说明他知道地址了。
