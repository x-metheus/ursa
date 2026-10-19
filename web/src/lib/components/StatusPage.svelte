<script lang="ts">
  import { onMount } from "svelte";
  import { readStatus, Unreachable, type DeviceStatus } from "../api";

  let { onOpen }: { onOpen: (page: "wifi" | "server") => void } = $props();
  let status = $state<DeviceStatus | null>(null);
  let unreachable = $state(false);
  let loading = $state(true);

  async function refresh() {
    try {
      status = await readStatus();
      unreachable = false;
    } catch (error) {
      // 手机暂时够不到设备，不等于 Wi-Fi 没连上。
      unreachable = error instanceof Unreachable;
    } finally {
      loading = false;
    }
  }

  onMount(() => {
    void refresh();
    const timer = setInterval(() => void refresh(), 5000);
    return () => clearInterval(timer);
  });

  let linkText = $derived(
    status === null
      ? "正在读取设备状态"
      : status.link === "online"
        ? "已连上无线网络"
        : status.link === "connecting"
          ? "正在连接无线网络"
          : "未连接无线网络",
  );

  let linkBadge = $derived(
    status?.link === "online" ? "badge-success" : status?.link === "connecting" ? "badge-warning" : "badge-ghost",
  );

  /** 自动选择当前在做什么。设备给结构化字段，页面只负责翻成一句话。 */
  let autoText = $derived.by(() => {
    const auto = status?.auto;
    if (!auto) return null;
    switch (auto.phase) {
      case "online":
        return null;
      case "connecting":
        return auto.trying ? `正在自动尝试 ${auto.trying}` : "正在自动尝试已保存网络";
      case "waiting": {
        // 热点是要求开着而不是已经开着：重配 Wi-Fi 期间它可能暂时不在。
        // 只有真的读到热点地址才说已开启。
        const prefix = status?.hotspot
          ? "没有可用的已保存网络，配网热点已开启"
          : "没有可用的已保存网络，正在开启配网热点";
        return auto.retryIn === null ? prefix : `${prefix}，${auto.retryIn} 秒后重试`;
      }
      default:
        return "正在查找可用的已保存网络";
    }
  });
</script>

<main class="flex flex-1 flex-col gap-4 p-4 pb-8">
  <header class="pt-4">
    <h1 class="text-2xl font-semibold">Ursa</h1>
    <p class="text-sm opacity-70">设备管理页</p>
  </header>

  {#if unreachable}
    <div class="alert alert-warning" role="status">
      <span>
        暂时无法访问设备。手机可能换了网络，或设备地址变了；请查看圆屏上的地址，或连接设备的配网热点后重新打开本页。
      </span>
    </div>
  {/if}

  {#if status?.saveFailed}
    <div class="alert alert-error" role="alert">
      <span>无线网络已连上，但这组凭据没能保存，重启后需要重新填写。</span>
    </div>
  {/if}

  <section class="card bg-base-200">
    <div class="card-body gap-3">
      <div class="flex items-center justify-between">
        <h2 class="card-title text-base">当前状态</h2>
        <span class="badge {linkBadge}">
          {status?.link === "online" ? "在线" : status?.link === "connecting" ? "连接中" : "离线"}
        </span>
      </div>
      <p class="text-lg">{linkText}</p>
      {#if autoText}
        <p class="text-sm opacity-70">{autoText}</p>
      {/if}
      {#if status?.ssid}
        <div class="flex items-center justify-between text-sm">
          <span class="opacity-70">网络</span>
          <span class="font-medium">{status.ssid}</span>
        </div>
      {/if}
      {#if status?.address}
        <div class="flex items-center justify-between text-sm">
          <span class="opacity-70">设备地址</span>
          <span class="font-mono">{status.address}</span>
        </div>
      {/if}
      {#if status?.portal}
        <div class="flex items-center justify-between text-sm">
          <span class="opacity-70">管理页地址</span>
          <span class="font-mono">{status.portal}</span>
        </div>
      {/if}
      {#if status?.hotspot}
        <div class="flex items-center justify-between text-sm">
          <span class="opacity-70">配网热点</span>
          <span class="font-mono">{status.hotspot}</span>
        </div>
      {/if}
      <button class="btn btn-sm btn-ghost touch-target self-end" onclick={() => void refresh()} disabled={loading}>
        {loading ? "读取中…" : "刷新"}
      </button>
    </div>
  </section>

  <nav class="flex flex-col gap-2">
    <button class="btn btn-lg justify-between touch-target" onclick={() => onOpen("wifi")}>
      <span>Wi-Fi</span>
      <span class="text-sm font-normal opacity-70">{status?.ssid ?? "配置网络"}</span>
    </button>
    <button class="btn btn-lg justify-between touch-target" onclick={() => onOpen("server")}>
      <span>服务端设置</span>
      <span class="text-sm font-normal opacity-70">地址与端口</span>
    </button>
  </nav>

  <p class="mt-auto text-center text-xs opacity-50">页面随设备离线提供，不需要互联网。</p>
</main>
