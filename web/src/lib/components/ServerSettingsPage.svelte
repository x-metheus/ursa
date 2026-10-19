<script lang="ts">
  import { onMount } from "svelte";
  import { readServer, saveServer, Refused, Unreachable, type ServerSettings } from "../api";

  let { onBack }: { onBack: () => void } = $props();

  let host = $state("");
  let port = $state("");
  /** 设备上已经保存的设置，用来回显和判断保存是否真的生效。 */
  let saved = $state<ServerSettings | null>(null);
  let loading = $state(true);
  let busy = $state(false);
  let problem = $state<string | null>(null);
  /** 请求没到设备：这不是保存结果。 */
  let unreachable = $state(false);
  let note = $state<string | null>(null);

  function apply(settings: ServerSettings) {
    saved = settings;
    host = settings.host;
    port = settings.port;
  }

  async function load() {
    loading = true;
    try {
      apply(await readServer());
      unreachable = false;
    } catch (error) {
      // 手机暂时够不到设备，不等于设备上的地址坏了。
      if (error instanceof Unreachable) {
        unreachable = true;
      } else {
        problem = "读取服务端设置失败";
      }
    } finally {
      loading = false;
    }
  }

  async function submit(event: SubmitEvent) {
    event.preventDefault();
    if (!host.trim()) {
      problem = "请填写服务端主机";
      note = null;
      return;
    }
    busy = true;
    problem = null;
    note = null;
    unreachable = false;
    try {
      // 路径不在输入框里，但旧配置可能带一段：原样带回，保存不丢。
      const settings = await saveServer(host, port, saved?.path ?? "");
      apply(settings);
      // 只有设备回报已保存的设置才算保存成功。
      note = "服务端地址已保存";
    } catch (error) {
      if (error instanceof Unreachable) {
        unreachable = true;
      } else if (error instanceof Refused) {
        problem =
          error.code === "host"
            ? "请填写服务端主机"
            : error.code === "address"
              ? "主机和端口拼不成有效地址。端口应为数字，地址形如 192.168.1.10:8080"
              : error.code === "address-too-long"
                ? "地址太长，设备存不下。请换一个更短的主机名"
                : error.code === "store"
                  ? "设备没能保存地址，原来的设置没有改变"
                  : "设备没有接受这个地址";
      } else {
        problem = "保存请求没有发出去";
      }
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    void load();
  });

  let portHint = $derived(saved?.defaultPort ?? "8080");
</script>

<main class="flex flex-1 flex-col gap-4 p-4 pb-8">
  <header class="flex items-center gap-2 pt-2">
    <button class="btn btn-sm btn-ghost touch-target" onclick={onBack} aria-label="返回">←</button>
    <h1 class="text-xl font-semibold">服务端设置</h1>
  </header>

  {#if unreachable}
    <div class="alert alert-warning" role="status">
      <span>
        暂时无法访问设备，因此还不知道这次保存的结果。请查看圆屏上的设备地址，或连接设备的配网热点后再打开本页。
      </span>
    </div>
  {/if}

  <section class="card bg-base-200">
    <div class="card-body gap-2">
      <h2 class="card-title text-base">当前地址</h2>
      {#if loading}
        <p class="text-sm opacity-70">正在读取设备上的设置…</p>
      {:else if saved?.url}
        <p class="font-mono text-lg">{saved.host}:{saved.port}</p>
        <p class="text-sm opacity-70 break-all">连接地址 <span class="font-mono">{saved.url}</span></p>
      {:else}
        <p class="text-sm opacity-70">设备还没有可用的服务端地址。</p>
      {/if}
      <p class="text-xs opacity-60">
        整台设备共用这一份地址，所有无线网络下都相同。切换 Wi-Fi 不会改变它；修改它也不会重新配置 Wi-Fi。
      </p>
    </div>
  </section>

  <form class="card bg-base-200" onsubmit={submit}>
    <div class="card-body gap-3">
      <h2 class="card-title text-base">修改服务端地址</h2>
      <label class="flex flex-col gap-1">
        <span class="py-1 text-sm">主机</span>
        <input
          class="input w-full touch-target"
          name="host"
          bind:value={host}
          autocapitalize="none"
          autocomplete="off"
          spellcheck="false"
          inputmode="url"
          placeholder="192.168.1.10"
        />
      </label>
      <label class="flex flex-col gap-1">
        <span class="py-1 text-sm">端口</span>
        <input
          class="input w-full touch-target"
          name="port"
          bind:value={port}
          inputmode="numeric"
          autocomplete="off"
          placeholder={portHint}
        />
      </label>
      <p class="text-xs opacity-60">
        端口留空使用默认端口 {portHint}。保存后设备会用新地址连接服务端，不需要重新填写 Wi-Fi 密码。
      </p>
      {#if problem}
        <p class="text-sm text-error" role="alert">{problem}</p>
      {/if}
      {#if note}
        <p class="text-sm text-success" role="status">{note}</p>
      {/if}
      <button class="btn btn-primary touch-target" type="submit" disabled={busy || loading}>
        {busy ? "保存中…" : "保存"}
      </button>
    </div>
  </form>
</main>
