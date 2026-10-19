<script lang="ts">
  import { onMount } from "svelte";
  import {
    ATTEMPT_POLL_MS,
    connectNetwork,
    connectSaved,
    forgetSaved,
    readNetworks,
    readSaved,
    readStatus,
    Refused,
    requestScan,
    setPresence,
    setSavedAutojoin,
    Unreachable,
    updateSavedPassword,
    type DeviceStatus,
    type Networks,
    type Outcome,
    type Presence,
    type SavedNetwork,
    type SavedNetworks,
    type Security,
    type VisibleNetwork,
  } from "../api";

  let { onBack }: { onBack: () => void } = $props();

  /** 页面可见时的刷新间隔，与设备侧一致。 */
  const SCAN_POLL_MS = 15_000;
  /** 第一次拿结果或扫描在飞时的短间隔，不让用户干等 15 秒。 */
  const SCAN_WAIT_MS = 2_000;

  let status = $state<DeviceStatus | null>(null);
  let networks = $state<Networks | null>(null);
  let haveList = $state(false);
  /** 最近一次手动刷新 / 进入页面的时间。之后几秒用短间隔取结果。 */
  let listAskedAt = $state(0);
  let listProblem = $state(false);
  /** 页面可见性。后台不刷新列表，设备侧也暂停周期扫描。 */
  let visible = $state(document.visibilityState === "visible");
  let busy = $state(false);
  let problem = $state<string | null>(null);
  /** 请求没到设备：这不是连接结果。 */
  let unreachable = $state(false);
  /**
   * 已经提交、设备还没开始报结果的网络名，以及提交前看到的尝试序号。
   *
   * 连接请求只排队，设备下一拍才把状态打成「连接中」。设备用 `attempt` 序号
   * 标记每次接受的请求：只有序号超过提交前的值，才说明这次请求已被接住，
   * 本地这条可以让位给设备的 `last.outcome`。同名网络的旧快照序号不变，
   * 不会提前结束轮询。
   */
  let optimistic = $state<{ ssid: string; before: number } | null>(null);
  /** 第一次读状态成功之前一直重试：否则挂载时一次失败就再也不刷新了。 */
  let haveStatus = $state(false);
  /** 设备有没有收下当前的可见性。请求失败时等设备重新可达再补报。 */
  /** 已保存网络操作失败时的提示。详情面板没开时也要看得见。 */
  let savedError = $state<string | null>(null);
  let presenceSent = $state(false);
  /** 组件还挂在页面上。卸载之后不再补报可见性。 */
  let mounted = true;
  /** 已保存网络，按最近成功连接排序。 */
  let saved = $state<SavedNetworks | null>(null);
  let savedProblem = $state(false);
  /** 正在查看的已保存网络详情。 */
  let detail = $state<SavedNetwork | null>(null);
  let detailPassword = $state("");
  let detailProblem = $state<string | null>(null);
  let detailBusy = $state(false);
  /** 忘记网络前要确认一次。当前网络也走这里。 */
  let confirmForget = $state(false);
  /**
   * 忘记当前网络之后的结果提示。设备会立即断开，所以这条提示要说明网页
   * 可能失联，以及怎么重新进入管理页。
   */
  let forgetNotice = $state<string | null>(null);
  /**
   * 刚忘记的当前网络身份（名称 + 安全类型）。同名不同安全类型是两条记录，
   * 只比名称会把还在用的那条误当成已经换掉。
   */
  let forgotten = $state<{ ssid: string; security: Security } | null>(null);
  /**
   * 忘记当前网络后一直读到恢复有结论：另一条网络取得地址，或配网热点起来。
   * 恢复中的掉线和换候选都不算结论。
   */
  let forgetWatch = $state(false);

  /** 手动添加 / 点列表之后要密码的那一行。 */
  let target = $state<VisibleNetwork | null>(null);
  /** 手动输入隐藏网络。 */
  let manual = $state(false);
  let ssid = $state("");
  let password = $state("");
  let manualSecurity = $state<Security>("wpa2");
  /** 手动添加的网络是否隐藏。不广播名称的网络要在这里标记，自动连接才会重试它。 */
  let manualHidden = $state(true);

  let attempt = $derived(status?.last ?? null);
  let waiting = $derived(attempt?.outcome === "connecting" || optimistic !== null);
  /**
   * 手动换网失败后设备还在恢复：撤回原网络、改试其他候选，最后回到热点。
   * 这条结果与当前链路分开，恢复成功也不会抹掉它；但页面要一直读到恢复有
   * 结论，才能把「正在尝试恢复」换成实际落点。恢复中的掉线、正在试别的
   * 候选都不是结论。
   */
  let recovering = $derived.by(() => {
    if (status === null || attempt === null) return false;
    if (attempt.outcome !== "timed-out" && attempt.outcome !== "rejected") return false;
    // 已经在线：恢复成功；自动选择也会停在 `online`。同一个网络恢复回来
    // 时名称等于目标名，不能用「名称变了」来判断。
    if (status.link === "online" && status.auto.phase === "online") return false;
    // 整轮候选（含这次撤回）都失败了，热点真的起来：没有别的恢复步骤。
    return !(status.auto.phase === "waiting" && status.hotspot !== null);
  });
  let current = $derived(networks?.networks ?? []);

  const outcomeText: Record<Outcome, string> = {
    connecting: "正在连接…",
    online: "已取得可用地址",
    "timed-out": "30 秒内没有取得可用地址",
    rejected: "设备没有接受这组设置",
  };

  const securityText: Record<Security, string> = {
    open: "开放网络",
    wep: "WEP（不支持）",
    wpa: "WPA",
    "wpa-wpa2": "WPA/WPA2 个人",
    wpa2: "WPA2 个人",
    wpa3: "WPA3 个人",
    "wpa2-wpa3": "WPA2/WPA3 个人",
    "wpa2-enterprise": "企业认证（不支持）",
    wapi: "WAPI（不支持）",
    unknown: "未知类型（不支持）",
  };

  function signalText(signal: number): string {
    if (signal >= -55) return "信号强";
    if (signal >= -70) return "信号一般";
    return "信号弱";
  }

  async function refresh() {
    try {
      status = await readStatus();
      haveStatus = true;
      unreachable = false;
      // 只认序号前进：设备接住这次请求之后序号才会变大。同名网络的旧快照
      // 和旧结论都不算这次提交的结果。
      if (optimistic !== null && status.attempt > optimistic.before) {
        optimistic = null;
      }
      if (forgotten !== null) {
        // 只有两种稳定结果能收起「正在断开」：另一条网络已经取得地址，
        // 或者这一轮候选已经试完、设备改由配网热点提供入口。同名不同安全
        // 类型也算另一条；恢复中的掉线、正在试别的候选都不是结论。
        //
        // 热点开过就留到重启，所以单独看到 `status.hotspot` 不算结论：
        // 忘记之前它就开着时，旧快照会把提示提前收掉。要求恢复状态已经
        // 进入等待轮次，才说明这一轮确实没留下可用候选。
        const sameNetwork =
          status.ssid === forgotten.ssid &&
          status.security === forgotten.security;
        const movedOn =
          (status.link === "online" && status.ssid !== null && !sameNetwork) ||
          (status.auto.phase === "waiting" && status.hotspot !== null);
        if (movedOn) {
          forgotten = null;
          forgetNotice = null;
          forgetWatch = false;
        }
      }
    } catch (error) {
      if (error instanceof Unreachable) {
        unreachable = true;
      }
    }
  }

  async function refreshNetworks() {
    try {
      networks = await readNetworks();
      haveList = true;
      listProblem = false;
    } catch {
      // 列表读不到不宣告 Wi-Fi 失败；保留上一次的结果，顶部已有失联提示。
      listProblem = true;
    }
  }

  /** 手动刷新 / 进入页面：请求设备立刻扫一次，拿不到就退回只读快照。 */
  async function refreshList() {
    try {
      networks = await requestScan();
      haveList = true;
      listAskedAt = Date.now();
      listProblem = false;
    } catch (error) {
      // 页面刚回来、设备还没应用可见状态（或正在连接）时收不到刷新：
      // 退回到只读列表，周期扫描下一拍会补上。
      if (error instanceof Refused) {
        // 设备还没应用可见状态：先读快照，并在接下来几秒里短间隔再取。
        listAskedAt = Date.now();
        await refreshNetworks();
      } else {
        listProblem = true;
      }
    }
  }

  function savedFor(ssid: string, security: Security): SavedNetwork | undefined {
    return saved?.networks.find(
      (network) => network.ssid === ssid && network.security === security,
    );
  }

  async function refreshSaved() {
    try {
      const next = await readSaved();
      saved = next;
      savedProblem = false;
      // 详情面板跟着同一份列表走：当前标记、自动加入和「已被忘记」都
      // 以设备为准，不让打开着的旧快照继续显示。
      if (detail !== null) {
        detail =
          next.networks.find(
            (seen) =>
              seen.ssid === detail?.ssid && seen.security === detail?.security,
          ) ?? null;
        if (detail === null) {
          confirmForget = false;
        }
      }
    } catch {
      // 已保存列表读不到不影响当前链路和附近网络；保留上一次的结果。
      savedProblem = true;
    }
  }

  /**
   * 已保存网络的连接与密码更新共用：先确认设备状态已知（序号基线可信），
   * 再提交并等设备的 `attempt` 序号前进。
   */
  async function submitSaved(
    name: string,
    send: () => Promise<DeviceStatus>,
    keepDetail: boolean,
  ): Promise<boolean> {
    if (!haveStatus || status === null) {
      savedError = "正在读取设备状态，请稍候再试";
      if (detail !== null) {
        detailProblem = savedError;
      }
      return false;
    }
    const before = status.attempt;
    detailBusy = true;
    detailProblem = null;
    savedError = null;
    unreachable = false;
    try {
      status = await send();
      optimistic = { ssid: name, before };
      if (!keepDetail) {
        detail = null;
      }
      if (mounted && visible) {
        void reportPresence("visible");
      }
      return true;
    } catch (error) {
      if (error instanceof Unreachable) {
        unreachable = true;
      } else {
        // 附近列表里点已保存网络时详情面板没开；错误要落在页面能看见的地方。
        const message =
          error instanceof Refused ? refusal(error.code) : "请求没有发出去";
        savedError = message;
        if (detail !== null) {
          detailProblem = message;
        }
      }
      return false;
    } finally {
      detailBusy = false;
    }
  }

  async function connectSavedNetwork(network: SavedNetwork) {
    if (await submitSaved(network.ssid, () => connectSaved(network), false)) {
      void refreshSaved();
    }
  }

  async function updateDetailPassword(event: SubmitEvent) {
    event.preventDefault();
    const network = detail;
    if (network === null) {
      return;
    }
    if (detailPassword.length === 0) {
      detailProblem = "请填写密码";
      return;
    }
    if (
      await submitSaved(
        network.ssid,
        () => updateSavedPassword(network, detailPassword),
        true,
      )
    ) {
      detailPassword = "";
      void refreshSaved();
    }
  }

  async function toggleAutojoin(event: Event) {
    // 浏览器在 `onchange` 之前已经翻过开关。保存没成功时要把开关拨回去，
    // 否则界面看起来像已经改好了——持久化失败不能宣告成功。
    // `currentTarget` 只在事件派发期间有效，先拿住元素本身。
    const input = event.currentTarget as HTMLInputElement;
    const network = detail;
    if (network === null) {
      return;
    }
    detailBusy = true;
    detailProblem = null;
    savedError = null;
    try {
      saved = await setSavedAutojoin(network, !network.autojoin);
      detail =
        saved.networks.find(
          (seen) =>
            seen.ssid === network.ssid && seen.security === network.security,
        ) ?? null;
    } catch (error) {
      input.checked = network.autojoin;
      if (error instanceof Unreachable) {
        unreachable = true;
      } else if (error instanceof Refused) {
        detailProblem = refusal(error.code);
      } else {
        detailProblem = "自动加入设置没有保存";
      }
    } finally {
      detailBusy = false;
    }
  }

  async function forgetDetail() {
    const network = detail;
    if (network === null) {
      return;
    }
    detailBusy = true;
    detailProblem = null;
    savedError = null;
    try {
      saved = await forgetSaved(network);
      detail = null;
      confirmForget = false;
      if (network.current) {
        // 设备先删记录再断开：从这一刻起它可能改试别的网络或开热点，手机
        // 也可能暂时够不到它。这里只说操作已完成，不断言新的链路。
        forgotten = { ssid: network.ssid, security: network.security };
        forgetNotice =
          "已删除这条网络的凭据，设备正在断开。若本页随后无法访问，请查看圆屏上的新地址，或连接设备的配网热点后重新打开。";
        forgetWatch = true;
      }
    } catch (error) {
      if (error instanceof Unreachable) {
        // 当前网络刚断开时，请求可能正好落在断点之后：不能把它说成失败，
        // 也不能断言记录已经删除。
        unreachable = true;
        if (network.current) {
          forgotten = { ssid: network.ssid, security: network.security };
          forgetNotice =
            "设备可能已经断开，但本页没能读到删除结果。请查看圆屏上的新地址，或连接设备的配网热点后重新打开，确认这条网络是否还在。";
          forgetWatch = true;
        }
      } else if (error instanceof Refused) {
        detailProblem = refusal(error.code);
      } else {
        detailProblem = "网络没有忘记";
      }
    } finally {
      detailBusy = false;
    }
  }

  /** 点附近列表的一行：已保存的同身份网络直接用保存的凭据。 */
  function chooseNearby(network: VisibleNetwork) {
    const known = savedFor(network.ssid, network.security);
    if (known) {
      void connectSavedNetwork(known);
      return;
    }
    begin(network);
  }

  /**
   * 点列表里的一行：开放网络直接连，需要密码的展开表单；`null` 是手动添加
   * 隐藏网络。
   */
  function begin(network: VisibleNetwork | null) {
    target = network;
    manual = network === null;
    problem = null;
    unreachable = false;
    password = "";
    ssid = "";
    manualSecurity = "wpa2";
    manualHidden = true;
    if (network?.security === "open") {
      void submit();
    }
  }

  async function submit(event?: SubmitEvent) {
    event?.preventDefault();
    // 只判空，不改网络名：前后的空格也可能是名字的一部分。
    const chosen = target;
    const name = chosen ? chosen.ssid : ssid;
    if (name.trim().length === 0) {
      problem = "请填写网络名称";
      return;
    }
    if (chosen && !chosen.supported) {
      problem = "设备不支持这种安全类型";
      return;
    }
    if (chosen && chosen.security !== "open" && password.length === 0) {
      problem = "请填写密码";
      return;
    }
    // 序号基线必须来自设备：还没读到状态时提交，`before` 会当成 0，
    // 设备已有的旧序号会让这条提交被误判成已经接住。
    if (!haveStatus || status === null) {
      problem = "正在读取设备状态，请稍候再试";
      return;
    }
    busy = true;
    problem = null;
    unreachable = false;
    // 提交前看到的序号。POST 的响应可能是设备处理之前的旧快照，只有之后读到
    // 更大的序号才算这次请求被接住。
    const before = status.attempt;
    try {
      // 设备只排队这次连接，结果从 /api/status 读。
      if (chosen) {
        status = await connectNetwork({
          ssid: chosen.ssid,
          password,
          security: chosen.security,
          hidden: false,
        });
      } else {
        status = await connectNetwork({
          ssid: name,
          password,
          security: password.length === 0 ? "open" : manualSecurity,
          hidden: manualHidden,
        });
      }
      // POST 的响应可能是设备处理之前的旧快照，基线只取提交前的序号。
      optimistic = { ssid: name, before };
      // 连接期间设备暂停扫描，这里也不再刷新列表。
      target = null;
      manual = false;
      // 连接结束后设备会自己恢复扫描，页面也要把可见性续上。已经离开页面
      // 或切到后台时不再补报 visible：那会把设备重新拉回周期扫描。
      if (mounted && visible) {
        void reportPresence("visible");
      }
    } catch (error) {
      if (error instanceof Unreachable) {
        unreachable = true;
      } else if (error instanceof Refused) {
        problem = refusal(error.code);
      } else {
        problem = "连接请求没有发出去";
      }
    } finally {
      busy = false;
    }
  }

  function refusal(code: string | null): string {
    switch (code) {
      case "security-unsupported":
        return "设备不支持这种安全类型";
      case "password":
        return "请填写密码";
      case "ssid-too-long":
        return "网络名称超过 32 字节";
      case "password-too-long":
        return "密码超过 64 字节";
      case "full":
        return "已保存 10 个网络，请先忘记一个再添加";
      case "missing":
        return "这条已保存网络已经不在了";
      case "store":
        return "设备没能保存这次修改，请重试";
      case "autojoin":
        return "自动加入的取值不成立";
      default:
        return "设备没有接受这次网络请求";
    }
  }

  function presenceNow(): Presence {
    return visible ? "visible" : "background";
  }

  async function reportPresence(presence: Presence) {
    try {
      await setPresence(presence);
      // 只有当前页面状态与刚报的一致才算送达；中途又切走了就别覆盖。
      presenceSent = presenceNow() === presence;
    } catch {
      // 设备暂时够不着：下面的定时器会在可达之后再报一次。
      presenceSent = false;
    }
  }

  onMount(() => {
    mounted = true;
    // 进入 Wi-Fi 页立刻扫一次：先报可见，设备下一拍开始扫描。
    void reportPresence(presenceNow());
    void refresh();
    // 首次读取也会把重新进入页面之前就在进行的尝试接上。
    void refreshNetworks();
    void refreshSaved();
    if (visible) {
      void refreshList();
    }

    function onVisibility() {
      visible = document.visibilityState === "visible";
      void reportPresence(presenceNow());
      if (visible) {
        // 回到页面马上补一次，不用再等 15 秒。
        void refresh();
        void refreshList();
      }
    }
    document.addEventListener("visibilitychange", onVisibility);
    // 离开页面（组件卸载）时暂停周期扫描。
    return () => {
      mounted = false;
      document.removeEventListener("visibilitychange", onVisibility);
      void reportPresence("away");
    };
  });

  $effect(() => {
    // 可见时每 15 秒续租一次：设备侧的可见租约只有 45 秒，连接期间列表暂停
    // 刷新，不能靠列表读取续租。失败会在下一拍重试。
    if (visible) {
      const timer = setInterval(() => void reportPresence("visible"), SCAN_POLL_MS);
      return () => clearInterval(timer);
    }
    // 后台/离开报一次；没送达就重试到设备收下为止。租约同时兜住被系统
    // 直接杀掉的页面。
    if (presenceSent) {
      return;
    }
    const timer = setInterval(() => void reportPresence(presenceNow()), 5_000);
    return () => clearInterval(timer);
  });

  $effect(() => {
    // 状态：第一次成功之前一直重试；设备暂时够不着时也继续重试，手机换到
    // 可达网络后不用手动刷新就能读到这次尝试的结果。之后在等结果和换网
    // 失败后的恢复期间继续轮询：失败结果要一直保留，恢复却可能持续几个
    // 30 秒候选；只读到失败就停下，页面会一直停在「正在尝试恢复」。
    // 页面在后台不轮询：回到前台会立刻补一次。
    if (!visible || (haveStatus && !waiting && !recovering && !unreachable)) {
      return;
    }
    const timer = setInterval(() => void refresh(), ATTEMPT_POLL_MS);
    return () => clearInterval(timer);
  });

  $effect(() => {
    // 列表只在页面可见且没有在连接时刷新；离开或连接期间设备自己也不扫。
    // 刚进页面或扫描在飞时用短间隔取结果，有结果后回到 15 秒。
    if (!visible || waiting) {
      return;
    }
    const waitingForScan =
      !haveList || networks?.scanning || Date.now() - listAskedAt < 2 * SCAN_WAIT_MS;
    const interval = waitingForScan ? SCAN_WAIT_MS : SCAN_POLL_MS;
    const timer = setInterval(() => void refreshNetworks(), interval);
    return () => clearInterval(timer);
  });

  $effect(() => {
    // 已保存列表跟着状态刷新：连接成功后当前标记和最近成功顺序都会变。
    if (!visible) {
      return;
    }
    const timer = setInterval(() => void refreshSaved(), SCAN_POLL_MS);
    return () => clearInterval(timer);
  });

  $effect(() => {
    // 忘记当前网络之后一直读到恢复有结论：设备先删记录，下一拍才断开并
    // 改试其他候选，没有候选再开热点。这中间可能读到掉线、正在试另一个
    // 候选或等待下一轮，都不是结果，不能因此停止。手机可能在这段时间
    // 失联，失败交给顶部提示，不当作操作失败。`refresh` 看到另一条网络
    // 在线或热点真的起来之后收起提示并结束这次轮询。
    if (!visible || !forgetWatch) {
      return;
    }
    const timer = setInterval(() => {
      void refresh();
      void refreshSaved();
    }, ATTEMPT_POLL_MS);
    return () => clearInterval(timer);
  });
</script>

<main class="flex flex-1 flex-col gap-4 p-4 pb-8">
  <header class="flex items-center gap-2 pt-2">
    <button class="btn btn-sm btn-ghost touch-target" onclick={onBack} aria-label="返回">←</button>
    <h1 class="text-xl font-semibold">Wi-Fi</h1>
  </header>

  {#if unreachable}
    <div class="alert alert-warning" role="status">
      <span>
        暂时无法访问设备。这只说明手机现在到不了这块板，不能据此判断 Wi-Fi 有没有连上。
        请查看圆屏上的新地址，或把手机连到与设备相同的网络；也可以连接设备的配网热点后重新打开本页。
        本页不会读取或控制手机的系统 Wi-Fi 设置。
      </span>
    </div>
  {/if}
  <div class="alert alert-info" role="note">
    <span>
      连接或切换网络后，设备地址可能变化，手机也可能暂时到不了它。每次操作前请记下当前管理页地址；
      若页面中断，查看圆屏上的新地址或连接设备热点，不要据此认定 Wi-Fi 连接失败。
    </span>
  </div>

  {#if status?.saveFailed}
    <div class="alert alert-error" role="alert">
      <span>无线网络已连上，但这组凭据没能保存，重启后需要重新填写。</span>
    </div>
  {/if}

  {#if savedError}
    <div class="alert alert-error" role="alert">
      <span>{savedError}</span>
    </div>
  {/if}
  {#if forgetNotice}
    <div class="alert alert-info" role="status">
      <span>{forgetNotice}</span>
    </div>
  {/if}

  <section class="card bg-base-200">
    <div class="card-body gap-2">
      <h2 class="card-title text-base">当前网络</h2>
      {#if status?.ssid}
        <p class="text-lg font-medium">{status.ssid}</p>
        <p class="text-sm opacity-70">
          {status.link === "online" ? "已取得可用地址" : status.link === "connecting" ? "正在连接" : "未连上"}
          {#if status.address}<span class="font-mono"> · {status.address}</span>{/if}
        </p>
        <p class="text-sm opacity-70">
          {#if status.security}{securityText[status.security]}{/if}
          {#if status.signal !== null}
            · {signalText(status.signal)}
          {/if}
        </p>
      {:else}
        <p class="text-sm opacity-70">设备还没有可用的无线网络。</p>
      {/if}
      {#if status?.auto && status.auto.phase !== "online"}
        <p class="text-sm opacity-70">
          {#if status.auto.phase === "connecting"}
            正在自动尝试 {status.auto.trying ?? "已保存网络"}
          {:else if status.auto.phase === "waiting"}
            {#if status.hotspot}
              没有可用的已保存网络，配网热点已开启
            {:else}
              没有可用的已保存网络，正在开启配网热点
            {/if}
            {#if status.auto.retryIn !== null}，{status.auto.retryIn} 秒后重试{/if}
          {:else}
            正在查找可用的已保存网络
          {/if}
        </p>
      {/if}
      {#if attempt}
        <div class="divider my-1"></div>
        <p class="text-sm">
          最近一次尝试：<span class="font-medium">{attempt.ssid}</span>
          —— {outcomeText[attempt.outcome]}
        </p>
        {#if attempt.outcome === "timed-out" || attempt.outcome === "rejected"}
          <p class="text-sm opacity-70">
            这次换网没有成功
            {#if status?.link === "online" && status.ssid}
              {#if status.ssid === attempt.ssid}
                ，设备重新连上了 {status.ssid}。这条失败结果会一直保留到下一次手动尝试。
              {:else}
                ，设备已恢复到 {status.ssid}。这条失败结果会一直保留到下一次手动尝试。
              {/if}
            {:else if recovering}
              ，设备正在尝试恢复到原来的网络。这条失败结果会一直保留到下一次手动尝试。
            {:else}
              ，原来的网络和其他已保存网络都没能恢复，配网热点已开启：查看圆屏上的地址，或连接设备热点后重新打开本页。这条失败结果会一直保留到下一次手动尝试。
            {/if}
          </p>
        {/if}
        <p class="text-xs opacity-60">
          只有取得可用地址才会保存这组凭据；失败不会覆盖原来能用的网络。
        </p>
      {/if}
      {#if optimistic !== null && status !== null && status.attempt <= optimistic.before}
        <p class="text-sm opacity-70">已提交 {optimistic.ssid}，正在等设备开始连接…</p>
      {/if}
      {#if waiting}
        <p class="text-xs opacity-60">连接期间暂停扫描附近网络。</p>
      {/if}
    </div>
  </section>

  <section class="card bg-base-200">
    <div class="card-body gap-2">
      <h2 class="card-title text-base">已保存网络</h2>
      {#if saved === null}
        <p class="text-sm opacity-70">
          {savedProblem ? "暂时读不到已保存网络，稍后会自动重试。" : "正在读取已保存网络…"}
        </p>
      {:else if saved.networks.length === 0}
        <p class="text-sm opacity-70">还没有保存过的网络。成功接入后会出现在这里。</p>
      {:else}
        <ul class="flex flex-col">
          {#each saved.networks as network (network.ssid + "\u0000" + network.security)}
            <li class="border-base-300 border-b last:border-b-0">
              <button
                class="flex w-full items-center justify-between gap-3 py-3 text-left touch-target"
                type="button"
                onclick={() => {
                  detail = network;
                  detailPassword = "";
                  detailProblem = null;
                  confirmForget = false;
                }}
                aria-label="查看 {network.ssid}"
              >
                <span class="flex min-w-0 flex-col">
                  <span class="truncate font-medium">{network.ssid}</span>
                  <span class="text-xs opacity-60">
                    {securityText[network.security]}
                    {#if network.hidden}· 隐藏{/if}
                    {#if !network.autojoin}· 不自动加入{/if}
                  </span>
                </span>
                {#if network.current}
                  <span class="badge badge-success badge-sm shrink-0">当前</span>
                {:else}
                  <span class="shrink-0 text-xs opacity-60">查看</span>
                {/if}
              </button>
            </li>
          {/each}
        </ul>
      {/if}
      {#if saved?.full}
        <p class="text-xs text-warning">已保存 {saved.max} 条，达到上限。新增网络前请先忘记一个。</p>
      {/if}
    </div>
  </section>

  {#if detail}
    <section class="card bg-base-200">
      <div class="card-body gap-3">
        <div class="flex items-center justify-between gap-2">
          <h2 class="card-title text-base">{detail.ssid}</h2>
          <button
            class="btn btn-sm btn-ghost touch-target"
            type="button"
            onclick={() => {
              detail = null;
              confirmForget = false;
            }}
          >
            关闭
          </button>
        </div>
        <p class="text-sm opacity-70">
          {securityText[detail.security]}
          {#if detail.hidden}· 隐藏网络{/if}
          {#if detail.current}· 当前连接{/if}
        </p>
        {#if !detail.current}
          {@const known = detail}
          <button
            class="btn btn-primary touch-target"
            type="button"
            disabled={detailBusy || waiting}
            onclick={() => void connectSavedNetwork(known)}
          >
            {detailBusy ? "提交中…" : "连接"}
          </button>
          <p class="text-xs opacity-60">
            切换到这条网络会改变设备地址，手机可能暂时到不了它。确认还能通过圆屏地址或配网热点进入管理页。
          </p>
        {/if}
        <label class="flex items-center justify-between gap-2 py-1">
          <span class="text-sm">自动加入</span>
          <input
            class="toggle"
            type="checkbox"
            checked={detail.autojoin}
            disabled={detailBusy}
            onchange={(event) => void toggleAutojoin(event)}
          />
        </label>
        <p class="text-xs opacity-60">
          关闭后仍保留凭据，也能手动连接；当前连接不会因此断开。
        </p>
        {#if detail.security === "open"}
          <p class="text-xs opacity-60">开放网络不保存密码，无需更新。</p>
        {:else}
          <form class="flex flex-col gap-2" onsubmit={updateDetailPassword}>
            <label class="flex flex-col gap-1">
              <span class="py-1 text-sm">更新密码</span>
              <input
                class="input w-full touch-target"
                type="password"
                bind:value={detailPassword}
                autocomplete="off"
                placeholder="验证成功后才替换旧密码"
              />
            </label>
            <button class="btn btn-outline touch-target" type="submit" disabled={detailBusy || waiting}>
              {detailBusy ? "提交中…" : "更新密码"}
            </button>
          </form>
        {/if}
        {#if detailProblem}
          <p class="text-sm text-error">{detailProblem}</p>
        {/if}
        {#if confirmForget}
          <div class="alert {detail.current ? "alert-error" : "alert-warning"}" role="alert">
            {#if detail.current}
              <span>
                忘记后设备会删除这条网络的凭据并立即断开，本页可能随之失联。设备随后会尝试其他允许自动加入的网络；没有可用候选时开启配网热点，可用圆屏上的地址或设备热点重新进入管理页。需要时得重新填写密码。确认忘记 {detail.ssid}？
              </span>
            {:else}
              <span>忘记后这台设备不再保留这条网络的密码，需要时得重新填写。确认忘记 {detail.ssid}？</span>
            {/if}
          </div>
          <div class="flex gap-2">
            <button
              class="btn btn-error touch-target flex-1"
              type="button"
              disabled={detailBusy}
              onclick={() => void forgetDetail()}
            >
              {detailBusy ? "提交中…" : "确认忘记"}
            </button>
            <button
              class="btn btn-ghost touch-target"
              type="button"
              onclick={() => (confirmForget = false)}
            >
              取消
            </button>
          </div>
        {:else}
          <button
            class="btn btn-ghost touch-target text-error"
            type="button"
            onclick={() => (confirmForget = true)}
          >
            忘记网络
          </button>
          {#if detail.current}
            <p class="text-xs opacity-60">
              忘记当前网络会立即断开这台设备；请先确认手机上还能通过圆屏地址或配网热点进入管理页。
            </p>
          {/if}
        {/if}
      </div>
    </section>
  {/if}

  <section class="card bg-base-200">
    <div class="card-body gap-2">
      <div class="flex items-center justify-between gap-2">
        <h2 class="card-title text-base">附近网络</h2>
        <button
          class="btn btn-sm btn-ghost touch-target"
          type="button"
          onclick={() => void refreshList()}
          disabled={waiting}
        >
          刷新
        </button>
      </div>
      <p class="text-xs opacity-60">
        连接任何一个网络都会切换设备当前链路：设备地址可能变化，手机也可能暂时到不了它。记下当前地址，必要时查看圆屏上的新地址或连接设备热点。
      </p>
      {#if waiting}
        <p class="text-sm opacity-70">连接进行中，列表暂时不刷新。</p>
      {:else if current.length === 0}
        <p class="text-sm opacity-70">
          {networks?.scanning ? "正在扫描附近网络…" : "还没有扫描结果。"}
        </p>
      {:else}
        <ul class="flex flex-col">
          {#each current as network (network.ssid + "\u0000" + network.security)}
            {@const known = savedFor(network.ssid, network.security)}
            <li class="border-base-300 border-b last:border-b-0">
              <button
                class="flex w-full items-center justify-between gap-3 py-3 text-left touch-target disabled:opacity-50"
                type="button"
                disabled={!network.supported || waiting}
                onclick={() => chooseNearby(network)}
                aria-label="连接 {network.ssid}"
              >
                <span class="flex min-w-0 flex-col">
                  <span class="truncate font-medium">
                    {network.ssid}
                    {#if known}<span class="badge badge-ghost badge-sm ml-1">已保存</span>{/if}
                  </span>
                  <span class="text-xs opacity-60">{securityText[network.security]}</span>
                </span>
                <span class="shrink-0 text-xs opacity-60">
                  {network.supported ? (known ? "免密连接" : signalText(network.signal)) : "不支持"}
                </span>
              </button>
            </li>
          {/each}
        </ul>
      {/if}
      {#if networks?.failed}
        <p class="text-xs text-warning">上一次扫描没有完成，列表可能还是旧的。</p>
      {/if}
      {#if listProblem}
        <p class="text-xs text-warning">暂时读不到附近网络，稍后会自动重试。</p>
      {/if}
      {#if !waiting}
        <button class="btn btn-sm btn-outline touch-target" type="button" onclick={() => begin(null)}>
          添加隐藏网络
        </button>
      {/if}
    </div>
  </section>

  {#if target || manual}
    <form class="card bg-base-200" onsubmit={submit}>
      <div class="card-body gap-3">
        <h2 class="card-title text-base">
          {target ? `连接 ${target.ssid}` : "手动填写网络"}
        </h2>
        {#if manual}
          <label class="flex flex-col gap-1">
            <span class="py-1 text-sm">网络名称</span>
            <input
              class="input w-full touch-target"
              name="ssid"
              bind:value={ssid}
              autocapitalize="none"
              autocomplete="off"
              spellcheck="false"
              placeholder="Wi-Fi 名称"
            />
          </label>
          {#if password.length > 0}
            <label class="flex flex-col gap-1">
              <span class="py-1 text-sm">安全类型</span>
              <select class="select w-full touch-target" bind:value={manualSecurity}>
                <option value="wpa2">WPA2 个人</option>
                <option value="wpa3">WPA3 个人</option>
                <option value="wpa2-wpa3">WPA2/WPA3 个人</option>
                <option value="wpa">WPA</option>
                <option value="wpa-wpa2">WPA/WPA2 个人</option>
              </select>
            </label>
          {/if}
          <label class="flex items-center gap-2 py-1">
            <input class="checkbox" type="checkbox" bind:checked={manualHidden} />
            <span class="text-sm">隐藏网络（不广播名称）</span>
          </label>
        {:else if target?.security !== "open"}
          <p class="text-sm opacity-70">这个网络需要密码。</p>
        {/if}
        <label class="flex flex-col gap-1">
          <span class="py-1 text-sm">
            {target?.security === "open" && !manual ? "开放网络无需密码" : "密码"}
          </span>
          <input
            class="input w-full touch-target"
            name="password"
            type="password"
            bind:value={password}
            autocomplete="off"
            placeholder="开放网络留空"
          />
        </label>
        <p class="text-xs opacity-60">
          密码只在提交时发给设备。隐藏网络即使不在列表里也会被尝试。
        </p>
        <p class="text-xs opacity-60">
          提交后设备会切换当前链路：地址可能变化，本页也可能暂时失联。失联只说明手机到不了设备，不能据此判断连接失败；重新可达后本页会读到这次尝试的结果。
        </p>
        {#if problem}
          <p class="text-sm text-error">{problem}</p>
        {/if}
        <div class="flex gap-2">
          <button class="btn btn-primary touch-target flex-1" type="submit" disabled={busy}>
            {busy ? "提交中…" : "连接"}
          </button>
          <button
            class="btn btn-ghost touch-target"
            type="button"
            onclick={() => {
              target = null;
              manual = false;
              problem = null;
            }}
          >
            取消
          </button>
        </div>
      </div>
    </form>
  {/if}
</main>
