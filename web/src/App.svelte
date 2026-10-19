<script lang="ts">
  import ServerSettingsPage from "./lib/components/ServerSettingsPage.svelte";
  import StatusPage from "./lib/components/StatusPage.svelte";
  import WifiPage from "./lib/components/WifiPage.svelte";

  type Page = "status" | "wifi" | "server";

  let page = $state<Page>("status");
</script>

<div class="mx-auto flex min-h-dvh w-full max-w-md flex-col bg-base-100 text-base-content">
  {#if page === "wifi"}
    <WifiPage onBack={() => (page = "status")} />
  {:else if page === "server"}
    <ServerSettingsPage onBack={() => (page = "status")} />
  {:else}
    <StatusPage onOpen={(next) => (page = next)} />
  {/if}
</div>
