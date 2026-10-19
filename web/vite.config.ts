import { defineConfig } from "vite";
import { svelte } from "@sveltejs/vite-plugin-svelte";
import tailwindcss from "@tailwindcss/vite";

// 资源路径用相对形式：页面由设备在 `/` 上提供，换个地址也不用改构建。
export default defineConfig({
  base: "./",
  plugins: [svelte(), tailwindcss()],
  build: {
    target: "es2020",
    assetsInlineLimit: 0,
  },
});
