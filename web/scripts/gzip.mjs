// 构建产物随固件放进 Flash：预压缩成同名的 `.gz`，设备端直接声明
// `Content-Encoding: gzip` 发送，不在板子上解压。
import { gzipSync } from "node:zlib";
import { readFile, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";

const DIST = new URL("../dist/", import.meta.url).pathname;

async function* files(dir) {
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      yield* files(path);
    } else {
      yield path;
    }
  }
}

for await (const path of files(DIST)) {
  if (path.endsWith(".gz")) {
    continue;
  }
  const bytes = await readFile(path);
  // 已经小到压缩无益的文件照样留一份副本：固件按同一套路径取。
  await writeFile(`${path}.gz`, gzipSync(bytes, { level: 9 }));
}
