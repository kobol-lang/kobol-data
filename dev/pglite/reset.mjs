import { rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const dataDirectory = join(dirname(fileURLToPath(import.meta.url)), ".data");

rmSync(dataDirectory, { recursive: true, force: true });
console.log(`Removed ${dataDirectory}`);
