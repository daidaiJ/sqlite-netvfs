import fs from "node:fs";
import path from "node:path";

const dist = path.resolve("dist");
let changed = 0;
for (const name of fs.readdirSync(dist)) {
  if (!name.endsWith(".d.ts")) continue;
  const file = path.join(dist, name);
  const source = fs.readFileSync(file, "utf8");
  const fixed = source.replace(/(from\s+["']\.\/[^"']+)\.ts(["'])/g, "$1.js$2");
  if (fixed !== source) {
    fs.writeFileSync(file, fixed);
    changed++;
  }
}
console.log(`rewrote .ts specifiers in ${changed} declaration file(s)`);
