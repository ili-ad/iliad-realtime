import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const packageRoot = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "..",
);
const manifest = JSON.parse(
  fs.readFileSync(path.join(packageRoot, "package.json"), "utf8"),
);
const forbiddenPackages = [
  "react",
  "react-dom",
  "next",
  "react-native",
  "@telnyx/",
  "livekit",
  "jatte",
  "@iliad/operator",
  "supabase",
];
const forbiddenSourceTerms = [
  "supabase",
  "jwt",
  "jatte",
  "operator",
  "communications",
  "telnyx",
  "livekit",
  "react",
  "next.js",
  "django",
  "redis",
  "channels",
  "customer",
  "room",
];
const dependencyNames = Object.keys({
  ...manifest.dependencies,
  ...manifest.peerDependencies,
  ...manifest.optionalDependencies,
});

for (const dependency of dependencyNames) {
  if (
    forbiddenPackages.some(
      (name) => dependency === name || dependency.startsWith(name),
    )
  ) {
    throw new Error(`forbidden production dependency: ${dependency}`);
  }
}

for (const file of fs.readdirSync(path.join(packageRoot, "src"))) {
  if (!file.endsWith(".ts") || file.endsWith(".test.ts")) continue;
  const source = fs.readFileSync(path.join(packageRoot, "src", file), "utf8");
  for (const dependency of forbiddenPackages) {
    const escaped = dependency.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    if (new RegExp(`from\\s+['"][^'"]*${escaped}`, "i").test(source)) {
      throw new Error(`forbidden import in ${file}: ${dependency}`);
    }
  }
  if (/atob\s*\(|jwt[_-]?decode|\.split\(\s*['"]\.['"]\s*\)/i.test(source)) {
    throw new Error(`credential interpretation is forbidden in ${file}`);
  }
  for (const term of forbiddenSourceTerms) {
    if (source.toLowerCase().includes(term)) {
      throw new Error(`domain/security-specific term in ${file}: ${term}`);
    }
  }
}

console.log("@iliad/realtime boundary check passed");
