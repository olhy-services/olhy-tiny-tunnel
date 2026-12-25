// Depois do `vite build`: grava o HTML da página dentro do index.html, para
// buscador e primeira pintura não dependerem do JavaScript.
import fs from "node:fs";
import { build } from "vite";
import react from "@vitejs/plugin-react";

const out = "node_modules/.cache/prerender";
await build({ configFile: false, plugins: [react()], logLevel: "warn", build: { ssr: "src/prerender.tsx", outDir: out, emptyOutDir: true } });
const { html } = await import(new URL(`${out}/prerender.js`, import.meta.url));
const page = fs.readFileSync("dist/index.html", "utf8");
if (!page.includes("<!--app-->")) throw new Error("index.html sem o marcador <!--app-->");
fs.writeFileSync("dist/index.html", page.replace("<!--app-->", () => html));
