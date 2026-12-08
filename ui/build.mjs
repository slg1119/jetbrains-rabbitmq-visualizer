import { build } from 'esbuild';
import { copyFile, mkdir, readFile, writeFile } from 'node:fs/promises';
import { basename, join } from 'node:path';
await mkdir('dist', { recursive: true });
await build({
  entryPoints: ['bridge/entry.ts'],
  bundle: true,
  format: 'esm',
  splitting: true,
  outdir: 'dist',
  jsx: 'automatic',
  jsxImportSource: 'orca',
  alias: {
    'orca/jsx-runtime': './src/frame/jsx-runtime.ts',
    'orca/jsx-dev-runtime': './src/frame/jsx-runtime.ts',
    orca: './src/frame/orca.ts'
  }
});
// Stylesheets follow the vendored Orca frame (ui/src/frame/index.html), in its order, so a new stylesheet there
// reaches the IDE without touching this file. Each lands in dist/ under its file name.
const frameHtml = await readFile('src/frame/index.html', 'utf8');
const sheets = [...frameHtml.matchAll(/<link rel="stylesheet" href="([^"]+)">/g)]
  .map(m => ({ source: join('src/frame', m[1]), target: basename(m[1]) }));
if (!sheets.length) throw new Error('No stylesheets found in src/frame/index.html');
const page = (await readFile('index.html', 'utf8'))
  .replace('<!-- stylesheets -->', sheets.map(s => `<link rel="stylesheet" href="${s.target}">`).join('\n'));
await writeFile('dist/index.html', page);
for (const { source, target } of sheets) await copyFile(source, 'dist/' + target);
