import { build } from 'esbuild';
import { copyFile, mkdir } from 'node:fs/promises';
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
for (const [source, target] of [
  ['index.html', 'index.html'],
  ['src/frame/frame.css', 'frame.css'],
  ['src/flow/flow.css', 'flow.css']
]) await copyFile(source, 'dist/' + target);
