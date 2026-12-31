import { build } from 'esbuild'
import { mkdir, writeFile, readFile } from 'node:fs/promises'

const mode = process.argv[2] || process.env.OPS_BUILD || 'staff'
if (!['demo', 'integration', 'staff'].includes(mode)) throw Error('Unknown OPS_BUILD')
const output = mode === 'demo' ? 'dist' : mode
await mkdir(output, { recursive: true })
await mkdir('www', { recursive: true })
const bundle = await build({
  entryPoints: ['app.js'],
  bundle: true,
  format: 'iife',
  target: 'es2022',
  write: false,
  minify: true,
  define: { __MODE__: JSON.stringify(mode), __DEMO__: String(mode === 'demo') },
  mainFields: ['module', 'main'],
})
const badge = await readFile('ops-badge.png')
const css = (await readFile('style.css', 'utf8')).replace(
  "url('ops-badge.png')",
  'url(data:image/png;base64,' + badge.toString('base64') + ')',
)
let fonts = ''
for (const family of ['dm-sans', 'space-grotesk']) {
  const font = await readFile(
    'node_modules/@fontsource-variable/' + family + '/files/' + family + '-latin-wght-normal.woff2',
  )
  fonts +=
    '@font-face{font-family:' +
    family +
    ';font-weight:100 1000;font-display:swap;src:url(data:font/woff2;base64,' +
    font.toString('base64') +
    ') format("woff2")}'
}
const notices = []
for (const pkg of [
  'lucide',
  '@fontsource-variable/dm-sans',
  '@fontsource-variable/space-grotesk',
  '@capacitor/core',
  '@capacitor/app',
  '@capacitor/push-notifications',
  '@capacitor/share',
  '@capacitor/android',
  '@capacitor/ios',
]) {
  notices.push(pkg + '\n' + (await readFile('node_modules/' + pkg + '/LICENSE', 'utf8')))
}
const credits = notices.join('\n\n').replaceAll('&', '&amp;').replaceAll('<', '&lt;')
// Preview includes the same two views that are served by Ops in embedded mode.
const sampleScript = mode === 'demo' ? await readFile('../../app/static/ops-work.js', 'utf8') : ''
const sampleStyle = mode === 'demo' ? await readFile('../../app/static/ops-work.css', 'utf8') : ''
const html = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover"><meta name="theme-color" content="#0e1015">
<title>Degen Ops · ${mode === 'demo' ? 'Preview' : 'Team'}</title>
<style>${fonts + css + sampleStyle}</style></head><body><template id="third-party-licenses"><pre>${credits}</pre></template><main id="root"></main><dialog id="sheet"></dialog><div id="toast" role="status"></div><script>${sampleScript}</script><script>${bundle.outputFiles[0].text.replaceAll('</script', '<\\/script')}</script></body></html>`
if (mode !== 'demo' && /Jamie Park|Penny sleeves|Preview role|This preview stays offline/.test(html))
  throw Error('Preview controls found in staff build')
if (mode === 'staff' && html.includes('ops-integration-push')) throw Error('Test listener in staff build')
await writeFile(output + '/index.html', html)
if (mode !== 'integration' && !process.argv.includes('--web-only')) await writeFile('www/index.html', html)
console.log('Degen Ops • ' + mode + ' • ' + Math.round(html.length / 1024) + 'KB')
