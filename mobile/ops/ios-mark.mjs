// Render the same three-layer vector as the Android launcher at Apple asset sizes.
import { chromium } from 'playwright'
const path = 'ios/App/App/Assets.xcassets'
const browser = await chromium.launch({ channel: process.env.OPS_BROWSER || 'msedge' })
try {
  const p = await browser.newPage()
  for (const [file, size, mark] of [
    ['AppIcon.appiconset/Ops.png', 1024, 1024],
    ['Splash.imageset/Ops.png', 1600, 205],
  ]) {
    await p.setViewportSize({ width: size, height: size })
    await p.setContent(`<body style="margin:0;background:#121416;height:100vh;display:grid;place-items:center">
      <svg width="${mark}" height="${mark}" viewBox="0 0 108 108">
        <path fill="#deffa5" d="M54 23L89 40 54 57 19 40Z"/>
        <path fill="#c1fb61" d="M19 54L26 50 54 64 82 50 89 54 54 72Z"/>
        <path fill="#91cb37" d="M19 69L26 65 54 79 82 65 89 69 54 87Z"/>
      </svg>`)
    const result = await p.screenshot({ path: path + '/' + file })
    if (result[25] !== 2) throw Error('RGB icon required')
  }
} finally {
  await browser.close()
}
